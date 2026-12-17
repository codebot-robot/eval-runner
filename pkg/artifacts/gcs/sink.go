// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gcs

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google/externalaccount"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

const (
	// DefaultTokenFilePath is the default path to the projected Kubernetes ServiceAccount token.
	DefaultTokenFilePath = configkeys.DefaultWorkloadIdentityTokenFile

	// DefaultMaxUploadBytes is the default cap on uploaded artifact size (10 MiB).
	DefaultMaxUploadBytes int64 = 10 * 1024 * 1024

	// DefaultMaxRetryDuration is the maximum duration for retrying GCS operations (60s).
	DefaultMaxRetryDuration = 60 * time.Second

	defaultTokenSourceHTTPTimeout = 30 * time.Second
)

var defaultTokenSourceHTTPClient = &http.Client{Timeout: defaultTokenSourceHTTPTimeout}

// StorageClient defines the interface for interacting with GCS.
type StorageClient interface {
	WriteObject(ctx context.Context, bucket, object, contentType string, data []byte) error
	WriteObjectWithMetadata(ctx context.Context, bucket, object, contentType, contentEncoding string, metadata map[string]string, data []byte) error
	ReadObject(ctx context.Context, bucket, object string, maxBytes int64) ([]byte, error)
	OpenReader(ctx context.Context, bucket, object string) (io.ReadCloser, error)
	ListObjects(ctx context.Context, bucket, prefix string) iter.Seq2[string, error]
	CheckAccess(ctx context.Context, bucket string) error
	Close() error
}

type realStorageClient struct {
	client *storage.Client
}

func (c *realStorageClient) ListObjects(ctx context.Context, bucket, prefix string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		objectIterator := c.client.Bucket(bucket).Objects(ctx, &storage.Query{
			Prefix: prefix,
		})
		for {
			if err := ctx.Err(); err != nil {
				yield("", err)
				return
			}
			attributes, err := objectIterator.Next()
			if errors.Is(err, iterator.Done) {
				return
			}
			if err != nil {
				yield("", err)
				return
			}
			if attributes.Name == "" || strings.HasSuffix(attributes.Name, "/") {
				continue
			}
			if !yield(attributes.Name, nil) {
				return
			}
		}
	}
}

func (c *realStorageClient) CheckAccess(ctx context.Context, bucket string) error {
	objectIterator := c.client.Bucket(bucket).Objects(ctx, &storage.Query{
		Prefix: "",
	})
	objectIterator.PageInfo().MaxSize = 1
	_, err := objectIterator.Next()
	if err != nil && !errors.Is(err, iterator.Done) {
		return err
	}
	return nil
}

func (c *realStorageClient) OpenReader(ctx context.Context, bucket, object string) (io.ReadCloser, error) {
	return c.client.Bucket(bucket).Object(object).ReadCompressed(true).NewReader(ctx)
}

func (c *realStorageClient) WriteObject(ctx context.Context, bucket, object, contentType string, data []byte) error {
	return c.WriteObjectWithMetadata(ctx, bucket, object, contentType, "", nil, data)
}

func (c *realStorageClient) WriteObjectWithMetadata(ctx context.Context, bucket, object, contentType, contentEncoding string, metadata map[string]string, data []byte) error {
	w := c.client.Bucket(bucket).Object(object).NewWriter(ctx)
	if contentType != "" {
		w.ContentType = contentType
	}
	if contentEncoding != "" {
		w.ContentEncoding = contentEncoding
	}
	if len(metadata) > 0 {
		w.Metadata = metadata
	}
	if _, err := w.Write(data); err != nil {
		return errors.Join(err, w.Close())
	}
	return w.Close()
}

func (c *realStorageClient) ReadObject(ctx context.Context, bucket, object string, maxBytes int64) ([]byte, error) {
	rc, err := c.client.Bucket(bucket).Object(object).ReadCompressed(true).NewReader(ctx)
	if err != nil {
		return nil, err
	}
	limit := maxBytes
	if limit <= 0 {
		limit = DefaultMaxUploadBytes
	}
	data, err := io.ReadAll(io.LimitReader(rc, limit+1))
	closeErr := rc.Close()
	if err != nil {
		return nil, errors.Join(err, closeErr)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("object gs://%s/%s exceeds maximum size of %d bytes", bucket, object, limit)
	}
	return data, nil
}

func (c *realStorageClient) Close() error {
	return c.client.Close()
}

// GCSSink implements artifacts.ArtifactSink to write Inspect logs and summary.json to Google Cloud Storage.
type GCSSink struct {
	bucket                   string
	cache                    *artifacts.ArtifactCache
	cacheDirectory           string
	maxUploadBytes           int64
	client                   StorageClient
	workloadIdentityProvider string
	mu                       sync.Mutex
	closed                   bool
}

var _ artifacts.ArtifactSink = (*GCSSink)(nil)
var _ artifacts.AccessChecker = (*GCSSink)(nil)

// Option configures GCSSink.
type Option func(*GCSSink)

// WithStorageClient injects a custom StorageClient (e.g. for testing).
func WithStorageClient(c StorageClient) Option {
	return func(s *GCSSink) {
		s.client = c
	}
}

// WithCacheDirectory sets the local artifact cache directory.
func WithCacheDirectory(directory string) Option {
	return func(s *GCSSink) {
		s.cacheDirectory = strings.TrimSpace(directory)
	}
}

// WithMaxUploadBytes sets the maximum artifact upload size in bytes.
func WithMaxUploadBytes(bytes int64) Option {
	return func(s *GCSSink) {
		s.maxUploadBytes = bytes
	}
}

// WithWorkloadIdentityProvider configures the Workload Identity Federation provider resource name.
func WithWorkloadIdentityProvider(provider string) Option {
	return func(s *GCSSink) {
		s.workloadIdentityProvider = strings.TrimSpace(provider)
	}
}

func workloadIdentityConfig(provider string) externalaccount.Config {
	return externalaccount.Config{
		Audience:         provider,
		SubjectTokenType: "urn:ietf:params:oauth:token-type:jwt",
		TokenURL:         "https://sts.googleapis.com/v1/token",
		CredentialSource: &externalaccount.CredentialSource{
			File: DefaultTokenFilePath,
		},
		Scopes: []string{"https://www.googleapis.com/auth/cloud-platform"},
	}
}

// DetachedTokenSourceContext returns a context that preserves values from ctx
// while detaching cancellation and deadlines so long-lived OAuth2 TokenSources
// keep refreshing after the caller's context ends, attaching a default bounded
// HTTP client when oauth2.HTTPClient is unset.
func DetachedTokenSourceContext(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	} else {
		ctx = context.WithoutCancel(ctx)
	}
	if ctx.Value(oauth2.HTTPClient) == nil {
		ctx = context.WithValue(ctx, oauth2.HTTPClient, defaultTokenSourceHTTPClient)
	}
	return ctx
}

// BuildClientOptions constructs google client options for GCS client initialization.
// When workloadIdentityProvider is empty, no option is returned (falling back to Application Default Credentials).
// When workloadIdentityProvider is non-empty, an external account TokenSource is constructed
// using the provider resource name as the audience and returned as an option.WithTokenSource.
func BuildClientOptions(ctx context.Context, workloadIdentityProvider string) ([]option.ClientOption, error) {
	provider := strings.TrimSpace(workloadIdentityProvider)
	if provider == "" {
		return nil, nil
	}
	tokenSource, err := externalaccount.NewTokenSource(DetachedTokenSourceContext(ctx), workloadIdentityConfig(provider))
	if err != nil {
		return nil, fmt.Errorf("failed to create workload identity federation token source: %w", err)
	}
	return []option.ClientOption{option.WithTokenSource(tokenSource)}, nil
}

// New creates a new GCSSink targeting the specified bucket.
func New(ctx context.Context, bucket string, opts ...Option) (*GCSSink, error) {
	b, err := normalizeAndValidateBucket(bucket)
	if err != nil {
		return nil, err
	}

	sink := &GCSSink{
		bucket:         b,
		maxUploadBytes: DefaultMaxUploadBytes,
	}
	for _, opt := range opts {
		opt(sink)
	}

	if sink.cacheDirectory != "" {
		cache, err := artifacts.NewArtifactCache(sink.cacheDirectory)
		if err != nil {
			return nil, fmt.Errorf("create artifact cache: %w", err)
		}
		sink.cache = cache
	}

	if sink.client == nil {
		tokenContext := DetachedTokenSourceContext(ctx)
		clientOpts, err := BuildClientOptions(tokenContext, sink.workloadIdentityProvider)
		if err != nil {
			return nil, fmt.Errorf("failed to configure GCS credentials: %w", err)
		}
		sc, err := storage.NewClient(tokenContext, clientOpts...)
		if err != nil {
			return nil, fmt.Errorf("failed to create GCS client: %w", err)
		}
		sc.SetRetry(storage.WithMaxRetryDuration(DefaultMaxRetryDuration))
		sink.client = &realStorageClient{client: sc}
	}

	return sink, nil
}

// CheckAccess probes credentials and bucket access by querying object listing on the target bucket.
func (s *GCSSink) CheckAccess(ctx context.Context) error {
	if s.bucket == "" {
		return fmt.Errorf("bucket name is empty")
	}
	if s.client == nil {
		return fmt.Errorf("storage client is nil")
	}
	return s.client.CheckAccess(ctx, s.bucket)
}

// Bucket returns the target bucket name.
func (s *GCSSink) Bucket() string {
	return s.bucket
}

// CacheDirectory returns the configured local artifact cache directory.
func (s *GCSSink) CacheDirectory() string {
	return s.cacheDirectory
}

// MaxUploadBytes returns the configured maximum upload byte size.
func (s *GCSSink) MaxUploadBytes() int64 {
	return s.maxUploadBytes
}

// Close closes the underlying storage client.
func (s *GCSSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.client != nil {
		return s.client.Close()
	}
	return nil
}

// IsDurable implements artifacts.ArtifactSink for GCSSink.
func (s *GCSSink) IsDurable() bool {
	return true
}

// ArtifactPrefix returns the run-level storage prefix for a given commit.
func (s *GCSSink) ArtifactPrefix(commit string) string {
	if s.bucket == "" || strings.TrimSpace(commit) == "" {
		return ""
	}
	return fmt.Sprintf("gs://%s/runs/%s/", s.bucket, commit)
}

// Put implements artifacts.ArtifactSink for GCSSink, writing raw or gzip-compressed bytes
// at the given relative key under runs/, comparisons/, or model-cache/ and returning the gs:// URI.
func (s *GCSSink) Put(ctx context.Context, key string, data []byte, opts artifacts.PutOptions) (string, error) {
	if s.bucket == "" {
		return "", fmt.Errorf("bucket name is empty")
	}
	if err := artifacts.ValidateRelativeKey(key); err != nil {
		return "", err
	}

	if !opts.SkipSizeCap {
		capLimit := s.effectiveCapBytes()
		if int64(len(data)) > capLimit {
			return "", &artifacts.ArtifactTooLargeError{
				File:  key,
				Size:  int64(len(data)),
				Limit: capLimit,
			}
		}
	}

	contentType := opts.ContentType
	if contentType == "" {
		contentType = "application/json"
	}

	payload := data
	contentEncoding := ""
	if opts.Compress {
		compressedData, err := compressBytes(data)
		if err != nil {
			return "", fmt.Errorf("compress object %s: %w", key, err)
		}
		payload = compressedData
		contentEncoding = "gzip"
	}

	if err := s.client.WriteObjectWithMetadata(ctx, s.bucket, key, contentType, contentEncoding, opts.Metadata, payload); err != nil {
		return "", fmt.Errorf("store object gs://%s/%s: %w", s.bucket, key, err)
	}

	return fmt.Sprintf("gs://%s/%s", s.bucket, key), nil
}

// parseAndValidatePath extracts and validates the bucket and object components from path.
func (s *GCSSink) parseAndValidatePath(path string) (string, string, error) {
	cleanPath := strings.TrimSpace(path)
	if cleanPath == "" {
		return "", "", fmt.Errorf("artifact path must not be empty")
	}

	bucket := s.bucket
	object := cleanPath

	if strings.HasPrefix(cleanPath, "gs://") {
		trimmed := strings.TrimPrefix(cleanPath, "gs://")
		parts := strings.SplitN(trimmed, "/", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[1]) == "" {
			return "", "", fmt.Errorf("invalid gs:// URI %q", path)
		}
		if s.bucket != "" && parts[0] != s.bucket {
			return "", "", fmt.Errorf("bucket mismatch: requested %q but sink configured for %q", parts[0], s.bucket)
		}
		bucket = parts[0]
		object = parts[1]
	} else {
		object = strings.TrimPrefix(object, "/")
	}

	if bucket == "" {
		return "", "", fmt.Errorf("bucket name is empty")
	}

	if err := artifacts.ValidateRelativeKey(object); err != nil {
		return "", "", fmt.Errorf("invalid artifact path %q: %w", path, err)
	}

	return bucket, object, nil
}

// Load retrieves raw artifact bytes from the given storage path or URI, bounded by the maximum allowed artifact size.
func (s *GCSSink) Load(ctx context.Context, path string) ([]byte, error) {
	bucket, object, err := s.parseAndValidatePath(path)
	if err != nil {
		return nil, err
	}

	capLimit := s.maxUploadBytes
	if capLimit <= 0 {
		capLimit = DefaultMaxUploadBytes
	}

	data, err := s.client.ReadObject(ctx, bucket, object, capLimit)
	if err != nil {
		if isObjectNotFound(err) {
			return nil, fmt.Errorf("failed to read artifact from gs://%s/%s: %v: %w", bucket, object, err, artifacts.ErrNotFound)
		}
		return nil, fmt.Errorf("load artifact from gs://%s/%s: %w", bucket, object, err)
	}

	decompressed, err := decompressBytes(data)
	if err != nil {
		return nil, fmt.Errorf("decompress artifact gs://%s/%s: %w", bucket, object, err)
	}

	return decompressed, nil
}

// List implements artifacts.ArtifactSink for GCSSink, streaming gs:// URIs
// for objects whose relative key starts with prefix.
func (s *GCSSink) List(ctx context.Context, prefix string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if s.bucket == "" {
			yield("", fmt.Errorf("bucket name is empty"))
			return
		}
		if s.client == nil {
			yield("", fmt.Errorf("storage client is nil"))
			return
		}
		if err := artifacts.ValidateRelativePrefix(prefix); err != nil {
			yield("", err)
			return
		}
		if err := ctx.Err(); err != nil {
			yield("", err)
			return
		}

		for object, err := range s.client.ListObjects(ctx, s.bucket, prefix) {
			if err != nil {
				yield("", fmt.Errorf("list objects under gs://%s/%s: %w", s.bucket, prefix, err))
				return
			}
			if err := ctx.Err(); err != nil {
				yield("", err)
				return
			}
			if err := artifacts.ValidateRelativeKey(object); err != nil {
				continue
			}
			if !yield(fmt.Sprintf("gs://%s/%s", s.bucket, object), nil) {
				return
			}
		}
	}
}

// OpenStream opens a task artifact for reading as a stream backed by a local file keyed by SHA-256.
func (s *GCSSink) OpenStream(ctx context.Context, path string, hash string) (io.ReadCloser, error) {
	if s.cache == nil {
		return nil, errors.New("artifact cache is not configured")
	}

	bucket, object, err := s.parseAndValidatePath(path)
	if err != nil {
		return nil, err
	}

	// If caller knows the hash and the file is already present in cache, do not contact store at all.
	if hash != "" {
		if cachedFile, found, err := s.cache.Open(hash); found {
			reader, decompressError := artifacts.NewDecompressingReader(cachedFile)
			if decompressError != nil {
				closeCachedError := cachedFile.Close()
				return nil, errors.Join(fmt.Errorf("decompress cached artifact %s: %w", hash, decompressError), closeCachedError)
			}
			return reader, nil
		} else if err != nil {
			return nil, fmt.Errorf("open cached artifact %s: %w", hash, err)
		}
	}

	rawReader, err := s.client.OpenReader(ctx, bucket, object)
	if err != nil {
		if isObjectNotFound(err) {
			return nil, fmt.Errorf("failed to read artifact from gs://%s/%s: %v: %w", bucket, object, err, artifacts.ErrNotFound)
		}
		return nil, fmt.Errorf("open artifact stream from gs://%s/%s: %w", bucket, object, err)
	}

	cachedFile, _, putError := s.cache.Put(hash, rawReader)
	closeError := rawReader.Close()
	if putError != nil {
		if closeError != nil && !errors.Is(closeError, putError) {
			return nil, errors.Join(fmt.Errorf("cache artifact stream gs://%s/%s: %w", bucket, object, putError), closeError)
		}
		return nil, fmt.Errorf("cache artifact stream gs://%s/%s: %w", bucket, object, putError)
	}
	if closeError != nil {
		closeCachedError := cachedFile.Close()
		return nil, errors.Join(fmt.Errorf("close storage reader gs://%s/%s: %w", bucket, object, closeError), closeCachedError)
	}

	reader, err := artifacts.NewDecompressingReader(cachedFile)
	if err != nil {
		closeCachedError := cachedFile.Close()
		return nil, errors.Join(fmt.Errorf("decompress cached artifact gs://%s/%s: %w", bucket, object, err), closeCachedError)
	}
	return reader, nil
}

func (s *GCSSink) effectiveCapBytes() int64 {
	if s.maxUploadBytes <= 0 {
		return DefaultMaxUploadBytes
	}
	return s.maxUploadBytes
}

// newCompressingWriter returns a gzip.Writer writing to destination.
func newCompressingWriter(destination io.Writer) *gzip.Writer {
	return gzip.NewWriter(destination)
}

func compressBytes(data []byte) ([]byte, error) {
	var buffer bytes.Buffer
	gzipWriter := newCompressingWriter(&buffer)
	if _, err := gzipWriter.Write(data); err != nil {
		return nil, err
	}
	if err := gzipWriter.Close(); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func decompressBytes(data []byte) ([]byte, error) {
	reader, err := artifacts.NewDecompressingReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	decompressed, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil {
		return nil, errors.Join(readErr, closeErr)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return decompressed, nil
}

// ValidateBucket checks whether raw is a well-formed GCS bucket name or gs:// URI.
func ValidateBucket(raw string) error {
	_, err := normalizeAndValidateBucket(raw)
	return err
}

func normalizeAndValidateBucket(raw string) (string, error) {
	b := strings.TrimSpace(raw)
	b = strings.TrimPrefix(b, "gs://")
	b = strings.TrimSuffix(b, "/")
	b = strings.TrimSpace(b)
	if b == "" {
		return "", fmt.Errorf("bucket name must not be empty")
	}
	if strings.ContainsAny(b, " \t\r\n") || strings.Contains(b, "/") || strings.Contains(b, "\\") || strings.Contains(b, "..") || strings.ContainsRune(b, 0) {
		return "", fmt.Errorf("bucket name %q contains invalid characters", raw)
	}
	return b, nil
}

func isObjectNotFound(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, storage.ErrObjectNotExist) || artifacts.IsNotFound(err) || strings.Contains(err.Error(), "does not exist") || strings.Contains(err.Error(), "not found")
}
