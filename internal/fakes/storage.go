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

package fakes

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"slices"
	"strings"
	"sync"

	"cloud.google.com/go/storage"
)

// FakeStorageClient is an in-memory test double for gcs.StorageClient.
type FakeStorageClient struct {
	mu                sync.Mutex
	Objects           map[string]FakeObject // key: "bucket/object"
	Errors            map[string]error      // key: "bucket/object" -> injected error
	StreamReaders     map[string]io.ReadCloser
	BucketAccessError error
	WriteCalls        []FakeObject
	Closed            bool
}

// FakeObject represents a stored object in FakeStorageClient.
type FakeObject struct {
	Bucket          string
	Object          string
	ContentType     string
	ContentEncoding string
	Metadata        map[string]string
	Data            []byte
}

// NewFakeStorageClient creates a new FakeStorageClient.
func NewFakeStorageClient() *FakeStorageClient {
	return &FakeStorageClient{
		Objects:       make(map[string]FakeObject),
		Errors:        make(map[string]error),
		StreamReaders: make(map[string]io.ReadCloser),
	}
}

// WriteObject records the object write in memory without metadata.
func (f *FakeStorageClient) WriteObject(ctx context.Context, bucket, object, contentType string, data []byte) error {
	return f.WriteObjectWithMetadata(ctx, bucket, object, contentType, "", nil, data)
}

// WriteObjectWithMetadata records the object write with custom metadata and content encoding in memory.
func (f *FakeStorageClient) WriteObjectWithMetadata(ctx context.Context, bucket, object, contentType, contentEncoding string, metadata map[string]string, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	key := bucket + "/" + object
	if err, ok := f.Errors[key]; ok {
		return err
	}
	// Check wildcard error for bucket
	if err, ok := f.Errors[bucket+"/*"]; ok {
		return err
	}

	dataCopy := make([]byte, len(data))
	copy(dataCopy, data)

	var metaCopy map[string]string
	if metadata != nil {
		metaCopy = make(map[string]string, len(metadata))
		for k, v := range metadata {
			metaCopy[k] = v
		}
	}

	obj := FakeObject{
		Bucket:          bucket,
		Object:          object,
		ContentType:     contentType,
		ContentEncoding: contentEncoding,
		Metadata:        metaCopy,
		Data:            dataCopy,
	}
	f.Objects[key] = obj
	f.WriteCalls = append(f.WriteCalls, obj)
	return nil
}

// ReadObject retrieves the object data from memory, bounded by maxBytes.
func (f *FakeStorageClient) ReadObject(ctx context.Context, bucket, object string, maxBytes int64) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	key := bucket + "/" + object
	if err, ok := f.Errors[key]; ok {
		return nil, err
	}
	if err, ok := f.Errors[bucket+"/*"]; ok {
		return nil, err
	}

	obj, ok := f.Objects[key]
	if !ok {
		return nil, storage.ErrObjectNotExist
	}
	if maxBytes > 0 && int64(len(obj.Data)) > maxBytes {
		return nil, fmt.Errorf("object gs://%s/%s exceeds maximum size of %d bytes", bucket, object, maxBytes)
	}
	dataCopy := make([]byte, len(obj.Data))
	copy(dataCopy, obj.Data)
	return dataCopy, nil
}

// OpenReader opens a stream reader for the object data.
func (f *FakeStorageClient) OpenReader(ctx context.Context, bucket, object string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	key := bucket + "/" + object
	if err, ok := f.Errors[key]; ok {
		return nil, err
	}
	if err, ok := f.Errors[bucket+"/*"]; ok {
		return nil, err
	}
	if reader, ok := f.StreamReaders[key]; ok {
		delete(f.StreamReaders, key)
		return reader, nil
	}

	obj, ok := f.Objects[key]
	if !ok {
		return nil, storage.ErrObjectNotExist
	}
	dataCopy := make([]byte, len(obj.Data))
	copy(dataCopy, obj.Data)
	return io.NopCloser(bytes.NewReader(dataCopy)), nil
}

// CheckAccess verifies whether the bucket is accessible in memory.
func (f *FakeStorageClient) CheckAccess(ctx context.Context, bucket string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.BucketAccessError != nil {
		return f.BucketAccessError
	}
	if err, ok := f.Errors[bucket]; ok {
		return err
	}
	if err, ok := f.Errors[bucket+"/*"]; ok {
		return err
	}
	return nil
}

// ListObjects streams object names in bucket matching prefix in lexical order.
func (f *FakeStorageClient) ListObjects(ctx context.Context, bucket, prefix string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := ctx.Err(); err != nil {
			yield("", err)
			return
		}

		f.mu.Lock()
		if err, ok := f.Errors[bucket+"/"+prefix]; ok {
			f.mu.Unlock()
			yield("", err)
			return
		}
		if err, ok := f.Errors[bucket+"/*"]; ok {
			f.mu.Unlock()
			yield("", err)
			return
		}

		bucketPrefix := bucket + "/"
		fullPrefix := bucketPrefix + prefix
		objects := make([]string, 0)
		for key := range f.Objects {
			if strings.HasPrefix(key, fullPrefix) {
				objects = append(objects, strings.TrimPrefix(key, bucketPrefix))
			}
		}
		f.mu.Unlock()

		slices.Sort(objects)
		for _, object := range objects {
			if err := ctx.Err(); err != nil {
				yield("", err)
				return
			}
			if !yield(object, nil) {
				return
			}
		}
	}
}

// Close marks the client as closed.
func (f *FakeStorageClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Closed = true
	return nil
}

// GetObject retrieves a stored object by bucket and object name.
func (f *FakeStorageClient) GetObject(bucket, object string) (FakeObject, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.Objects[bucket+"/"+object]
	return obj, ok
}

// WriteCount returns the total number of successful WriteObject calls recorded.
func (f *FakeStorageClient) WriteCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.WriteCalls)
}
