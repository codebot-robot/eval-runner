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

package sessionserver

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	_ "modernc.org/sqlite"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

const (
	// GroupName is the Kubernetes API group served by sessionserver.
	GroupName = "evalrunner.gke-labs.dev"
	// VersionName is the Kubernetes API version served by sessionserver.
	VersionName = "v1alpha1"
	// APIVersion is the full apiVersion string for served resources.
	APIVersion = GroupName + "/" + VersionName

	// KindSession is the Kubernetes Kind for Session objects.
	KindSession = "Session"
	// KindSessionList is the Kubernetes Kind for SessionList objects.
	KindSessionList = "SessionList"
	// KindSessionMessage is the Kubernetes Kind for SessionMessage objects.
	KindSessionMessage = "SessionMessage"
	// KindSessionMessageList is the Kubernetes Kind for SessionMessageList objects.
	KindSessionMessageList = "SessionMessageList"
	// KindRun is the Kubernetes Kind for Run objects.
	KindRun = "Run"
	// KindRunList is the Kubernetes Kind for RunList objects.
	KindRunList = "RunList"

	// ResourceSessions is the plural REST resource name for Session.
	ResourceSessions = "sessions"
	// ResourceSessionMessages is the plural REST resource name for SessionMessage.
	ResourceSessionMessages = "sessionmessages"
	// ResourceRuns is the plural REST resource name for Run.
	ResourceRuns = "runs"

	// DefaultMaxWatchEvents is the default number of recent watch events retained in SQLite
	// for resume-from-resourceVersion queries before older events are compacted.
	DefaultMaxWatchEvents int64 = 10000

	metaKeyResourceVersion   = "resource_version"
	metaKeyCompactedVersion  = "compacted_resource_version"
	watchCompactionInterval  = 256
	watchSubscriberQueueSize = 256
	maxReadConnections       = 16
	maxIdleReadConnections   = 4
)

// Object represents a resource stored by Store
// (*protov1alpha1.Session, *protov1alpha1.SessionMessage, or *apiv1alpha1.Run).
type Object any

type protoObject interface {
	proto.Message
	GetMetadata() *protov1alpha1.ObjectMeta
}

type objectInfo struct {
	namespace       string
	name            string
	generateName    string
	uid             string
	resourceVersion string
	generation      int64
	hasDeletion     bool
	labels          map[string]string
	finalizers      []string
}

type ownerReferenceEntry struct {
	kind string
	name string
	uid  string
}

// StoreOptions configures a SQLite-backed Store.
type StoreOptions struct {
	// Path is the filesystem path to the SQLite database file, or ":memory:" for an in-memory database.
	Path string
	// MaxWatchEvents bounds the number of historical watch events retained in SQLite.
	// Zero uses DefaultMaxWatchEvents; negative values disable compaction.
	MaxWatchEvents int64
	// Now overrides the clock used for creationTimestamp and deletionTimestamp (defaults to time.Now).
	Now func() time.Time
}

// ListOptions configures a Store.List query.
type ListOptions struct {
	Namespace     string
	LabelSelector labels.Selector
	FieldSelector fields.Selector
	Limit         int64
	Continue      string
}

// ListResult holds the objects and list metadata returned by Store.List.
type ListResult struct {
	Items           []Object
	ResourceVersion string
	Continue        string
}

// DeleteOptions configures a Store.Delete operation.
type DeleteOptions struct {
	PropagationPolicy *metav1.DeletionPropagation
	Preconditions     *metav1.Preconditions
}

type listCursor struct {
	AfterNamespace string `json:"ns"`
	AfterName      string `json:"name"`
}

// Store persists Run, Session, and SessionMessage objects in SQLite
// and coordinates ordered watch event delivery for a single writer.
type Store struct {
	db                 *sql.DB
	readDB             *sql.DB
	maxWatchEvents     int64
	compactionInterval int64
	nowFunc            func() time.Time

	writeMutex sync.Mutex
	writeCount int64

	subscribersMutex sync.RWMutex
	subscribers      map[*watchSubscriber]struct{}
	watchesClosed    bool
	closed           bool
}

// OpenStore opens or creates a SQLite-backed Store at options.Path.
func OpenStore(options StoreOptions) (*Store, error) {
	if strings.TrimSpace(options.Path) == "" {
		return nil, fmt.Errorf("sqlite database path is required")
	}
	inMemory := isInMemoryDatabasePath(options.Path)
	if !inMemory && !strings.HasPrefix(options.Path, "file:") {
		dir := filepath.Dir(options.Path)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("creating database directory %q: %w", dir, err)
			}
		}
	}

	db, err := sql.Open("sqlite", options.Path)
	if err != nil {
		return nil, fmt.Errorf("opening sqlite database %q: %w", options.Path, err)
	}
	// Single-writer design: keep a single pooled SQLite connection for writes so
	// transactions serialize cleanly without SQLITE_BUSY contention and in-memory
	// databases stay alive.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)

	if err := initializeDatabase(db, inMemory); err != nil {
		return nil, errors.Join(err, db.Close())
	}

	// For file-backed WAL databases, open a separate bounded read-only pool so
	// streaming LIST responses do not block concurrent writes or other readers.
	readDB := db
	if !inMemory {
		readPool, openErr := sql.Open("sqlite", buildReadOnlyDSN(options.Path))
		if openErr != nil {
			return nil, errors.Join(fmt.Errorf("opening sqlite read pool for %q: %w", options.Path, openErr), db.Close())
		}
		readPool.SetMaxOpenConns(maxReadConnections)
		readPool.SetMaxIdleConns(maxIdleReadConnections)
		readPool.SetConnMaxLifetime(0)
		if pingErr := readPool.Ping(); pingErr != nil {
			return nil, errors.Join(fmt.Errorf("verifying sqlite read pool for %q: %w", options.Path, pingErr), readPool.Close(), db.Close())
		}
		readDB = readPool
	}

	maxWatchEvents := options.MaxWatchEvents
	if maxWatchEvents == 0 {
		maxWatchEvents = DefaultMaxWatchEvents
	}
	compactionInterval := min(maxWatchEvents, watchCompactionInterval)
	if compactionInterval < 1 {
		compactionInterval = 1
	}

	return &Store{
		db:                 db,
		readDB:             readDB,
		maxWatchEvents:     maxWatchEvents,
		compactionInterval: compactionInterval,
		nowFunc:            options.Now,
		subscribers:        make(map[*watchSubscriber]struct{}),
	}, nil
}

func isInMemoryDatabasePath(path string) bool {
	target, rawQuery, hasQuery := strings.Cut(path, "?")
	isFileURI := strings.HasPrefix(target, "file:")
	if strings.TrimPrefix(target, "file:") == ":memory:" {
		return true
	}
	if isFileURI && hasQuery {
		values, err := url.ParseQuery(rawQuery)
		if err == nil && strings.EqualFold(values.Get("mode"), "memory") {
			return true
		}
	}
	return false
}

func buildReadOnlyDSN(path string) string {
	separator := "?"
	if strings.Contains(path, "?") {
		separator = "&"
	}
	return path + separator + "_busy_timeout=5000&_query_only=1"
}

func initializeDatabase(db *sql.DB, inMemory bool) error {
	pragmas := []string{
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA foreign_keys = ON;",
	}
	if !inMemory {
		pragmas = append([]string{
			"PRAGMA journal_mode = WAL;",
			"PRAGMA synchronous = NORMAL;",
		}, pragmas...)
	}
	for _, statement := range pragmas {
		if _, err := db.Exec(statement); err != nil {
			return fmt.Errorf("executing %q: %w", statement, err)
		}
	}

	const schemaSQL = `
CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value INTEGER NOT NULL
);

INSERT OR IGNORE INTO meta (key, value) VALUES ('resource_version', 1);
INSERT OR IGNORE INTO meta (key, value) VALUES ('compacted_resource_version', 0);

CREATE TABLE IF NOT EXISTS objects (
	kind             TEXT NOT NULL,
	namespace        TEXT NOT NULL,
	name             TEXT NOT NULL,
	uid              TEXT NOT NULL,
	resource_version INTEGER NOT NULL,
	generation       INTEGER NOT NULL,
	data             BLOB NOT NULL,
	PRIMARY KEY (kind, namespace, name)
);

CREATE INDEX IF NOT EXISTS idx_objects_kind_namespace ON objects (kind, namespace, name);

CREATE TABLE IF NOT EXISTS object_labels (
	kind        TEXT NOT NULL,
	namespace   TEXT NOT NULL,
	name        TEXT NOT NULL,
	label_key   TEXT NOT NULL,
	label_value TEXT NOT NULL,
	PRIMARY KEY (kind, namespace, name, label_key),
	FOREIGN KEY (kind, namespace, name) REFERENCES objects (kind, namespace, name) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_object_labels_cluster_ordered ON object_labels (kind, label_key, label_value, namespace, name);

CREATE TABLE IF NOT EXISTS object_owners (
	kind       TEXT NOT NULL,
	namespace  TEXT NOT NULL,
	name       TEXT NOT NULL,
	owner_kind TEXT NOT NULL,
	owner_name TEXT NOT NULL,
	owner_uid  TEXT NOT NULL,
	PRIMARY KEY (kind, namespace, name, owner_uid),
	FOREIGN KEY (kind, namespace, name) REFERENCES objects (kind, namespace, name) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_object_owners_lookup ON object_owners (namespace, owner_kind, owner_uid);

CREATE TABLE IF NOT EXISTS watch_events (
	rv         INTEGER PRIMARY KEY,
	event_type TEXT NOT NULL,
	kind       TEXT NOT NULL,
	namespace  TEXT NOT NULL,
	name       TEXT NOT NULL,
	data       BLOB NOT NULL,
	prev_data  BLOB
);

CREATE INDEX IF NOT EXISTS idx_watch_events_kind_rv ON watch_events (kind, rv);
`
	if _, err := db.Exec(schemaSQL); err != nil {
		return fmt.Errorf("initializing sqlite schema: %w", err)
	}
	return nil
}

// Close closes all active watch subscribers and the underlying SQLite database.
func (s *Store) Close() error {
	s.CloseWatches()

	s.subscribersMutex.Lock()
	if s.closed {
		s.subscribersMutex.Unlock()
		return nil
	}
	s.closed = true
	s.subscribersMutex.Unlock()

	var closeErrors []error
	if s.readDB != nil && s.readDB != s.db {
		closeErrors = append(closeErrors, s.readDB.Close())
	}
	if s.db != nil {
		closeErrors = append(closeErrors, s.db.Close())
	}
	return errors.Join(closeErrors...)
}

func (s *Store) now() time.Time {
	if s.nowFunc != nil {
		return s.nowFunc().UTC()
	}
	return time.Now().UTC()
}

// Create persists a new Run, Session, or SessionMessage object in SQLite.
func (s *Store) Create(ctx context.Context, kind, namespace, generateName string, input Object) (Object, error) {
	object, err := s.prepareNewObject(kind, namespace, generateName, input)
	if err != nil {
		return nil, err
	}
	info, _ := getObjectInfo(object)
	name := info.name

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning create transaction: %w", err)
	}
	defer rollbackTx(tx)

	var existing int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM objects WHERE kind = ? AND namespace = ? AND name = ?`, kind, namespace, name).Scan(&existing)
	if err == nil {
		return nil, apierrors.NewAlreadyExists(groupResourceForKind(kind), name)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("checking existing %s %s/%s: %w", kind, namespace, name, err)
	}

	resourceVersion, err := allocateResourceVersion(ctx, tx)
	if err != nil {
		return nil, err
	}
	setObjectResourceVersion(object, strconv.FormatInt(resourceVersion, 10))

	data, err := marshalObject(object)
	if err != nil {
		return nil, err
	}
	if err := insertObjectRow(ctx, tx, kind, object, resourceVersion, data); err != nil {
		return nil, err
	}
	if err := insertWatchEventRow(ctx, tx, resourceVersion, watch.Added, kind, namespace, name, data, nil); err != nil {
		return nil, err
	}
	if err := s.maybeCompactWatchEvents(ctx, tx, resourceVersion); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing create %s %s/%s: %w", kind, namespace, name, err)
	}

	created := cloneObject(object)
	s.broadcast([]WatchEvent{{
		ResourceVersion: resourceVersion,
		Type:            watch.Added,
		Kind:            kind,
		Namespace:       namespace,
		Name:            name,
		Object:          cloneObject(created),
	}})
	return created, nil
}

func (s *Store) prepareNewObject(kind, namespace, generateName string, input Object) (Object, error) {
	if namespace == "" {
		return nil, apierrors.NewBadRequest("namespace is required")
	}
	if err := validateObjectKind(kind, input); err != nil {
		return nil, err
	}

	object := cloneObject(input)
	info, _ := getObjectInfo(object)
	if info.namespace != "" && info.namespace != namespace {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("object namespace %q does not match request namespace %q", info.namespace, namespace))
	}

	effectiveGenerateName := generateName
	if effectiveGenerateName == "" {
		effectiveGenerateName = info.generateName
	}

	name := info.name
	if name == "" {
		if effectiveGenerateName != "" {
			suffix, err := randomNameSuffix()
			if err != nil {
				return nil, fmt.Errorf("generating object name: %w", err)
			}
			name = effectiveGenerateName + suffix
		} else {
			return nil, apierrors.NewBadRequest("metadata.name or metadata.generateName is required")
		}
	}

	initializeNewObject(object, namespace, name, effectiveGenerateName, uuid.NewString(), s.now().Truncate(time.Second))
	return object, nil
}

// Get retrieves a single Run, Session, or SessionMessage by kind, namespace, and name.
func (s *Store) Get(ctx context.Context, kind, namespace, name string) (Object, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}
	var data []byte
	err := s.readDB.QueryRowContext(ctx,
		`SELECT data FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		kind, namespace, name,
	).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, apierrors.NewNotFound(groupResourceForKind(kind), name)
	}
	if err != nil {
		return nil, fmt.Errorf("getting %s %s/%s: %w", kind, namespace, name, err)
	}
	return unmarshalObject(kind, data)
}

// ListStream streams matching objects directly from a SQLite read snapshot
// without materializing all matching rows in memory. Callers must call Close
// when finished to release the underlying SQLite cursor and read transaction.
type ListStream struct {
	tx              *sql.Tx
	rows            *sql.Rows
	kind            string
	options         ListOptions
	resourceVersion string

	emittedCount  int64
	lastNamespace string
	lastName      string
	nextContinue  string
	done          bool
}

// ResourceVersion returns the store resource version of the list snapshot.
func (l *ListStream) ResourceVersion() string {
	return l.resourceVersion
}

// Continue returns the pagination continue token once iteration reaches options.Limit
// with additional matching rows remaining. Callers should read this after Next returns ok=false.
func (l *ListStream) Continue() string {
	return l.nextContinue
}

// Next advances the SQLite cursor to the next matching object.
// When iteration completes without error, Next returns (nil, false, nil).
func (l *ListStream) Next() (Object, bool, error) {
	if l.done {
		return nil, false, nil
	}
	for l.rows.Next() {
		var data []byte
		if err := l.rows.Scan(&data); err != nil {
			l.done = true
			return nil, false, fmt.Errorf("scanning %s row: %w", l.kind, err)
		}
		object, err := unmarshalObject(l.kind, data)
		if err != nil {
			l.done = true
			return nil, false, err
		}
		if !matchesSelectors(object, l.options.LabelSelector, l.options.FieldSelector) {
			continue
		}
		if l.options.Limit > 0 && l.emittedCount >= l.options.Limit {
			nextContinue, encodeErr := encodeListCursor(listCursor{
				AfterNamespace: l.lastNamespace,
				AfterName:      l.lastName,
			})
			if encodeErr != nil {
				l.done = true
				return nil, false, encodeErr
			}
			l.nextContinue = nextContinue
			l.done = true
			return nil, false, nil
		}
		info, _ := getObjectInfo(object)
		l.emittedCount++
		l.lastNamespace = info.namespace
		l.lastName = info.name
		return object, true, nil
	}
	l.done = true
	if err := l.rows.Err(); err != nil {
		return nil, false, fmt.Errorf("iterating %s rows: %w", l.kind, err)
	}
	return nil, false, nil
}

// Close releases the underlying SQLite cursor and read transaction.
func (l *ListStream) Close() {
	if l.rows != nil {
		closeRows(l.rows)
		l.rows = nil
	}
	if l.tx != nil {
		rollbackTx(l.tx)
		l.tx = nil
	}
	l.done = true
}

// OpenList opens a consistent read snapshot and returns a ListStream yielding objects
// matching the provided kind, namespace, label selector, field selector, and pagination options.
func (s *Store) OpenList(ctx context.Context, kind string, options ListOptions) (*ListStream, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}

	var cursor *listCursor
	if options.Continue != "" {
		decoded, err := decodeListCursor(options.Continue)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("invalid continue token: %v", err))
		}
		cursor = decoded
	}

	tx, err := s.readDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("beginning list transaction: %w", err)
	}

	currentResourceVersion, err := readMetaInt64(ctx, tx, metaKeyResourceVersion)
	if err != nil {
		rollbackTx(tx)
		return nil, err
	}

	stream, err := openListStreamInTx(ctx, tx, kind, options, cursor)
	if err != nil {
		rollbackTx(tx)
		return nil, err
	}
	stream.resourceVersion = strconv.FormatInt(currentResourceVersion, 10)
	if stream.done {
		rollbackTx(tx)
		return stream, nil
	}
	stream.tx = tx
	return stream, nil
}

// List returns objects matching the provided kind, namespace, label selector, field selector, and pagination options.
func (s *Store) List(ctx context.Context, kind string, options ListOptions) (*ListResult, error) {
	stream, err := s.OpenList(ctx, kind, options)
	if err != nil {
		return nil, err
	}
	defer stream.Close()

	items, nextContinue, err := drainListStream(stream)
	if err != nil {
		return nil, err
	}

	return &ListResult{
		Items:           items,
		ResourceVersion: stream.ResourceVersion(),
		Continue:        nextContinue,
	}, nil
}

// Update replaces metadata and spec of an existing object while preserving its status subresource.
func (s *Store) Update(ctx context.Context, kind, namespace, name string, input Object) (Object, error) {
	if err := validateObjectKind(kind, input); err != nil {
		return nil, err
	}
	return s.updateObject(ctx, kind, namespace, name, false, func(existing Object) (Object, error) {
		updated := cloneObject(input)
		existingInfo, _ := getObjectInfo(existing)
		updatedInfo, _ := getObjectInfo(updated)
		if updatedInfo.name != "" && updatedInfo.name != name {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object name %q does not match URL name %q", updatedInfo.name, name))
		}
		if updatedInfo.namespace != "" && updatedInfo.namespace != namespace {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object namespace %q does not match URL namespace %q", updatedInfo.namespace, namespace))
		}
		if err := checkResourceVersionConflict(kind, name, existingInfo.resourceVersion, updatedInfo.resourceVersion); err != nil {
			return nil, err
		}
		setObjectNamespaceName(updated, namespace, name)
		return updated, nil
	})
}

// UpdateStatus replaces only the status subresource of an existing object.
func (s *Store) UpdateStatus(ctx context.Context, kind, namespace, name string, input Object) (Object, error) {
	if err := validateObjectKind(kind, input); err != nil {
		return nil, err
	}
	return s.updateObject(ctx, kind, namespace, name, true, func(existing Object) (Object, error) {
		existingInfo, _ := getObjectInfo(existing)
		inputInfo, _ := getObjectInfo(input)
		if inputInfo.name != "" && inputInfo.name != name {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object name %q does not match URL name %q", inputInfo.name, name))
		}
		if inputInfo.namespace != "" && inputInfo.namespace != namespace {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("object namespace %q does not match URL namespace %q", inputInfo.namespace, namespace))
		}
		if err := checkResourceVersionConflict(kind, name, existingInfo.resourceVersion, inputInfo.resourceVersion); err != nil {
			return nil, err
		}
		updated := cloneObject(existing)
		copyStatus(updated, input)
		return updated, nil
	})
}

// Patch applies a MergePatch or JSONPatch to metadata and spec while preserving status.
func (s *Store) Patch(ctx context.Context, kind, namespace, name string, patchType types.PatchType, patchData []byte) (Object, error) {
	return s.updateObject(ctx, kind, namespace, name, false, func(existing Object) (Object, error) {
		return applyObjectPatch(kind, namespace, name, existing, patchType, patchData, false)
	})
}

// PatchStatus applies a MergePatch or JSONPatch to the status subresource only.
func (s *Store) PatchStatus(ctx context.Context, kind, namespace, name string, patchType types.PatchType, patchData []byte) (Object, error) {
	return s.updateObject(ctx, kind, namespace, name, true, func(existing Object) (Object, error) {
		return applyObjectPatch(kind, namespace, name, existing, patchType, patchData, true)
	})
}

func (s *Store) updateObject(
	ctx context.Context,
	kind, namespace, name string,
	statusOnly bool,
	mutate func(existing Object) (Object, error),
) (Object, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning update transaction: %w", err)
	}
	defer rollbackTx(tx)

	existing, existingData, err := loadObjectInTx(ctx, tx, kind, namespace, name)
	if err != nil {
		return nil, err
	}

	updated, err := mutate(existing)
	if err != nil {
		return nil, err
	}
	preserveImmutableFields(existing, updated, statusOnly)

	updatedInfo, _ := getObjectInfo(updated)
	var emitted []WatchEvent
	if !statusOnly && updatedInfo.hasDeletion && len(updatedInfo.finalizers) == 0 {
		events, deleteErr := s.deleteObjectImmediateInTx(ctx, tx, kind, updated, metav1.DeletePropagationBackground)
		if deleteErr != nil {
			return nil, deleteErr
		}
		if len(events) > 0 {
			setObjectResourceVersion(updated, strconv.FormatInt(events[0].ResourceVersion, 10))
		}
		emitted = append(emitted, events...)
	} else {
		event, persistErr := s.persistUpdatedObjectInTx(ctx, tx, kind, existing, existingData, updated)
		if persistErr != nil {
			return nil, persistErr
		}
		emitted = append(emitted, event)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing update %s %s/%s: %w", kind, namespace, name, err)
	}

	s.broadcast(emitted)
	return cloneObject(updated), nil
}

func preserveImmutableFields(existing, updated Object, statusOnly bool) {
	if updatedRun, ok := updated.(*apiv1alpha1.Run); ok {
		if existingRun, ok := existing.(*apiv1alpha1.Run); ok {
			preserveRunImmutableFields(existingRun, updatedRun, statusOnly)
		}
		return
	}

	existingProtobuf, ok := existing.(protoObject)
	if !ok {
		return
	}
	existingMeta := existingProtobuf.GetMetadata()
	updatedMeta := ensureMetadata(updated)
	updatedMeta.Name = existingMeta.GetName()
	updatedMeta.Namespace = existingMeta.GetNamespace()
	updatedMeta.Uid = existingMeta.GetUid()
	updatedMeta.CreationTimestamp = cloneTimestamp(existingMeta.GetCreationTimestamp())
	updatedMeta.DeletionTimestamp = cloneTimestamp(existingMeta.GetDeletionTimestamp())
	if statusOnly {
		updatedMeta.Labels = maps.Clone(existingMeta.GetLabels())
		updatedMeta.Annotations = maps.Clone(existingMeta.GetAnnotations())
		updatedMeta.OwnerReferences = cloneOwnerReferences(existingMeta.GetOwnerReferences())
		updatedMeta.Finalizers = slices.Clone(existingMeta.GetFinalizers())
		updatedMeta.Generation = existingMeta.GetGeneration()
		copySpec(updated, existing)
		return
	}
	copyStatus(updated, existing)
	generation := existingMeta.GetGeneration()
	if specChanged(existing, updated) {
		generation++
	}
	updatedMeta.Generation = generation
}

func preserveRunImmutableFields(existingRun, updatedRun *apiv1alpha1.Run, statusOnly bool) {
	updatedRun.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
	updatedRun.Name = existingRun.Name
	updatedRun.GenerateName = existingRun.GenerateName
	updatedRun.Namespace = existingRun.Namespace
	updatedRun.UID = existingRun.UID
	updatedRun.CreationTimestamp = existingRun.CreationTimestamp
	updatedRun.DeletionTimestamp = existingRun.DeletionTimestamp.DeepCopy()
	if statusOnly {
		updatedRun.Labels = maps.Clone(existingRun.Labels)
		updatedRun.Annotations = maps.Clone(existingRun.Annotations)
		updatedRun.OwnerReferences = cloneKubernetesOwnerReferences(existingRun.OwnerReferences)
		updatedRun.Finalizers = slices.Clone(existingRun.Finalizers)
		updatedRun.Generation = existingRun.Generation
		updatedRun.Spec = *existingRun.Spec.DeepCopy()
		return
	}
	updatedRun.Status = *existingRun.Status.DeepCopy()
	generation := existingRun.Generation
	if !equality.Semantic.DeepEqual(existingRun.Spec, updatedRun.Spec) {
		generation++
	}
	updatedRun.Generation = generation
}

func (s *Store) persistUpdatedObjectInTx(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	existing Object,
	existingData []byte,
	updated Object,
) (WatchEvent, error) {
	resourceVersion, err := allocateResourceVersion(ctx, tx)
	if err != nil {
		return WatchEvent{}, err
	}
	setObjectResourceVersion(updated, strconv.FormatInt(resourceVersion, 10))
	updatedInfo, _ := getObjectInfo(updated)

	updatedData, err := marshalObject(updated)
	if err != nil {
		return WatchEvent{}, err
	}
	if err := upsertObjectRow(ctx, tx, kind, updated, resourceVersion, updatedData); err != nil {
		return WatchEvent{}, err
	}
	if err := insertWatchEventRow(ctx, tx, resourceVersion, watch.Modified, kind, updatedInfo.namespace, updatedInfo.name, updatedData, existingData); err != nil {
		return WatchEvent{}, err
	}
	if err := s.maybeCompactWatchEvents(ctx, tx, resourceVersion); err != nil {
		return WatchEvent{}, err
	}
	return WatchEvent{
		ResourceVersion: resourceVersion,
		Type:            watch.Modified,
		Kind:            kind,
		Namespace:       updatedInfo.namespace,
		Name:            updatedInfo.name,
		Object:          cloneObject(updated),
		PreviousObject:  cloneObject(existing),
	}, nil
}

// Delete removes an object (or marks it with deletionTimestamp if finalizers are present)
// and applies ownerReferences cascade deletion according to propagationPolicy.
func (s *Store) Delete(ctx context.Context, kind, namespace, name string, options DeleteOptions) (Object, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}

	propagation := metav1.DeletePropagationBackground
	if options.PropagationPolicy != nil && *options.PropagationPolicy != "" {
		propagation = *options.PropagationPolicy
	}

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning delete transaction: %w", err)
	}
	defer rollbackTx(tx)

	existing, existingData, err := loadObjectInTx(ctx, tx, kind, namespace, name)
	if err != nil {
		return nil, err
	}

	existingInfo, _ := getObjectInfo(existing)
	if options.Preconditions != nil {
		if options.Preconditions.UID != nil && string(*options.Preconditions.UID) != existingInfo.uid {
			return nil, apierrors.NewConflict(groupResourceForKind(kind), name, fmt.Errorf("precondition failed: UID mismatch"))
		}
		if options.Preconditions.ResourceVersion != nil && *options.Preconditions.ResourceVersion != existingInfo.resourceVersion {
			return nil, apierrors.NewConflict(groupResourceForKind(kind), name, fmt.Errorf("precondition failed: resourceVersion mismatch"))
		}
	}

	result, emitted, err := s.deleteLoadedObjectInTx(ctx, tx, kind, existing, existingData, propagation)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing delete %s %s/%s: %w", kind, namespace, name, err)
	}

	s.broadcast(emitted)
	return cloneObject(result), nil
}

// DeleteCollection deletes all objects of kind in namespace matching options.LabelSelector and options.FieldSelector.
func (s *Store) DeleteCollection(ctx context.Context, kind, namespace string, listOptions ListOptions, deleteOptions DeleteOptions) (*ListResult, error) {
	if err := validateKind(kind); err != nil {
		return nil, err
	}
	listOptions.Namespace = namespace

	propagation := metav1.DeletePropagationBackground
	if deleteOptions.PropagationPolicy != nil && *deleteOptions.PropagationPolicy != "" {
		propagation = *deleteOptions.PropagationPolicy
	}

	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("beginning delete collection transaction: %w", err)
	}
	defer rollbackTx(tx)

	items, _, err := queryMatchingObjects(ctx, tx, kind, listOptions, nil)
	if err != nil {
		return nil, err
	}

	deletedItems := make([]Object, 0, len(items))
	var emitted []WatchEvent
	for _, item := range items {
		itemInfo, _ := getObjectInfo(item)
		current, currentData, loadErr := loadObjectInTx(ctx, tx, kind, itemInfo.namespace, itemInfo.name)
		if apierrors.IsNotFound(loadErr) {
			continue
		}
		if loadErr != nil {
			return nil, loadErr
		}
		result, events, deleteErr := s.deleteLoadedObjectInTx(ctx, tx, kind, current, currentData, propagation)
		if deleteErr != nil {
			return nil, deleteErr
		}
		deletedItems = append(deletedItems, result)
		emitted = append(emitted, events...)
	}

	currentResourceVersion, err := readMetaInt64(ctx, tx, metaKeyResourceVersion)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing delete collection %s/%s: %w", namespace, kind, err)
	}

	s.broadcast(emitted)
	return &ListResult{
		Items:           deletedItems,
		ResourceVersion: strconv.FormatInt(currentResourceVersion, 10),
	}, nil
}

func (s *Store) deleteLoadedObjectInTx(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	existing Object,
	existingData []byte,
	propagation metav1.DeletionPropagation,
) (Object, []WatchEvent, error) {
	existingInfo, _ := getObjectInfo(existing)
	if len(existingInfo.finalizers) > 0 {
		if existingInfo.hasDeletion {
			return existing, nil, nil
		}
		updated := cloneObject(existing)
		markObjectForDeletion(updated, s.now().Truncate(time.Second))

		event, err := s.persistUpdatedObjectInTx(ctx, tx, kind, existing, existingData, updated)
		if err != nil {
			return nil, nil, err
		}
		return updated, []WatchEvent{event}, nil
	}

	events, err := s.deleteObjectImmediateInTx(ctx, tx, kind, existing, propagation)
	if err != nil {
		return nil, nil, err
	}
	deletedResult := cloneObject(existing)
	if len(events) > 0 {
		setObjectResourceVersion(deletedResult, strconv.FormatInt(events[0].ResourceVersion, 10))
	}
	return deletedResult, events, nil
}

func (s *Store) deleteObjectImmediateInTx(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	target Object,
	propagation metav1.DeletionPropagation,
) ([]WatchEvent, error) {
	targetInfo, _ := getObjectInfo(target)
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		kind, targetInfo.namespace, targetInfo.name,
	); err != nil {
		return nil, fmt.Errorf("deleting %s %s/%s: %w", kind, targetInfo.namespace, targetInfo.name, err)
	}

	resourceVersion, err := allocateResourceVersion(ctx, tx)
	if err != nil {
		return nil, err
	}
	deletedObject := cloneObject(target)
	setObjectResourceVersion(deletedObject, strconv.FormatInt(resourceVersion, 10))

	deletedData, err := marshalObject(deletedObject)
	if err != nil {
		return nil, err
	}
	if err := insertWatchEventRow(ctx, tx, resourceVersion, watch.Deleted, kind, targetInfo.namespace, targetInfo.name, deletedData, nil); err != nil {
		return nil, err
	}
	if err := s.maybeCompactWatchEvents(ctx, tx, resourceVersion); err != nil {
		return nil, err
	}

	emitted := []WatchEvent{{
		ResourceVersion: resourceVersion,
		Type:            watch.Deleted,
		Kind:            kind,
		Namespace:       targetInfo.namespace,
		Name:            targetInfo.name,
		Object:          cloneObject(deletedObject),
	}}

	dependentEvents, err := s.handleDependentsOnDeleteInTx(ctx, tx, kind, target, propagation)
	if err != nil {
		return nil, err
	}
	return append(emitted, dependentEvents...), nil
}

func (s *Store) handleDependentsOnDeleteInTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerKind string,
	owner Object,
	propagation metav1.DeletionPropagation,
) ([]WatchEvent, error) {
	ownerInfo, _ := getObjectInfo(owner)
	dependents, err := findDependentsInTx(ctx, tx, ownerInfo.namespace, ownerKind, ownerInfo.uid)
	if err != nil {
		return nil, err
	}

	var emitted []WatchEvent
	for _, dependent := range dependents {
		dependentObject, dependentData, loadErr := loadObjectInTx(ctx, tx, dependent.kind, dependent.namespace, dependent.name)
		if apierrors.IsNotFound(loadErr) {
			continue
		}
		if loadErr != nil {
			return nil, loadErr
		}

		if propagation == metav1.DeletePropagationOrphan {
			event, orphanErr := s.orphanDependentInTx(ctx, tx, dependent.kind, dependentObject, dependentData, ownerKind, ownerInfo.uid)
			if orphanErr != nil {
				return nil, orphanErr
			}
			emitted = append(emitted, event)
			continue
		}

		_, cascadeEvents, cascadeErr := s.deleteLoadedObjectInTx(ctx, tx, dependent.kind, dependentObject, dependentData, propagation)
		if cascadeErr != nil {
			return nil, cascadeErr
		}
		emitted = append(emitted, cascadeEvents...)
	}
	return emitted, nil
}

func (s *Store) orphanDependentInTx(
	ctx context.Context,
	tx *sql.Tx,
	dependentKind string,
	dependentObject Object,
	dependentData []byte,
	ownerKind string,
	ownerUID string,
) (WatchEvent, error) {
	updatedDependent := cloneObject(dependentObject)
	removeObjectOwnerReference(updatedDependent, ownerKind, ownerUID)
	return s.persistUpdatedObjectInTx(ctx, tx, dependentKind, dependentObject, dependentData, updatedDependent)
}

type dependentKey struct {
	kind      string
	namespace string
	name      string
}

func findDependentsInTx(ctx context.Context, tx *sql.Tx, namespace, ownerKind, ownerUID string) ([]dependentKey, error) {
	if ownerUID == "" {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT kind, namespace, name FROM object_owners WHERE namespace = ? AND owner_kind = ? AND owner_uid = ? ORDER BY kind, namespace, name`,
		namespace, ownerKind, ownerUID,
	)
	if err != nil {
		return nil, fmt.Errorf("querying dependents for %s/%s: %w", ownerKind, ownerUID, err)
	}
	defer closeRows(rows)

	var dependents []dependentKey
	for rows.Next() {
		var key dependentKey
		if err := rows.Scan(&key.kind, &key.namespace, &key.name); err != nil {
			return nil, fmt.Errorf("scanning dependent row: %w", err)
		}
		dependents = append(dependents, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating dependent rows: %w", err)
	}
	return dependents, nil
}

func queryMatchingObjects(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	options ListOptions,
	cursor *listCursor,
) ([]Object, string, error) {
	stream, err := openListStreamInTx(ctx, tx, kind, options, cursor)
	if err != nil {
		return nil, "", err
	}
	defer stream.Close()
	return drainListStream(stream)
}

func openListStreamInTx(
	ctx context.Context,
	tx *sql.Tx,
	kind string,
	options ListOptions,
	cursor *listCursor,
) (*ListStream, error) {
	query, args, empty := buildListQuery(kind, options, cursor)
	if empty {
		return &ListStream{
			kind:    kind,
			options: options,
			done:    true,
		}, nil
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("listing %s: %w", kind, err)
	}
	return &ListStream{
		rows:    rows,
		kind:    kind,
		options: options,
	}, nil
}

func drainListStream(stream *ListStream) ([]Object, string, error) {
	items := make([]Object, 0)
	for {
		object, ok, err := stream.Next()
		if err != nil {
			return nil, "", err
		}
		if !ok {
			break
		}
		items = append(items, object)
	}
	return items, stream.Continue(), nil
}

func buildListQuery(kind string, options ListOptions, cursor *listCursor) (string, []any, bool) {
	labelKey, labelValue, hasIndexLabel := firstEqualityLabelRequirement(options.LabelSelector)
	exactName, hasExactName := exactFieldRequirement(options.FieldSelector, "metadata.name")
	exactNamespace, hasExactNamespace := exactFieldRequirement(options.FieldSelector, "metadata.namespace")

	namespaceFilter := options.Namespace
	if hasExactNamespace {
		if namespaceFilter != "" && namespaceFilter != exactNamespace {
			return "", nil, true
		}
		namespaceFilter = exactNamespace
	}

	if cursor != nil && namespaceFilter != "" && cursor.AfterNamespace > namespaceFilter {
		return "", nil, true
	}

	var queryBuilder strings.Builder
	var args []any
	alias := "o"
	if hasIndexLabel {
		alias = "l"
		queryBuilder.WriteString(`SELECT o.data FROM object_labels l INNER JOIN objects o ON o.kind = l.kind AND o.namespace = l.namespace AND o.name = l.name WHERE l.kind = ? AND l.label_key = ? AND l.label_value = ?`)
		args = append(args, kind, labelKey, labelValue)
	} else {
		queryBuilder.WriteString(`SELECT o.data FROM objects o WHERE o.kind = ?`)
		args = append(args, kind)
	}

	if namespaceFilter != "" {
		queryBuilder.WriteString(` AND ` + alias + `.namespace = ?`)
		args = append(args, namespaceFilter)
	}
	if hasExactName {
		queryBuilder.WriteString(` AND ` + alias + `.name = ?`)
		args = append(args, exactName)
	}
	if cursor != nil {
		if namespaceFilter != "" {
			if cursor.AfterNamespace == namespaceFilter {
				queryBuilder.WriteString(` AND ` + alias + `.name > ?`)
				args = append(args, cursor.AfterName)
			}
		} else {
			queryBuilder.WriteString(` AND (` + alias + `.namespace, ` + alias + `.name) > (?, ?)`)
			args = append(args, cursor.AfterNamespace, cursor.AfterName)
		}
	}
	queryBuilder.WriteString(` ORDER BY ` + alias + `.namespace ASC, ` + alias + `.name ASC`)
	return queryBuilder.String(), args, false
}

func firstEqualityLabelRequirement(selector labels.Selector) (string, string, bool) {
	if selector == nil || selector.Empty() {
		return "", "", false
	}
	requirements, selectable := selector.Requirements()
	if !selectable {
		return "", "", false
	}
	for _, requirement := range requirements {
		if requirement.Operator() == selection.Equals || requirement.Operator() == selection.DoubleEquals {
			values := requirement.Values()
			if values.Len() == 1 {
				for value := range values {
					return requirement.Key(), value, true
				}
			}
		}
	}
	return "", "", false
}

func exactFieldRequirement(selector fields.Selector, fieldName string) (string, bool) {
	if selector == nil || selector.Empty() {
		return "", false
	}
	for _, requirement := range selector.Requirements() {
		if requirement.Field == fieldName && (requirement.Operator == selection.Equals || requirement.Operator == selection.DoubleEquals) {
			return requirement.Value, true
		}
	}
	return "", false
}

func matchesSelectors(object Object, labelSelector labels.Selector, fieldSelector fields.Selector) bool {
	info, ok := getObjectInfo(object)
	if !ok {
		return false
	}
	if labelSelector != nil && !labelSelector.Empty() {
		if !labelSelector.Matches(labels.Set(info.labels)) {
			return false
		}
	}
	if fieldSelector != nil && !fieldSelector.Empty() {
		objectFields := fields.Set{
			"metadata.name":      info.name,
			"metadata.namespace": info.namespace,
		}
		if !fieldSelector.Matches(objectFields) {
			return false
		}
	}
	return true
}

func loadObjectInTx(ctx context.Context, tx *sql.Tx, kind, namespace, name string) (Object, []byte, error) {
	var data []byte
	err := tx.QueryRowContext(ctx,
		`SELECT data FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		kind, namespace, name,
	).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, apierrors.NewNotFound(groupResourceForKind(kind), name)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("loading %s %s/%s: %w", kind, namespace, name, err)
	}
	object, err := unmarshalObject(kind, data)
	if err != nil {
		return nil, nil, err
	}
	return object, data, nil
}

func allocateResourceVersion(ctx context.Context, tx *sql.Tx) (int64, error) {
	if _, err := tx.ExecContext(ctx, `UPDATE meta SET value = value + 1 WHERE key = ?`, metaKeyResourceVersion); err != nil {
		return 0, fmt.Errorf("incrementing resource version: %w", err)
	}
	return readMetaInt64(ctx, tx, metaKeyResourceVersion)
}

func readMetaInt64(ctx context.Context, tx *sql.Tx, key string) (int64, error) {
	var value int64
	if err := tx.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, key).Scan(&value); err != nil {
		return 0, fmt.Errorf("reading meta key %q: %w", key, err)
	}
	return value, nil
}

func insertObjectRow(ctx context.Context, tx *sql.Tx, kind string, object Object, resourceVersion int64, data []byte) error {
	info, _ := getObjectInfo(object)
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO objects (kind, namespace, name, uid, resource_version, generation, data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		kind, info.namespace, info.name, info.uid, resourceVersion, info.generation, data,
	); err != nil {
		return fmt.Errorf("inserting %s %s/%s: %w", kind, info.namespace, info.name, err)
	}
	return replaceObjectIndexes(ctx, tx, kind, object)
}

func upsertObjectRow(ctx context.Context, tx *sql.Tx, kind string, object Object, resourceVersion int64, data []byte) error {
	info, _ := getObjectInfo(object)
	if _, err := tx.ExecContext(ctx,
		`UPDATE objects SET resource_version = ?, generation = ?, data = ? WHERE kind = ? AND namespace = ? AND name = ?`,
		resourceVersion, info.generation, data, kind, info.namespace, info.name,
	); err != nil {
		return fmt.Errorf("updating %s %s/%s: %w", kind, info.namespace, info.name, err)
	}
	return replaceObjectIndexes(ctx, tx, kind, object)
}

func replaceObjectIndexes(ctx context.Context, tx *sql.Tx, kind string, object Object) error {
	info, _ := getObjectInfo(object)
	namespace := info.namespace
	name := info.name

	if _, err := tx.ExecContext(ctx, `DELETE FROM object_labels WHERE kind = ? AND namespace = ? AND name = ?`, kind, namespace, name); err != nil {
		return fmt.Errorf("clearing labels for %s %s/%s: %w", kind, namespace, name, err)
	}
	for labelKey, labelValue := range info.labels {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO object_labels (kind, namespace, name, label_key, label_value) VALUES (?, ?, ?, ?, ?)`,
			kind, namespace, name, labelKey, labelValue,
		); err != nil {
			return fmt.Errorf("inserting label %q for %s %s/%s: %w", labelKey, kind, namespace, name, err)
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM object_owners WHERE kind = ? AND namespace = ? AND name = ?`, kind, namespace, name); err != nil {
		return fmt.Errorf("clearing owners for %s %s/%s: %w", kind, namespace, name, err)
	}
	for _, owner := range objectOwnerReferences(object) {
		if owner.uid == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO object_owners (kind, namespace, name, owner_kind, owner_name, owner_uid) VALUES (?, ?, ?, ?, ?, ?)`,
			kind, namespace, name, owner.kind, owner.name, owner.uid,
		); err != nil {
			return fmt.Errorf("inserting owner %s/%s for %s %s/%s: %w", owner.kind, owner.name, kind, namespace, name, err)
		}
	}
	return nil
}

func applyObjectPatch(
	kind, namespace, name string,
	existing Object,
	patchType types.PatchType,
	patchData []byte,
	statusOnly bool,
) (Object, error) {
	originalJSON, err := json.Marshal(existing)
	if err != nil {
		return nil, fmt.Errorf("marshaling existing %s for patch: %w", kind, err)
	}

	var patchedJSON []byte
	switch patchType {
	case types.MergePatchType, types.StrategicMergePatchType:
		patchedJSON, err = jsonpatch.MergePatch(originalJSON, patchData)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("invalid merge patch: %v", err))
		}
	case types.JSONPatchType:
		patch, decodeErr := jsonpatch.DecodePatch(patchData)
		if decodeErr != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("invalid json patch: %v", decodeErr))
		}
		patchedJSON, err = patch.Apply(originalJSON)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("applying json patch: %v", err))
		}
	default:
		return nil, apierrors.NewGenericServerResponse(415, "patch", groupResourceForKind(kind), name, fmt.Sprintf("unsupported patch media type %q", patchType), 0, false)
	}

	patchedObject := newEmptyObject(kind)
	if err := json.Unmarshal(patchedJSON, patchedObject); err != nil {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("unmarshaling patched %s: %v", kind, err))
	}

	existingInfo, _ := getObjectInfo(existing)
	patchedInfo, _ := getObjectInfo(patchedObject)
	if patchedInfo.name != "" && patchedInfo.name != name {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("cannot change object name from %q to %q", name, patchedInfo.name))
	}
	if patchedInfo.namespace != "" && patchedInfo.namespace != namespace {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("cannot change object namespace from %q to %q", namespace, patchedInfo.namespace))
	}
	if err := checkResourceVersionConflict(kind, name, existingInfo.resourceVersion, patchedInfo.resourceVersion); err != nil {
		return nil, err
	}

	if statusOnly {
		result := cloneObject(existing)
		copyStatus(result, patchedObject)
		return result, nil
	}
	return patchedObject, nil
}

func checkResourceVersionConflict(kind, name, existingResourceVersion, incomingResourceVersion string) error {
	if incomingResourceVersion != "" && incomingResourceVersion != existingResourceVersion {
		return apierrors.NewConflict(
			groupResourceForKind(kind),
			name,
			fmt.Errorf("the object has been modified; please apply your changes to the latest version and try again (got resourceVersion %q, current %q)", incomingResourceVersion, existingResourceVersion),
		)
	}
	return nil
}

func validateKind(kind string) error {
	switch kind {
	case KindSession, KindSessionMessage, KindRun:
		return nil
	default:
		return apierrors.NewBadRequest(fmt.Sprintf("unsupported kind %q", kind))
	}
}

func validateObjectKind(kind string, object Object) error {
	switch kind {
	case KindSession:
		if typed, ok := object.(*protov1alpha1.Session); ok && typed != nil {
			return nil
		}
	case KindSessionMessage:
		if typed, ok := object.(*protov1alpha1.SessionMessage); ok && typed != nil {
			return nil
		}
	case KindRun:
		if typed, ok := object.(*apiv1alpha1.Run); ok && typed != nil {
			return nil
		}
	default:
		return apierrors.NewBadRequest(fmt.Sprintf("unsupported kind %q", kind))
	}
	return apierrors.NewBadRequest(fmt.Sprintf("unexpected object type %T for kind %q", object, kind))
}

func groupResourceForKind(kind string) schema.GroupResource {
	switch kind {
	case KindSession:
		return schema.GroupResource{Group: GroupName, Resource: ResourceSessions}
	case KindSessionMessage:
		return schema.GroupResource{Group: GroupName, Resource: ResourceSessionMessages}
	case KindRun:
		return schema.GroupResource{Group: GroupName, Resource: ResourceRuns}
	default:
		return schema.GroupResource{Group: GroupName, Resource: strings.ToLower(kind) + "s"}
	}
}

func newEmptyObject(kind string) Object {
	switch kind {
	case KindSession:
		return &protov1alpha1.Session{}
	case KindSessionMessage:
		return &protov1alpha1.SessionMessage{}
	case KindRun:
		return &apiv1alpha1.Run{}
	default:
		return nil
	}
}

func getObjectInfo(object Object) (objectInfo, bool) {
	switch typed := object.(type) {
	case *apiv1alpha1.Run:
		if typed == nil {
			return objectInfo{}, false
		}
		return objectInfo{
			namespace:       typed.Namespace,
			name:            typed.Name,
			generateName:    typed.GenerateName,
			uid:             string(typed.UID),
			resourceVersion: typed.ResourceVersion,
			generation:      typed.Generation,
			hasDeletion:     typed.DeletionTimestamp != nil && !typed.DeletionTimestamp.IsZero(),
			labels:          typed.Labels,
			finalizers:      typed.Finalizers,
		}, true
	case protoObject:
		if typed == nil {
			return objectInfo{}, false
		}
		metadata := typed.GetMetadata()
		return objectInfo{
			namespace:       metadata.GetNamespace(),
			name:            metadata.GetName(),
			uid:             metadata.GetUid(),
			resourceVersion: metadata.GetResourceVersion(),
			generation:      metadata.GetGeneration(),
			hasDeletion:     metadata.GetDeletionTimestamp() != nil,
			labels:          metadata.GetLabels(),
			finalizers:      metadata.GetFinalizers(),
		}, true
	default:
		return objectInfo{}, false
	}
}

func initializeNewObject(object Object, namespace, name, generateName, uid string, now time.Time) {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		run.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
		run.Namespace = namespace
		run.Name = name
		if generateName != "" && run.GenerateName == "" {
			run.GenerateName = generateName
		}
		run.Status = apiv1alpha1.RunStatus{}
		run.UID = types.UID(uid)
		run.Generation = 1
		run.CreationTimestamp = metav1.NewTime(now)
		run.DeletionTimestamp = nil
		return
	}
	clearStatus(object)
	metadata := ensureMetadata(object)
	metadata.Namespace = namespace
	metadata.Name = name
	metadata.Uid = uid
	metadata.Generation = 1
	metadata.CreationTimestamp = timestamppb.New(now)
	metadata.DeletionTimestamp = nil
}

func setObjectResourceVersion(object Object, resourceVersion string) {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		run.ResourceVersion = resourceVersion
		return
	}
	ensureMetadata(object).ResourceVersion = resourceVersion
}

func setObjectNamespaceName(object Object, namespace, name string) {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		run.Namespace = namespace
		run.Name = name
		return
	}
	metadata := ensureMetadata(object)
	metadata.Namespace = namespace
	metadata.Name = name
}

func markObjectForDeletion(object Object, now time.Time) {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		deletionTime := metav1.NewTime(now)
		run.DeletionTimestamp = &deletionTime
		run.Generation++
		return
	}
	metadata := ensureMetadata(object)
	metadata.DeletionTimestamp = timestamppb.New(now)
	metadata.Generation++
}

func objectOwnerReferences(object Object) []ownerReferenceEntry {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		entries := make([]ownerReferenceEntry, 0, len(run.OwnerReferences))
		for _, reference := range run.OwnerReferences {
			entries = append(entries, ownerReferenceEntry{
				kind: reference.Kind,
				name: reference.Name,
				uid:  string(reference.UID),
			})
		}
		return entries
	}
	if protobufObject, ok := object.(protoObject); ok {
		references := protobufObject.GetMetadata().GetOwnerReferences()
		entries := make([]ownerReferenceEntry, 0, len(references))
		for _, reference := range references {
			entries = append(entries, ownerReferenceEntry{
				kind: reference.GetKind(),
				name: reference.GetName(),
				uid:  reference.GetUid(),
			})
		}
		return entries
	}
	return nil
}

func removeObjectOwnerReference(object Object, ownerKind, ownerUID string) {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		filtered := make([]metav1.OwnerReference, 0, len(run.OwnerReferences))
		for _, reference := range run.OwnerReferences {
			if reference.Kind == ownerKind && string(reference.UID) == ownerUID {
				continue
			}
			filtered = append(filtered, reference)
		}
		run.OwnerReferences = filtered
		return
	}
	metadata := ensureMetadata(object)
	filtered := make([]*protov1alpha1.OwnerReference, 0, len(metadata.OwnerReferences))
	for _, reference := range metadata.OwnerReferences {
		if reference.GetKind() == ownerKind && reference.GetUid() == ownerUID {
			continue
		}
		filtered = append(filtered, reference)
	}
	metadata.OwnerReferences = filtered
}

func ensureMetadata(object Object) *protov1alpha1.ObjectMeta {
	switch typed := object.(type) {
	case *protov1alpha1.Session:
		if typed.Metadata == nil {
			typed.Metadata = &protov1alpha1.ObjectMeta{}
		}
		return typed.Metadata
	case *protov1alpha1.SessionMessage:
		if typed.Metadata == nil {
			typed.Metadata = &protov1alpha1.ObjectMeta{}
		}
		return typed.Metadata
	default:
		return &protov1alpha1.ObjectMeta{}
	}
}

func cloneObject(object Object) Object {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		return run.DeepCopy()
	}
	if protobufObject, ok := object.(protoObject); ok {
		return proto.CloneOf(protobufObject)
	}
	return nil
}

func cloneTimestamp(value *timestamppb.Timestamp) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return proto.CloneOf(value)
}

func cloneOwnerReferences(references []*protov1alpha1.OwnerReference) []*protov1alpha1.OwnerReference {
	if len(references) == 0 {
		return nil
	}
	cloned := make([]*protov1alpha1.OwnerReference, len(references))
	for i, reference := range references {
		cloned[i] = proto.CloneOf(reference)
	}
	return cloned
}

func cloneKubernetesOwnerReferences(references []metav1.OwnerReference) []metav1.OwnerReference {
	if len(references) == 0 {
		return nil
	}
	cloned := make([]metav1.OwnerReference, len(references))
	for i := range references {
		references[i].DeepCopyInto(&cloned[i])
	}
	return cloned
}

func clearStatus(object Object) {
	switch typed := object.(type) {
	case *protov1alpha1.Session:
		typed.Status = nil
	case *protov1alpha1.SessionMessage:
		typed.Status = nil
	}
}

func copyStatus(destination, source Object) {
	switch destinationTyped := destination.(type) {
	case *protov1alpha1.Session:
		if sourceTyped, ok := source.(*protov1alpha1.Session); ok {
			destinationTyped.Status = proto.CloneOf(sourceTyped.Status)
		}
	case *protov1alpha1.SessionMessage:
		if sourceTyped, ok := source.(*protov1alpha1.SessionMessage); ok {
			destinationTyped.Status = proto.CloneOf(sourceTyped.Status)
		}
	case *apiv1alpha1.Run:
		if sourceTyped, ok := source.(*apiv1alpha1.Run); ok {
			destinationTyped.Status = *sourceTyped.Status.DeepCopy()
		}
	}
}

func copySpec(destination, source Object) {
	switch destinationTyped := destination.(type) {
	case *protov1alpha1.Session:
		if sourceTyped, ok := source.(*protov1alpha1.Session); ok {
			destinationTyped.Spec = proto.CloneOf(sourceTyped.Spec)
		}
	case *protov1alpha1.SessionMessage:
		if sourceTyped, ok := source.(*protov1alpha1.SessionMessage); ok {
			destinationTyped.Spec = proto.CloneOf(sourceTyped.Spec)
		}
	}
}

func specChanged(existing, updated Object) bool {
	switch existingTyped := existing.(type) {
	case *protov1alpha1.Session:
		if updatedTyped, ok := updated.(*protov1alpha1.Session); ok {
			return !proto.Equal(existingTyped.GetSpec(), updatedTyped.GetSpec())
		}
	case *protov1alpha1.SessionMessage:
		if updatedTyped, ok := updated.(*protov1alpha1.SessionMessage); ok {
			return !proto.Equal(existingTyped.GetSpec(), updatedTyped.GetSpec())
		}
	}
	return false
}

func marshalObject(object Object) ([]byte, error) {
	if run, ok := object.(*apiv1alpha1.Run); ok {
		run.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
		data, err := json.Marshal(run)
		if err != nil {
			return nil, fmt.Errorf("marshaling %s JSON: %w", KindRun, err)
		}
		return data, nil
	}
	if protobufObject, ok := object.(protoObject); ok {
		data, err := proto.Marshal(protobufObject)
		if err != nil {
			return nil, fmt.Errorf("marshaling protobuf %T: %w", object, err)
		}
		return data, nil
	}
	return nil, fmt.Errorf("unsupported object type %T", object)
}

func unmarshalObject(kind string, data []byte) (Object, error) {
	if kind == KindRun {
		object := &apiv1alpha1.Run{}
		if err := json.Unmarshal(data, object); err != nil {
			return nil, fmt.Errorf("unmarshaling %s JSON: %w", kind, err)
		}
		object.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
		return object, nil
	}
	object, ok := newEmptyObject(kind).(protoObject)
	if !ok {
		return nil, fmt.Errorf("unsupported kind %q", kind)
	}
	if err := proto.Unmarshal(data, object); err != nil {
		return nil, fmt.Errorf("unmarshaling %s protobuf: %w", kind, err)
	}
	return object, nil
}

func encodeListCursor(cursor listCursor) (string, error) {
	raw, err := json.Marshal(cursor)
	if err != nil {
		return "", fmt.Errorf("encoding list cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func decodeListCursor(token string) (*listCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, err
	}
	var cursor listCursor
	if err := json.Unmarshal(raw, &cursor); err != nil {
		return nil, err
	}
	return &cursor, nil
}

func randomNameSuffix() (string, error) {
	var raw [4]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func rollbackTx(tx *sql.Tx) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		log.Printf("sessionserver: error rolling back sqlite transaction: %v", err)
	}
}

func closeRows(rows *sql.Rows) {
	if err := rows.Close(); err != nil {
		log.Printf("sessionserver: error closing sqlite rows: %v", err)
	}
}
