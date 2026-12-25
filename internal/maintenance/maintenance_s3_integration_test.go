//go:build integration

package maintenance

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/domain"
)

// minimalS3 is a path-style fake with just the operations the maintenance
// sweep and the storage need for single-object puts.
type minimalS3 struct {
	mu      sync.Mutex
	objects map[string]*minimalObject
	server  *httptest.Server
}

type minimalObject struct {
	body    []byte
	meta    map[string]string
	lastMod time.Time
}

func newMinimalS3(t *testing.T) *minimalS3 {
	t.Helper()
	fake := &minimalS3{objects: map[string]*minimalObject{}}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.handle))
	t.Cleanup(fake.server.Close)
	return fake
}

func (f *minimalS3) storage(t *testing.T) *artifacts.S3Storage {
	t.Helper()
	storage, err := artifacts.NewS3Storage(artifacts.S3Options{
		Endpoint:                f.server.URL,
		Bucket:                  "maintenance-bucket",
		Region:                  "us-east-1",
		AccessKeyID:             "test-access",
		SecretAccessKey:         "test-secret",
		ForcePathStyle:          true,
		PartSizeBytes:           8 << 20,
		MultipartThresholdBytes: 16 << 20,
		Concurrency:             1,
	})
	if err != nil {
		t.Fatalf("NewS3Storage: %v", err)
	}
	return storage
}

func (f *minimalS3) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	_, key, _ := strings.Cut(trimmed, "/")
	meta := map[string]string{}
	for name, values := range r.Header {
		if strings.HasPrefix(strings.ToLower(name), "x-amz-meta-") {
			meta[strings.ToLower(strings.TrimPrefix(strings.ToLower(name), "x-amz-meta-"))] = values[0]
		}
	}
	switch r.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("If-None-Match") == "*" {
			if _, exists := f.objects[key]; exists {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
		}
		f.objects[key] = &minimalObject{body: body, meta: meta, lastMod: time.Now().UTC()}
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		if key == "" {
			f.list(w, r)
			return
		}
		object := f.objects[key]
		if object == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		f.writeHeaders(w, object)
		_, _ = w.Write(object.body)
	case http.MethodHead:
		object := f.objects[key]
		if object == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		f.writeHeaders(w, object)
	case http.MethodDelete:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

func (f *minimalS3) writeHeaders(w http.ResponseWriter, object *minimalObject) {
	w.Header().Set("Content-Length", strconv.Itoa(len(object.body)))
	w.Header().Set("ETag", `"etag"`)
	for name, value := range object.meta {
		w.Header().Set("x-amz-meta-"+name, value)
	}
}

func (f *minimalS3) list(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	var keys []string
	for key := range f.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	start := 0
	if token := r.URL.Query().Get("continuation-token"); token != "" {
		start, _ = strconv.Atoi(token)
	}
	end := start + 2
	if end > len(keys) {
		end = len(keys)
	}
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
	b.WriteString("<ListBucketResult><Name>maintenance-bucket</Name>")
	fmt.Fprintf(&b, "<Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>2</MaxKeys>", prefix, end-start)
	if end < len(keys) {
		b.WriteString("<IsTruncated>true</IsTruncated>")
		fmt.Fprintf(&b, "<NextContinuationToken>%d</NextContinuationToken>", end)
	} else {
		b.WriteString("<IsTruncated>false</IsTruncated>")
	}
	for _, key := range keys[start:end] {
		object := f.objects[key]
		fmt.Fprintf(&b, "<Contents><Key>%s</Key><LastModified>%s</LastModified><Size>%d</Size><ETag>\"etag\"</ETag></Contents>",
			key, object.lastMod.Format("2006-01-02T15:04:05.000Z"), len(object.body))
	}
	b.WriteString("</ListBucketResult>")
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write([]byte(b.String()))
}

func (f *minimalS3) has(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.objects[key]
	return ok
}

func (f *minimalS3) setLastMod(key string, when time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if object := f.objects[key]; object != nil {
		object.lastMod = when
	}
}

func (f *minimalS3) putRaw(key string, body []byte, lastMod time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = &minimalObject{body: body, meta: map[string]string{}, lastMod: lastMod}
}

func TestS3StagedCleanupAndOrphanSweep(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	fake := newMinimalS3(t)
	s3Storage := fake.storage(t)
	s3Artifacts := artifacts.NewService(f.h.Pool, s3Storage)

	stageS3 := func(run domain.Run, name string) domain.Artifact {
		t.Helper()
		f.sequence++
		artifact, err := s3Artifacts.Create(ctx, f.principal, artifacts.CreateRequest{
			RunID:        run.ID,
			FencingToken: run.FencingToken,
			Name:         name,
			MediaType:    "text/plain",
			Content:      bytes.NewReader([]byte("s3 content of " + name)),
			RequestKey:   domain.RequestKey(fmt.Sprintf("s3-stage-%d", f.sequence)),
		})
		if err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
		return artifact
	}

	// Expired staged artifact of a terminal run: removed.
	terminalRun := f.newRun()
	expired := stageS3(terminalRun, "expired")
	f.finish(terminalRun, domain.TaskStatusDone)
	f.expire(expired.ID, 48*time.Hour)

	// Expired staged artifact of an active run: kept (the lease is not a
	// liveness signal).
	activeRun := f.newRun()
	active := stageS3(activeRun, "active")
	f.expire(active.ID, 48*time.Hour)
	f.expireLease(activeRun.ID)

	expiredKey, _ := artifacts.S3KeyForArtifact(expired.ID)
	activeKey, _ := artifacts.S3KeyForArtifact(active.ID)

	// An old unreferenced orphan is swept; a young one and an object with
	// an invalid key are left alone.
	orphanID := domain.ArtifactID(uuid.NewString())
	orphanKey, _ := artifacts.S3KeyForArtifact(orphanID)
	if _, _, err := s3Storage.Put(ctx, string(orphanID), bytes.NewReader([]byte("orphan"))); err != nil {
		t.Fatalf("Put orphan: %v", err)
	}
	fake.setLastMod(orphanKey, time.Now().UTC().Add(-48*time.Hour))

	youngID := domain.ArtifactID(uuid.NewString())
	youngKey, _ := artifacts.S3KeyForArtifact(youngID)
	if _, _, err := s3Storage.Put(ctx, string(youngID), bytes.NewReader([]byte("young"))); err != nil {
		t.Fatalf("Put young orphan: %v", err)
	}

	fake.putRaw("artifacts/v1/zz/not-a-uuid", []byte("junk"),
		time.Now().UTC().Add(-48*time.Hour))

	service := f.maintenance(Config{
		Backend: artifacts.BackendS3,
		S3:      s3Storage,
		DryRun:  true,
	})

	// Dry run reports the plan and changes nothing.
	stats, err := service.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !stats.DryRun || stats.Deleted != 1 || stats.OrphansRemoved != 1 {
		t.Fatalf("dry-run stats = %+v, want deleted=1 orphans=1", stats)
	}
	if !f.artifactExists(expired.ID) || !fake.has(expiredKey) || !fake.has(orphanKey) {
		t.Fatal("dry run must not delete metadata or objects")
	}

	// The real run removes metadata first, then the object; the orphan
	// sweep then removes the old unreferenced object.
	realService := f.maintenance(Config{
		Backend: artifacts.BackendS3,
		S3:      s3Storage,
		DryRun:  false,
	})
	stats, err = realService.Run(ctx)
	if err != nil {
		t.Fatalf("Run real: %v", err)
	}
	if stats.Deleted != 1 || stats.ContentRemoved != 1 || stats.OrphansRemoved != 1 {
		t.Fatalf("real stats = %+v, want deleted=1 content_removed=1 orphans=1", stats)
	}
	if f.artifactExists(expired.ID) {
		t.Fatal("expired staged row of a terminal run must be deleted")
	}
	if fake.has(expiredKey) {
		t.Fatal("expired staged object must be removed from S3")
	}
	if fake.has(orphanKey) {
		t.Fatal("old orphan object must be swept")
	}
	if !fake.has(youngKey) {
		t.Fatal("young orphan object must be kept")
	}
	if !fake.has("artifacts/v1/zz/not-a-uuid") {
		t.Fatal("object with an invalid key must be kept")
	}
	if !f.artifactExists(active.ID) || !fake.has(activeKey) {
		t.Fatal("staged artifact of an active run must be kept")
	}
	if got := f.eventCount(); got == 0 {
		t.Fatal("precondition: events exist")
	}
	before := f.eventCount()
	if _, err := realService.Run(ctx); err != nil {
		t.Fatalf("second Run must be a no-op: %v", err)
	}
	if f.eventCount() != before {
		t.Fatal("maintenance must not write events")
	}
}
