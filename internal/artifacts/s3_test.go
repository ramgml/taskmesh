package artifacts_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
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
	"github.com/taskmesh/taskmesh/internal/config"
	"github.com/taskmesh/taskmesh/internal/domain"
)

// fakeS3 is a minimal path-style S3 server for the REST subset the adapter
// uses: single and multipart Put, Get, Head, Delete and paginated List.
type fakeObject struct {
	body    []byte
	meta    map[string]string
	lastMod time.Time
}

type fakeUpload struct {
	key   string
	meta  map[string]string
	parts map[int32][]byte
}

type fakeS3 struct {
	mu          sync.Mutex
	objects     map[string]*fakeObject
	uploads     map[string]*fakeUpload
	uploadSeq   int
	failPuts    int
	corruptPuts bool
	pageSize    int
	requests    []string
	server      *httptest.Server
}

const fakeBucket = "test-bucket"

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	fake := &fakeS3{
		objects:  map[string]*fakeObject{},
		uploads:  map[string]*fakeUpload{},
		pageSize: 2,
	}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.handle))
	t.Cleanup(fake.server.Close)
	return fake
}

func (f *fakeS3) storage(t *testing.T) *artifacts.S3Storage {
	t.Helper()
	return f.storageWith(t, 16<<20, 8<<20, 4)
}

func (f *fakeS3) storageWith(t *testing.T, threshold, partSize int64, concurrency int) *artifacts.S3Storage {
	t.Helper()
	storage, err := artifacts.NewS3Storage(artifacts.S3Options{
		Endpoint:                f.server.URL,
		Bucket:                  fakeBucket,
		Region:                  "us-east-1",
		AccessKeyID:             "test-access",
		SecretAccessKey:         "test-secret",
		ForcePathStyle:          true,
		MultipartThresholdBytes: threshold,
		PartSizeBytes:           partSize,
		Concurrency:             concurrency,
	})
	if err != nil {
		t.Fatalf("NewS3Storage: %v", err)
	}
	return storage
}

func (f *fakeS3) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, r.Method+" "+r.URL.Path)

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ := strings.Cut(trimmed, "/")
	if bucket != fakeBucket {
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	query := r.URL.Query()
	uploadID := query.Get("uploadId")

	meta := map[string]string{}
	for name, values := range r.Header {
		if strings.HasPrefix(strings.ToLower(name), "x-amz-meta-") {
			meta[strings.ToLower(strings.TrimPrefix(strings.ToLower(name), "x-amz-meta-"))] = values[0]
		}
	}

	switch {
	case r.Method == http.MethodPut && query.Get("partNumber") != "":
		body, _ := io.ReadAll(r.Body)
		number, _ := strconv.Atoi(query.Get("partNumber"))
		upload := f.uploads[uploadID]
		if upload == nil {
			writeS3Error(w, http.StatusNotFound, "NoSuchUpload")
			return
		}
		upload.parts[int32(number)] = body
		w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, number))
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodPost && query.Has("uploads"):
		body, _ := io.ReadAll(r.Body)
		_, _ = body, uploadID
		f.uploadSeq++
		id := fmt.Sprintf("upload-%d", f.uploadSeq)
		f.uploads[id] = &fakeUpload{key: key, meta: meta, parts: map[int32][]byte{}}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(struct {
			XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
			Bucket   string   `xml:"Bucket"`
			Key      string   `xml:"Key"`
			UploadID string   `xml:"UploadId"`
		}{Bucket: bucket, Key: key, UploadID: id})

	case r.Method == http.MethodPost && uploadID != "":
		upload := f.uploads[uploadID]
		if upload == nil {
			writeS3Error(w, http.StatusNotFound, "NoSuchUpload")
			return
		}
		var complete struct {
			Parts []struct {
				PartNumber int32 `xml:"PartNumber"`
			} `xml:"Part"`
		}
		_ = xml.NewDecoder(r.Body).Decode(&complete)
		if r.Header.Get("If-None-Match") == "*" {
			if _, exists := f.objects[upload.key]; exists {
				writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
				return
			}
		}
		numbers := make([]int, 0, len(upload.parts))
		for n := range upload.parts {
			numbers = append(numbers, int(n))
		}
		sort.Ints(numbers)
		var body []byte
		for _, n := range numbers {
			body = append(body, upload.parts[int32(n)]...)
		}
		f.objects[upload.key] = &fakeObject{body: body, meta: upload.meta, lastMod: time.Now().UTC()}
		delete(f.uploads, uploadID)
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(struct {
			XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
			Location string   `xml:"Location"`
			Bucket   string   `xml:"Bucket"`
			Key      string   `xml:"Key"`
			ETag     string   `xml:"ETag"`
		}{Location: f.server.URL + "/" + bucket + "/" + upload.key,
			Bucket: bucket, Key: upload.key, ETag: `"complete"`})

	case r.Method == http.MethodDelete && uploadID != "":
		delete(f.uploads, uploadID)
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		if f.failPuts > 0 {
			f.failPuts--
			writeS3Error(w, http.StatusInternalServerError, "InternalError")
			return
		}
		if r.Header.Get("If-None-Match") == "*" {
			if _, exists := f.objects[key]; exists {
				writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
				return
			}
		}
		if f.corruptPuts && len(body) > 0 {
			body = append([]byte(nil), body...)
			body[0] ^= 0xff
		}
		f.objects[key] = &fakeObject{body: body, meta: meta, lastMod: time.Now().UTC()}
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodGet && key == "":
		f.list(w, r, query.Get("prefix"), query.Get("continuation-token"))

	case r.Method == http.MethodGet:
		object := f.objects[key]
		if object == nil {
			writeS3Error(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		writeObjectHeaders(w, object)
		_, _ = w.Write(object.body)

	case r.Method == http.MethodHead:
		object := f.objects[key]
		if object == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeObjectHeaders(w, object)

	case r.Method == http.MethodDelete:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)

	default:
		writeS3Error(w, http.StatusBadRequest, "BadRequest")
	}
}

func writeObjectHeaders(w http.ResponseWriter, object *fakeObject) {
	w.Header().Set("Content-Length", strconv.Itoa(len(object.body)))
	w.Header().Set("ETag", `"etag"`)
	w.Header().Set("Last-Modified", object.lastMod.Format(http.TimeFormat))
	for name, value := range object.meta {
		w.Header().Set("x-amz-meta-"+name, value)
	}
}

func writeS3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
	}{Code: code})
}

type listContents struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	Size         int64  `xml:"Size"`
	ETag         string `xml:"ETag"`
}

func (f *fakeS3) list(w http.ResponseWriter, r *http.Request, prefix, token string) {
	var keys []string
	for key := range f.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	start := 0
	if token != "" {
		start, _ = strconv.Atoi(token)
	}
	end := start + f.pageSize
	if end > len(keys) {
		end = len(keys)
	}
	truncated := end < len(keys)
	result := struct {
		XMLName               xml.Name       `xml:"ListBucketResult"`
		Name                  string         `xml:"Name"`
		Prefix                string         `xml:"Prefix"`
		KeyCount              int            `xml:"KeyCount"`
		MaxKeys               int            `xml:"MaxKeys"`
		IsTruncated           bool           `xml:"IsTruncated"`
		Contents              []listContents `xml:"Contents"`
		NextContinuationToken string         `xml:"NextContinuationToken,omitempty"`
	}{Name: fakeBucket, Prefix: prefix, KeyCount: end - start, MaxKeys: f.pageSize,
		IsTruncated: truncated}
	for _, key := range keys[start:end] {
		object := f.objects[key]
		result.Contents = append(result.Contents, listContents{
			Key:          key,
			LastModified: object.lastMod.Format("2006-01-02T15:04:05.000Z"),
			Size:         int64(len(object.body)),
			ETag:         `"etag"`,
		})
	}
	if truncated {
		result.NextContinuationToken = strconv.Itoa(end)
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(result)
}

func (f *fakeS3) objectCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.objects)
}

func (f *fakeS3) get(key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	object := f.objects[key]
	if object == nil {
		return nil, false
	}
	return append([]byte(nil), object.body...), true
}

func TestS3StoragePutOpenRemoveHeadVerify(t *testing.T) {
	fake := newFakeS3(t)
	storage := fake.storage(t)
	ctx := context.Background()

	artifactID := domain.ArtifactID(uuid.NewString())
	runID := domain.RunID(uuid.NewString())
	content := []byte("hello s3")
	ref, size, err := storage.Put(ctx, string(runID)+"/"+string(artifactID),
		bytes.NewReader(content))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	wantKey, err := artifacts.S3KeyForArtifact(artifactID)
	if err != nil {
		t.Fatalf("S3KeyForArtifact: %v", err)
	}
	if ref != wantKey {
		t.Fatalf("ref = %q, want object key %q", ref, wantKey)
	}
	if size != int64(len(content)) {
		t.Fatalf("size = %d", size)
	}
	// Path-style addressing: /bucket/key.
	if got := fake.requests[0]; !strings.HasPrefix(got, "PUT /"+fakeBucket+"/") {
		t.Fatalf("first request = %q, want path-style", got)
	}

	head, err := storage.Head(ctx, ref)
	if err != nil || !head.Exists || head.Size != int64(len(content)) {
		t.Fatalf("Head = %+v, %v", head, err)
	}
	if head.SHA256 == "" {
		t.Fatal("Head must report the sha256 metadata")
	}

	body, err := storage.Open(ctx, "s3://"+fakeBucket+"/"+ref)
	if err != nil {
		t.Fatalf("Open s3 ref: %v", err)
	}
	data, _ := io.ReadAll(body)
	_ = body.Close()
	if !bytes.Equal(data, content) {
		t.Fatalf("Open content = %q", data)
	}

	if err := storage.Verify(ctx, ref, head.Size, head.SHA256); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	wrong := strings.Repeat("0", 64)
	if err := storage.Verify(ctx, ref, head.Size, wrong); !errors.Is(err, artifacts.ErrChecksumMismatch) {
		t.Fatalf("Verify wrong sha = %v, want checksum mismatch", err)
	}

	if err := storage.Remove(ctx, ref); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := storage.Remove(ctx, ref); err != nil {
		t.Fatalf("Remove again must be idempotent: %v", err)
	}
	head, err = storage.Head(ctx, ref)
	if err != nil || head.Exists {
		t.Fatalf("Head after remove = %+v, %v", head, err)
	}
}

func TestS3StorageMultipart(t *testing.T) {
	fake := newFakeS3(t)
	storage := fake.storageWith(t, 10, 5, 2)
	ctx := context.Background()

	artifactID := domain.ArtifactID(uuid.NewString())
	content := []byte("0123456789abcdefghij-tail")
	ref, size, err := storage.Put(ctx, string(artifactID), bytes.NewReader(content))
	if err != nil {
		t.Fatalf("Put multipart: %v", err)
	}
	if size != int64(len(content)) {
		t.Fatalf("size = %d", size)
	}
	stored, ok := fake.get(ref)
	if !ok || !bytes.Equal(stored, content) {
		t.Fatalf("stored = %q ok=%v", stored, ok)
	}
	fake.mu.Lock()
	uploads := len(fake.uploads)
	fake.mu.Unlock()
	if uploads != 0 {
		t.Fatalf("multipart uploads left behind: %d", uploads)
	}
}

func TestS3StorageRetriesTransient500(t *testing.T) {
	fake := newFakeS3(t)
	fake.failPuts = 1
	storage := fake.storage(t)

	artifactID := domain.ArtifactID(uuid.NewString())
	if _, _, err := storage.Put(context.Background(), string(artifactID),
		bytes.NewReader([]byte("retry me"))); err != nil {
		t.Fatalf("Put with one transient 500: %v", err)
	}
}

func TestS3StorageCorruptPutIsDetectedAndRemoved(t *testing.T) {
	fake := newFakeS3(t)
	fake.corruptPuts = true
	storage := fake.storage(t)

	artifactID := domain.ArtifactID(uuid.NewString())
	key, _ := artifacts.S3KeyForArtifact(artifactID)
	_, _, err := storage.Put(context.Background(), string(artifactID),
		bytes.NewReader([]byte("original bytes")))
	if !errors.Is(err, artifacts.ErrChecksumMismatch) {
		t.Fatalf("Put corrupt = %v, want checksum mismatch", err)
	}
	if _, ok := fake.get(key); ok {
		t.Fatal("corrupt object must be removed after a failed verification")
	}
}

func TestS3StorageConditionalPutKeepsOriginal(t *testing.T) {
	fake := newFakeS3(t)
	storage := fake.storage(t)
	ctx := context.Background()

	artifactID := domain.ArtifactID(uuid.NewString())
	ref, _, err := storage.Put(ctx, string(artifactID), bytes.NewReader([]byte("first")))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, _, err := storage.Put(ctx, string(artifactID), bytes.NewReader([]byte("second"))); err == nil {
		t.Fatal("a second Put of another content under the same key must fail")
	}
	stored, _ := fake.get(ref)
	if string(stored) != "first" {
		t.Fatalf("stored = %q, want the first content", stored)
	}
}

func TestS3StorageListPaginationAndRefs(t *testing.T) {
	fake := newFakeS3(t)
	storage := fake.storage(t)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		id := domain.ArtifactID(uuid.NewString())
		if _, _, err := storage.Put(ctx, string(id), bytes.NewReader([]byte("x"))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	objects, err := storage.List(ctx, "artifacts/v1/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(objects) != 5 {
		t.Fatalf("List returned %d objects, want 5", len(objects))
	}
	for _, object := range objects {
		if _, ok := artifacts.ArtifactIDFromS3Key(object.Key); !ok {
			t.Fatalf("listed key %q is not canonical", object.Key)
		}
	}

	// A foreign bucket and a non-canonical key are rejected before any
	// request leaves the process.
	if _, err := storage.Open(ctx, "s3://other-bucket/artifacts/v1/ab/"+uuid.NewString()); err == nil {
		t.Fatal("Open of a foreign bucket ref must fail")
	}
	if _, err := storage.Open(ctx, "artifacts/v1/zz/not-a-uuid"); err == nil {
		t.Fatal("Open of a non-canonical key must fail")
	}
}

func TestS3KeyLayout(t *testing.T) {
	id := domain.ArtifactID("3f6d8a2e-1234-4abc-8def-0123456789ab")
	key, err := artifacts.S3KeyForArtifact(id)
	if err != nil {
		t.Fatalf("S3KeyForArtifact: %v", err)
	}
	if key != "artifacts/v1/3f/3f6d8a2e-1234-4abc-8def-0123456789ab" {
		t.Fatalf("key = %q", key)
	}
	if _, err := artifacts.S3KeyForArtifact("not-a-uuid"); err == nil {
		t.Fatal("invalid artifact id must be rejected")
	}
	if _, ok := artifacts.ArtifactIDFromS3Key("artifacts/v1/00/3f6d8a2e-1234-4abc-8def-0123456789ab"); ok {
		t.Fatal("prefix mismatch must be rejected")
	}
	if _, ok := artifacts.ArtifactIDFromS3Key("artifacts/v1/3f/3F6D8A2E-1234-4ABC-8DEF-0123456789AB"); ok {
		t.Fatal("non-canonical (upper-case) key must be rejected")
	}
}

func TestS3StorageCancelledContext(t *testing.T) {
	fake := newFakeS3(t)
	storage := fake.storage(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := storage.Put(ctx, uuid.NewString(), bytes.NewReader([]byte("x"))); err == nil {
		t.Fatal("Put with a cancelled context must fail")
	}
}

func TestNewConfiguredStorage(t *testing.T) {
	fake := newFakeS3(t)

	filesystem, err := artifacts.NewConfiguredStorage(config.ArtifactConfig{
		Backend: "filesystem", RootDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("filesystem storage: %v", err)
	}
	if _, ok := filesystem.(*artifacts.LocalStorage); !ok {
		t.Fatalf("filesystem backend = %T", filesystem)
	}

	s3Storage, err := artifacts.NewConfiguredStorage(config.ArtifactConfig{
		Backend:           "s3",
		S3Endpoint:        fake.server.URL,
		S3Bucket:          fakeBucket,
		S3Region:          "us-east-1",
		S3AccessKeyID:     "a",
		S3SecretAccessKey: "b",
		S3ForcePathStyle:  true,
	})
	if err != nil {
		t.Fatalf("s3 storage: %v", err)
	}
	if _, ok := s3Storage.(*artifacts.S3Storage); !ok {
		t.Fatalf("s3 backend = %T", s3Storage)
	}

	if _, err := artifacts.NewConfiguredStorage(config.ArtifactConfig{
		Backend: "tape",
	}); err == nil {
		t.Fatal("unknown backend must fail")
	}
}
