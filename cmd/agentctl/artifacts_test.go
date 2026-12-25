package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// sha256Hex is the expected checksum of test payloads.
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// multipartCapture is what the mock server extracts from an upload.
type multipartCapture struct {
	fields      map[string]string
	fileName    string
	fileType    string
	content     []byte
	requestKey  string
	contentType string
	path        string
}

// parseUpload parses a recorded multipart body the way the server handler
// does: the file part first, later name/media_type fields override it.
func parseUpload(t *testing.T, contentType string, body []byte) (fields map[string]string, fileName, fileContent string) {
	t.Helper()
	fields = map[string]string{}
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		t.Fatalf("server: bad content type %q: %v", contentType, err)
	}
	mr := multipart.NewReader(bytes.NewReader(body), params["boundary"])
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("server: NextPart: %v", err)
		}
		data, _ := io.ReadAll(part)
		if part.FormName() == "file" {
			fileName = part.FileName()
			fileContent = string(data)
		} else {
			fields[part.FormName()] = string(data)
		}
	}
	return fields, fileName, fileContent
}

// TestArtifactPutMultipart drives a real multipart parse on the server
// side, mirroring the server handler's field override order.
func TestArtifactPutMultipart(t *testing.T) {
	content := []byte("hello artifact\n")
	dir := t.TempDir()
	filePath := writeTemp(t, dir, "result.txt", string(content))
	wantSHA := sha256Hex(content)

	var captured multipartCapture
	mock := newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		captured.requestKey = r.Header.Get("X-Request-Key")
		captured.contentType = r.Header.Get("Content-Type")
		captured.path = r.URL.Path
		var capturedContent string
		captured.fields, captured.fileName, capturedContent = parseUpload(t, r.Header.Get("Content-Type"), body)
		captured.content = []byte(capturedContent)
		captured.fileType = captured.fields["media_type"]
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"id":"art1","run_id":"r1","name":%q,"size":%d,"sha256":%q,"state":"finalized"}`,
			captured.fields["name"], len(captured.content), wantSHA)
	})

	args := []string{"--json", "artifacts", "put", "r1", "--file", filePath,
		"--name", "Report final.txt", "--media-type", "text/plain", "--fencing-token", "42"}
	code, stdout, stderr, _ := runCLI(t, args, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("put exit=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if !strings.Contains(stdout, `"id":"art1"`) {
		t.Fatalf("put --json stdout = %s", stdout)
	}
	if captured.path != "/v1/runs/r1/artifacts" {
		t.Errorf("path = %s", captured.path)
	}
	if !strings.HasPrefix(captured.contentType, "multipart/form-data; boundary=") {
		t.Errorf("Content-Type = %q", captured.contentType)
	}
	if len(captured.requestKey) != 36 {
		t.Errorf("auto request key = %q, want a generated key (mandatory for upload)", captured.requestKey)
	}
	if string(captured.content) != string(content) {
		t.Errorf("file content = %q", captured.content)
	}
	if captured.fileName != "result.txt" {
		t.Errorf("file part filename = %q", captured.fileName)
	}
	if captured.fields["name"] != "Report final.txt" {
		t.Errorf("name field = %q (the --name override must win over the file part)", captured.fields["name"])
	}
	if captured.fields["media_type"] != "text/plain" {
		t.Errorf("media_type = %q", captured.fields["media_type"])
	}
	if captured.fields["sha256"] != wantSHA {
		t.Errorf("sha256 field = %q, want computed %q", captured.fields["sha256"], wantSHA)
	}
	if captured.fields["fencing_token"] != "42" {
		t.Errorf("fencing_token = %q", captured.fields["fencing_token"])
	}
	assertTokenAbsent(t, testToken, stdout, stderr)
}

func TestArtifactPutExplicitSHAAndKey(t *testing.T) {
	dir := t.TempDir()
	filePath := writeTemp(t, dir, "a.bin", "xyz")
	var shaField, key string
	mock := newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		key = r.Header.Get("X-Request-Key")
		fields, _, _ := parseUpload(t, r.Header.Get("Content-Type"), body)
		shaField = fields["sha256"]
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"art2"}`)
	})
	args := []string{"artifacts", "put", "r1", "--file", filePath,
		"--sha256", strings.Repeat("ab", 32), "--request-key", "up-1"}
	code, _, stderr, _ := runCLI(t, args, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, stderr)
	}
	if shaField != strings.Repeat("ab", 32) {
		t.Errorf("explicit sha256 field = %q", shaField)
	}
	if key != "up-1" {
		t.Errorf("request key = %q", key)
	}
}

func TestArtifactPutLocalFailures(t *testing.T) {
	mock := newMockServer(t, jsonResponder(201, `{"id":"x"}`))
	env := envFor(mock.url())
	// Missing file: local file I/O, exit 7, no request.
	code, stdout, _, _ := runCLI(t, []string{"--json", "artifacts", "put", "r1",
		"--file", filepath.Join(t.TempDir(), "missing.bin")}, env)
	if code != exitFileIO {
		t.Fatalf("missing file exit=%d stdout=%s, want 7", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.Kind != kindFileIO {
		t.Fatalf("kind=%s, want file_io", body.Kind)
	}
	// stdin is not supported in the MVP.
	code, _, _, _ = runCLI(t, []string{"artifacts", "put", "r1", "--file", "-"}, env)
	if code != exitUsage {
		t.Fatalf("stdin --file exit=%d, want 1", code)
	}
	// Directory is not a regular file.
	code, _, _, _ = runCLI(t, []string{"artifacts", "put", "r1", "--file", t.TempDir()}, env)
	if code != exitFileIO {
		t.Fatalf("directory --file exit=%d, want 7", code)
	}
	if n := len(mock.requests()); n != 0 {
		t.Fatalf("local failures sent %d requests, want 0", n)
	}
}

func TestArtifactGet(t *testing.T) {
	mock := newMockServer(t, jsonResponder(200,
		`{"id":"art1","run_id":"r1","name":"a.txt","size":3,"sha256":"x","state":"finalized"}`))
	code, stdout, _, _ := runCLI(t, []string{"--json", "artifacts", "get", "art1"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("exit=%d stdout=%s", code, stdout)
	}
	reqs := mock.requests()
	if len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].Path != "/v1/artifacts/art1" {
		t.Fatalf("requests = %+v", reqs)
	}
}

// downloadServer serves content with a correct or wrong checksum header.
func downloadServer(t *testing.T, content []byte, shaHeader string, status int) *mockServer {
	t.Helper()
	return newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		if status != 200 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"code":"not_found","message":"no artifact"}`)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Artifact-SHA256", shaHeader)
		w.Header().Set("Content-Length", fmt.Sprint(len(content)))
		_, _ = w.Write(content)
	})
}

func TestArtifactDownloadToFile(t *testing.T) {
	content := []byte("binary\x00payload")
	mock := downloadServer(t, content, sha256Hex(content), 200)
	dir := t.TempDir()
	out := filepath.Join(dir, "out.bin")
	code, stdout, stderr, _ := runCLI(t, []string{"--json", "artifacts", "download", "art1",
		"--output", out}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("exit=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(content) {
		t.Fatalf("downloaded = %q, want %q", got, content)
	}
	if !strings.Contains(stdout, `"sha256":"`+sha256Hex(content)+`"`) {
		t.Fatalf("--json summary = %s", stdout)
	}
	reqs := mock.requests()
	if len(reqs) != 1 || reqs[0].Path != "/v1/artifacts/art1/content" || reqs[0].Method != http.MethodGet {
		t.Fatalf("requests = %+v", reqs)
	}
}

func TestArtifactDownloadChecksumMismatch(t *testing.T) {
	content := []byte("payload")
	mock := downloadServer(t, content, strings.Repeat("00", 32), 200)
	dir := t.TempDir()
	out := filepath.Join(dir, "out.bin")
	code, stdout, _, _ := runCLI(t, []string{"--json", "artifacts", "download", "art1",
		"--output", out}, envFor(mock.url()))
	if code != exitProtocol {
		t.Fatalf("exit=%d stdout=%s, want 4", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.Code != "checksum_mismatch" {
		t.Fatalf("code=%q, want checksum_mismatch", body.Code)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatal("target file must not exist after a checksum mismatch")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("leftover temp files after mismatch: %v", entries)
	}
}

func TestArtifactDownloadToStdout(t *testing.T) {
	content := []byte("streamed bytes")
	mock := downloadServer(t, content, sha256Hex(content), 200)
	code, stdout, stderr, _ := runCLI(t, []string{"artifacts", "download", "art1"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, stderr)
	}
	if stdout != string(content) {
		t.Fatalf("stdout = %q, want exact content %q", stdout, content)
	}
	if !strings.Contains(stderr, "downloaded artifact=art1") {
		t.Fatalf("stderr note = %q", stderr)
	}
}

func TestArtifactDownloadRefusesTerminalAnd404(t *testing.T) {
	content := []byte("x")
	mock := downloadServer(t, content, sha256Hex(content), 200)
	code, _, _, _ := runCLIWithTTY(t, []string{"artifacts", "download", "art1"}, envFor(mock.url()), true)
	if code != exitUsage {
		t.Fatalf("terminal stdout exit=%d, want 1", code)
	}
	if n := len(mock.requests()); n != 0 {
		t.Fatalf("terminal refusal sent %d requests", n)
	}
	// 404 envelope with --output: domain exit 5, no file created.
	mock404 := downloadServer(t, nil, "", 404)
	dir := t.TempDir()
	out := filepath.Join(dir, "out.bin")
	code, stdout, _, _ := runCLI(t, []string{"--json", "artifacts", "download", "art1",
		"--output", out}, envFor(mock404.url()))
	if code != exitDomain {
		t.Fatalf("404 exit=%d stdout=%s, want 5", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.Code != "not_found" {
		t.Fatalf("code=%q", body.Code)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatal("output must not be created on a domain error")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("leftover files: %v", entries)
	}
}

func TestArtifactDownloadOutputInMissingDir(t *testing.T) {
	content := []byte("x")
	mock := downloadServer(t, content, sha256Hex(content), 200)
	out := filepath.Join(t.TempDir(), "nope", "out.bin")
	code, stdout, _, _ := runCLI(t, []string{"--json", "artifacts", "download", "art1",
		"--output", out}, envFor(mock.url()))
	if code != exitFileIO {
		t.Fatalf("exit=%d stdout=%s, want 7", code, stdout)
	}
	if n := len(mock.requests()); n != 0 {
		t.Fatalf("unwritable output dir still sent %d requests (temp is created first)", n)
	}
}
