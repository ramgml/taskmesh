package runner

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// artifactResult is the answer of an upload of an artifact.
type artifactResult struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	MediaType string `json:"media_type"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
}

// artifactRequestKey returns the idempotency key of an artifact upload.
//
// The idempotency scope of the server is (agent, operation, key), and the run
// is only a part of the fingerprint. The run therefore has to be a part of the
// key: two runs of one agent that upload the same file (a repeated attempt
// often produces an identical report.md or agent.log) would otherwise share a
// key, and the second run would answer idempotency_conflict and lose its
// artifact.
//
// The name tells apart the uploads of one run (the archive, the bundle, the
// report and the log), and the content checksum tells apart two uploads of one
// run under the same name. A retry of the same logical upload rebuilds the
// very same key, so the server replays the stored artifact instead of creating
// a second one; an upload with different content is a different logical upload
// and gets its own key, which also matches the fingerprint (name, media type,
// size, sha256) the server compares on a replay.
//
// The digest keeps the key at a fixed length well below
// artifacts.MaxRequestKeyBytes even for a long artifact name, and it holds no
// content and no secret.
//
// The prefix keeps the keys of the runner apart from the keys of the executor.
// A sandboxed executor gets the token of the runner (agent.go, executorEnv),
// so its MCP artifact_put shares the scope (agent, operation, key) with the
// runner; an accidental collision is excluded by the prefix, and a deliberate
// one is harmless (a replay or an idempotency_conflict, never an overwrite).
func artifactRequestKey(runID, name, mediaType, contentSHA256 string) string {
	const prefix = "runner-artifact:"
	material := runID + "\x00" + name + "\x00" + mediaType + "\x00" + contentSHA256
	return prefix + sha256Hex([]byte(material))
}

// uploadArtifact sends the content of an artifact to the server.
func (c *client) uploadArtifact(ctx context.Context, runID, name, mediaType string,
	content []byte, fencingToken int64) (artifactResult, error) {

	// The checksum is part of the form and of the request key: it is
	// computed once, so a large archive is read once and not twice.
	contentSHA256 := sha256Hex(content)

	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)

	part, err := writer.CreateFormFile("file", name)
	if err != nil {
		return artifactResult{}, fmt.Errorf("runner: create the form file: %w", err)
	}
	if _, err := part.Write(content); err != nil {
		return artifactResult{}, fmt.Errorf("runner: write the content: %w", err)
	}
	for field, value := range map[string]string{
		"name":          name,
		"media_type":    mediaType,
		"sha256":        contentSHA256,
		"fencing_token": fmt.Sprintf("%d", fencingToken),
	} {
		if err := writer.WriteField(field, value); err != nil {
			return artifactResult{}, fmt.Errorf("runner: write the field %s: %w", field, err)
		}
	}
	if err := writer.Close(); err != nil {
		return artifactResult{}, fmt.Errorf("runner: close the writer: %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v1/runs/"+runID+"/artifacts", &buffer)
	if err != nil {
		return artifactResult{}, fmt.Errorf("runner: build the request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	// The request key is mandatory for a REST artifact upload: an upload
	// without it is rejected, and a retry is recognized by it instead of
	// creating a second artifact.
	request.Header.Set("X-Request-Key", artifactRequestKey(runID, name, mediaType, contentSHA256))

	response, err := c.http.Do(request)
	if err != nil {
		return artifactResult{}, fmt.Errorf("runner: send the request: %w", err)
	}
	defer func() { _ = response.Body.Close() }()

	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return artifactResult{}, fmt.Errorf("runner: read the answer: %w", err)
	}
	if response.StatusCode != http.StatusCreated {
		return artifactResult{}, fmt.Errorf("runner: the upload was rejected with the status %d: %s",
			response.StatusCode, strings.TrimSpace(string(raw)))
	}

	parsed := artifactResult{}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return artifactResult{}, fmt.Errorf("runner: decode the answer: %w", err)
	}
	return parsed, nil
}

// workspaceArchive packs the workspace of a run into a gzip compressed tar
// archive. The archive holds the files of the task, so the result of the work
// stays available after the workspace is removed.
func workspaceArchive(workspace string) ([]byte, error) {
	var buffer bytes.Buffer
	compressor := gzip.NewWriter(&buffer)
	archive := tar.NewWriter(compressor)

	root := filepath.Clean(workspace)
	entries, err := collectEntries(root)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		header, err := tar.FileInfoHeader(entry.info, "")
		if err != nil {
			return nil, fmt.Errorf("runner: build the header: %w", err)
		}
		header.Name = entry.name
		if entry.info.IsDir() {
			header.Name += "/"
		}
		if err := archive.WriteHeader(header); err != nil {
			return nil, fmt.Errorf("runner: write the header: %w", err)
		}
		if entry.info.IsDir() {
			continue
		}
		file, err := os.Open(entry.path)
		if err != nil {
			return nil, fmt.Errorf("runner: open the file: %w", err)
		}
		if _, err := io.CopyN(archive, file, entry.info.Size()); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("runner: copy the file: %w", err)
		}
		_ = file.Close()
	}
	if err := archive.Close(); err != nil {
		return nil, fmt.Errorf("runner: close the archive: %w", err)
	}
	if err := compressor.Close(); err != nil {
		return nil, fmt.Errorf("runner: close the compressor: %w", err)
	}
	return buffer.Bytes(), nil
}

// entry is a file of the workspace.
type entry struct {
	path string
	name string
	info fs.FileInfo
}

// collectEntries lists the files of the workspace in a stable order.
// collectEntries reads the files of the workspace.
//
// The dependencies of the project are not a part of the result: they are
// restored by the install of the project, and the archive of the workspace
// stays small enough to be uploaded.
func collectEntries(root string) ([]entry, error) {
	var entries []entry
	err := filepath.WalkDir(root, func(path string, item fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if relative != "." && isSkippedPath(relative) {
			if item.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		info, err := item.Info()
		if err != nil {
			return err
		}
		entries = append(entries, entry{path: path, name: filepath.ToSlash(relative), info: info})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("runner: read the workspace: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
	return entries, nil
}

// isSkippedPath reports whether a path of the workspace is not a part of
// the result. A directory of the dependencies is skipped at any depth: a
// workspace of a monorepo has them in every package.
func isSkippedPath(relative string) bool {
	for _, part := range strings.Split(relative, "/") {
		switch part {
		case "node_modules", ".git", "dist", "coverage", ".turbo":
			return true
		}
	}
	return false
}

// sha256Hex returns the checksum of the content.
func sha256Hex(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}
