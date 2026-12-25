// artifacts.go implements the artifacts namespace (proposal §2, coordinator
// decision 4): multipart put with a mandatory X-Request-Key and a sha256
// computed by default, metadata get, and a checksum-verifying download that
// writes through a temp file with an atomic rename.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
)

// runArtifacts dispatches the artifacts namespace.
func (a *app) runArtifacts(ctx context.Context, opts globalOpts, args []string) *cliError {
	if len(args) == 0 {
		return usageError("invalid_flag", "an artifacts command is required: put, get, download")
	}
	if args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		printUsage(a.stdout)
		return nil
	}
	switch args[0] {
	case "put":
		return a.cmdArtifactPut(ctx, opts, args[1:])
	case "get":
		return a.cmdArtifactGet(ctx, opts, args[1:])
	case "download":
		return a.cmdArtifactDownload(ctx, opts, args[1:])
	default:
		return usageError("invalid_flag", "unknown artifacts command %q", args[0])
	}
}

// hashFile streams a regular file through sha256.
func hashFile(path string) (string, *cliError) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return "", fileIOError("file_read_error", "cannot read artifact file %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fileIOError("file_read_error", "cannot read artifact file %s: %v", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (a *app) cmdArtifactPut(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"file": kindString, "name": kindString, "media-type": kindString,
		"sha256": kindString, "fencing-token": kindInt64,
	}))
	if cerr != nil {
		return cerr
	}
	runID, cerr := fv.onePositional("RUN_ID")
	if cerr != nil {
		return cerr
	}
	filePath, cerr := fv.requiredString("file")
	if cerr != nil {
		return cerr
	}
	if filePath == "-" {
		return usageError("invalid_flag",
			"--file: stdin (\"-\") is not supported in the MVP; use a regular file")
	}
	info, err := os.Stat(filepath.Clean(filePath))
	if err != nil {
		return fileIOError("file_read_error", "--file: cannot read %s: %v", filePath, err)
	}
	if !info.Mode().IsRegular() {
		return fileIOError("file_read_error", "--file: %s is not a regular file", filePath)
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	sha := fv.str("sha256")
	if !fv.has("sha256") {
		sum, cerr := hashFile(filePath)
		if cerr != nil {
			return cerr
		}
		sha = sum
	}
	name := fv.str("name")
	if !fv.has("name") {
		name = filepath.Base(filePath)
	}
	mediaType := fv.str("media-type")
	if !fv.has("media-type") {
		mediaType = mime.TypeByExtension(filepath.Ext(filePath))
		if mediaType == "" {
			mediaType = "application/octet-stream"
		}
	}
	fencing, fencingSet, cerr := fv.int64Value("fencing-token")
	if cerr != nil {
		return cerr
	}

	client, cerr := a.restClientFor(opts)
	if cerr != nil {
		return cerr
	}

	// The multipart body is streamed through a pipe so a large artifact is
	// never held in memory. Part order matters: the server lets a later
	// "name"/"media_type" field override the file part's own filename and
	// content type, so the file part goes first (see uploadArtifact).
	pr, pw := io.Pipe()
	writer := multipart.NewWriter(pw)
	go func() {
		writeErr := func(err error) {
			_ = pw.CloseWithError(err)
		}
		part, err := writer.CreateFormFile("file", filepath.Base(filePath))
		if err != nil {
			writeErr(err)
			return
		}
		f, err := os.Open(filepath.Clean(filePath))
		if err != nil {
			writeErr(err)
			return
		}
		_, copyErr := io.Copy(part, f)
		_ = f.Close()
		if copyErr != nil {
			writeErr(copyErr)
			return
		}
		for _, fieldPair := range [][2]string{
			{"name", name},
			{"media_type", mediaType},
			{"sha256", sha},
		} {
			if err := writer.WriteField(fieldPair[0], fieldPair[1]); err != nil {
				writeErr(err)
				return
			}
		}
		if fencingSet {
			if err := writer.WriteField("fencing_token", fmt.Sprint(fencing)); err != nil {
				writeErr(err)
				return
			}
		}
		if err := writer.Close(); err != nil {
			writeErr(err)
			return
		}
		_ = pw.Close()
	}()

	resp, cerr := client.doRaw(ctx, http.MethodPost, "/runs/"+url.PathEscape(runID)+"/artifacts",
		nil, writer.FormDataContentType(), pr, key)
	if cerr != nil {
		return cerr
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return client.parseErrorResponse(resp, key)
	}
	raw, cerr := client.readJSONResponse(resp)
	if cerr != nil {
		return cerr
	}
	a.renderSuccess(raw)
	return nil
}

func (a *app) cmdArtifactGet(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, map[string]flagKind{})
	if cerr != nil {
		return cerr
	}
	id, cerr := fv.onePositional("ARTIFACT_ID")
	if cerr != nil {
		return cerr
	}
	return a.callJSON(ctx, opts, http.MethodGet, "/artifacts/"+url.PathEscape(id), nil, nil, "")
}

func (a *app) cmdArtifactDownload(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, map[string]flagKind{"output": kindString})
	if cerr != nil {
		return cerr
	}
	id, cerr := fv.onePositional("ARTIFACT_ID")
	if cerr != nil {
		return cerr
	}
	output := fv.str("output")
	if fv.has("output") && output == "-" {
		return usageError("invalid_flag",
			"--output: stdin/stdout (\"-\") is not supported in the MVP; omit --output to stream to stdout")
	}
	if !fv.has("output") && a.stdoutIsTTY {
		return usageError("invalid_flag",
			"refusing to write binary artifact content to a terminal; pass --output FILE")
	}

	client, cerr := a.restClientFor(opts)
	if cerr != nil {
		return cerr
	}

	if fv.has("output") {
		return a.downloadToFile(ctx, client, id, output)
	}
	res, cerr := client.doDownload(ctx, "/artifacts/"+url.PathEscape(id)+"/content", a.stdout)
	if cerr != nil {
		return cerr
	}
	// Binary content owns stdout here; a human note goes to stderr and a
	// --json invocation prints nothing extra (the payload is the output).
	if !a.jsonMode {
		fmt.Fprintf(a.stderr, "downloaded artifact=%s size=%d sha256=%s\n", id, res.Size, res.SHA256)
	}
	return nil
}

// downloadToFile streams into a temp file beside the target and renames it
// atomically on success. Any failure removes the temp file and leaves a
// pre-existing target untouched.
func (a *app) downloadToFile(ctx context.Context, client *restClient, id, output string) *cliError {
	target := filepath.Clean(output)
	dir := filepath.Dir(target)
	tmp, err := os.CreateTemp(dir, ".agentctl-download-*")
	if err != nil {
		return fileIOError("file_write_error", "--output: cannot create temp file in %s: %v", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	res, cerr := client.doDownload(ctx, "/artifacts/"+url.PathEscape(id)+"/content", tmp)
	if cerr != nil {
		cleanup()
		return cerr
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fileIOError("file_write_error", "--output: cannot finish %s: %v", output, err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		_ = os.Remove(tmpPath)
		return fileIOError("file_write_error", "--output: cannot move download to %s: %v", output, err)
	}
	if a.jsonMode {
		summary, _ := json.Marshal(map[string]any{
			"artifact_id": id, "output": output, "sha256": res.SHA256, "size": res.Size,
		})
		_, _ = a.stdout.Write(summary)
		_, _ = io.WriteString(a.stdout, "\n")
	} else {
		fmt.Fprintf(a.stdout, "downloaded artifact=%s size=%d sha256=%s output=%s\n",
			id, res.Size, res.SHA256, output)
	}
	return nil
}
