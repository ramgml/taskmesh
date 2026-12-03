// Command taskmesh-mcp is the universal stdio MCP client of TaskMesh.
//
// The client is a pure transport adapter: it forwards the JSON-RPC messages
// of the harness to a Remote MCP server and returns the answers. It never
// starts a harness, never contains harness-specific logic and never changes
// the meaning of a message (SPEC §21, §22).
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/taskmesh/taskmesh/internal/buildinfo"
)

func main() {
	var (
		endpoint = flag.String("url", os.Getenv("TASKMESH_MCP_URL"), "URL of the Remote MCP server")
		token    = flag.String("token", os.Getenv("TASKMESH_MCP_TOKEN"), "bearer token")
		timeout  = flag.Duration("timeout", 60*time.Second, "timeout of a single request")
		showVer  = flag.Bool("version", false, "print build information and exit")
	)
	flag.Parse()

	if *showVer {
		fmt.Println(buildinfo.Current())
		return
	}
	if strings.TrimSpace(*endpoint) == "" {
		fmt.Fprintln(os.Stderr, "taskmesh-mcp: --url or TASKMESH_MCP_URL is required")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := proxy(ctx, proxyOptions{
		endpoint: *endpoint,
		token:    *token,
		timeout:  *timeout,
		in:       os.Stdin,
		out:      os.Stdout,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "taskmesh-mcp: %v\n", err)
		os.Exit(1)
	}
}

// proxyOptions are the options of the proxy.
type proxyOptions struct {
	// endpoint is the URL of the Remote MCP server.
	endpoint string
	// token is the bearer token of the identity.
	token string
	// timeout bounds a single request.
	timeout time.Duration
	// in is the input of the harness.
	in io.Reader
	// out is the output to the harness.
	out io.Writer
}

// proxy forwards the messages of the harness to the server.
func proxy(ctx context.Context, opts proxyOptions) error {
	client := &http.Client{Timeout: opts.timeout}
	reader := bufio.NewReader(opts.in)
	writer := bufio.NewWriter(opts.out)

	// The output is written by the request loop and by the readers of the
	// open event streams, so the writes are serialized.
	var writeMutex sync.Mutex
	write := func(message []byte) error {
		writeMutex.Lock()
		defer writeMutex.Unlock()
		if _, err := writer.Write(append(message, '\n')); err != nil {
			return fmt.Errorf("taskmesh-mcp: write answer: %w", err)
		}
		return writer.Flush()
	}

	// The context of the streams is cancelled when the harness closes the
	// input, so the background readers finish before the proxy returns.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var readers sync.WaitGroup
	defer readers.Wait()

	session := ""
	for {
		line, err := reader.ReadString('\n')
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			debugf("client -> %s", trimmed)
			if !json.Valid([]byte(trimmed)) {
				// A message that is not JSON is not a message of the
				// protocol: the client stays alive, the harness sees the
				// diagnostic.
				fmt.Fprintf(os.Stderr, "taskmesh-mcp: the message is not JSON\n")
				continue
			}
			sessionID, err := forward(ctx, client, opts, session, []byte(trimmed), write, &readers)
			if err != nil {
				return err
			}
			if sessionID != "" {
				session = sessionID
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				cancel()
				return nil
			}
			return fmt.Errorf("taskmesh-mcp: read message: %w", err)
		}
		if ctx.Err() != nil {
			cancel()
			return nil
		}
	}
}

// forward sends a message to the server and writes the answers.
//
// The answers are written as soon as they arrive: the server may answer with
// an open event stream, and waiting for its end would hang the client.
func forward(ctx context.Context, client *http.Client, opts proxyOptions,
	session string, message []byte, out func([]byte) error,
	readers *sync.WaitGroup) (string, error) {

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, opts.endpoint,
		bytes.NewReader(message))
	if err != nil {
		return session, fmt.Errorf("taskmesh-mcp: build request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	if opts.token != "" {
		request.Header.Set("Authorization", "Bearer "+opts.token)
	}
	if session != "" {
		request.Header.Set("Mcp-Session-Id", session)
	}

	response, err := client.Do(request)
	if err != nil {
		return session, fmt.Errorf("taskmesh-mcp: send message: %w", err)
	}

	sessionID := response.Header.Get("Mcp-Session-Id")
	if sessionID == "" {
		sessionID = session
	}

	contentType := response.Header.Get("Content-Type")
	if strings.Contains(contentType, "text/event-stream") {
		// The server answers with an open event stream. The messages are
		// copied in the background, so the request loop stays free for the
		// next message of the harness. The body belongs to the reader now:
		// closing it here would cut the stream off.
		readers.Add(1)
		go func(body io.ReadCloser) {
			defer readers.Done()
			defer func() { _ = body.Close() }()
			if err := forwardEventStream(body, out); err != nil {
				fmt.Fprintf(os.Stderr, "taskmesh-mcp: %v\n", err)
			}
		}(response.Body)
		return sessionID, nil
	}
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return sessionID, fmt.Errorf("taskmesh-mcp: read answer: %w", err)
	}
	if err := writeMessage(out, body); err != nil {
		return sessionID, err
	}
	return sessionID, nil
}

// forwardEventStream copies the JSON-RPC messages of a server sent event
// stream to the output.
//
// The messages are written as soon as they arrive and the stream is closed
// with a cancel, so an open stream never blocks the harness.
func forwardEventStream(body io.Reader, out func([]byte) error) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	var data []string
	write := func() error {
		if len(data) == 0 {
			return nil
		}
		message := []byte(strings.Join(data, "\n"))
		data = nil
		return writeMessage(out, message)
	}

	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		case line == "":
			if err := write(); err != nil {
				return err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("taskmesh-mcp: read event stream: %w", err)
	}
	return write()
}

// writeMessage writes a message of the server to the harness.
//
// Only a valid JSON document goes to the output: the harness parses every
// line of the output, and a fragment of a message breaks the parser of the
// harness.
func writeMessage(out func([]byte) error, message []byte) error {
	trimmed := bytes.TrimSpace(message)
	if len(trimmed) == 0 {
		return nil
	}
	if !json.Valid(trimmed) {
		fmt.Fprintf(os.Stderr, "taskmesh-mcp: the answer of the server is not JSON\n")
		return nil
	}
	return out(trimmed)
}

// debugf writes a diagnostic message when the debug mode is on.
func debugf(format string, args ...any) {
	if os.Getenv("TASKMESH_MCP_DEBUG") == "" {
		return
	}
	fmt.Fprintf(os.Stderr, "taskmesh-mcp: "+format+"\n", args...)
}

// ensure the json import stays used by the message validation.
var _ = json.Valid
