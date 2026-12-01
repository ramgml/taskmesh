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
	defer func() { _ = writer.Flush() }()

	session := ""
	for {
		line, err := reader.ReadString('\n')
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			body, sessionID, err := forward(ctx, client, opts, session, []byte(trimmed))
			if err != nil {
				return err
			}
			if sessionID != "" {
				session = sessionID
			}
			for _, message := range body {
				if _, err := writer.Write(append(message, '\n')); err != nil {
					return fmt.Errorf("taskmesh-mcp: write answer: %w", err)
				}
			}
			if err := writer.Flush(); err != nil {
				return fmt.Errorf("taskmesh-mcp: flush answer: %w", err)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("taskmesh-mcp: read message: %w", err)
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// forward sends a message to the server and returns the answers.
func forward(ctx context.Context, client *http.Client, opts proxyOptions,
	session string, message []byte) ([][]byte, string, error) {

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, opts.endpoint,
		bytes.NewReader(message))
	if err != nil {
		return nil, session, fmt.Errorf("taskmesh-mcp: build request: %w", err)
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
		return nil, session, fmt.Errorf("taskmesh-mcp: send message: %w", err)
	}
	defer func() { _ = response.Body.Close() }()

	sessionID := response.Header.Get("Mcp-Session-Id")
	if sessionID == "" {
		sessionID = session
	}

	contentType := response.Header.Get("Content-Type")
	if strings.Contains(contentType, "text/event-stream") {
		messages, err := readEventStream(response.Body)
		return messages, sessionID, err
	}

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, sessionID, fmt.Errorf("taskmesh-mcp: read answer: %w", err)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, sessionID, nil
	}
	return [][]byte{bytes.TrimSpace(body)}, sessionID, nil
}

// readEventStream extracts the JSON-RPC messages of a server sent event
// stream.
func readEventStream(body io.Reader) ([][]byte, error) {
	messages := make([][]byte, 0)
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	var data []string
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		case line == "":
			if len(data) > 0 {
				messages = append(messages, []byte(strings.Join(data, "\n")))
				data = nil
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return messages, fmt.Errorf("taskmesh-mcp: read event stream: %w", err)
	}
	if len(data) > 0 {
		messages = append(messages, []byte(strings.Join(data, "\n")))
	}
	return messages, nil
}

// ensure the json import stays used by the message validation.
var _ = json.Valid
