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
//
// Every request of the harness is served in its own goroutine: the loop of
// the input keeps reading while a request is in flight, so the harness can
// cancel a request it does not wait for any more. A cancelled request is
// answered with an error, so the harness never waits for an answer that will
// not come.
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

	// The answers of the requests leave the client in the order of the
	// requests, even though the requests are served in parallel.
	answers := newOrderedWriter(write)

	// The requests and the streams are waited for before the proxy
	// returns. The deferred calls run in the reverse order of their
	// declaration: the context is cancelled first, so the requests that are
	// still running stop instead of blocking the exit.
	var readers sync.WaitGroup
	var requests sync.WaitGroup

	// The writer of the answers stops with the client. It writes the answers
	// that are already in the queue before it stops.
	var writerDone sync.WaitGroup
	closing := make(chan struct{})
	var closingOnce sync.Once

	// The context of the streams is cancelled when the harness closes the
	// input, so the background readers finish before the proxy returns.
	runCtx, cancel := context.WithCancel(ctx)

	writerDone.Add(1)
	go func() {
		defer writerDone.Done()
		answers.run(runCtx, closing)
	}()

	// The client stops in an order: the requests of the harness are
	// finished, the writer writes the answers that are ready, and only then
	// the streams are closed.
	shutdown := func() {
		// The requests that are in flight are finished first: their answers
		// are still expected by the harness.
		finished := make(chan struct{})
		go func() {
			requests.Wait()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
		}
		// The writer writes the answers that are ready and stops.
		closingOnce.Do(func() { close(closing) })
		writerDone.Wait()
		// The streams of the server are closed last.
		cancel()
		readers.Wait()
	}
	defer shutdown()

	// The session of the server is shared by the requests, and the requests
	// run in parallel, so the session is guarded.
	var sessionMutex sync.Mutex
	session := ""
	readSession := func() string {
		sessionMutex.Lock()
		defer sessionMutex.Unlock()
		return session
	}
	writeSession := func(value string) {
		if value == "" {
			return
		}
		sessionMutex.Lock()
		session = value
		sessionMutex.Unlock()
	}

	// The running requests can be cancelled by the harness.
	var activeMutex sync.Mutex
	active := map[string]context.CancelFunc{}

	// The order of the requests: the answers keep it.
	var sequenceMutex sync.Mutex
	sequence := 0

	for {
		line, err := reader.ReadString('\n')
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			debugf("client -> %s", trimmed)
			handleMessage(runCtx, client, opts, trimmed, readSession, writeSession,
				write, answers, &readers, &requests, &activeMutex, active,
				&sequenceMutex, &sequence)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				cancel()
				return nil
			}
			return fmt.Errorf("taskmesh-mcp: read message: %w", err)
		}
		if runCtx.Err() != nil {
			cancel()
			return nil
		}
	}
}

// orderedWriter writes the answers of the requests in the order of the
// requests.
//
// The requests are served in parallel, so a fast answer could overtake the
// answer of an earlier request. The harness reads the answers in the order
// it sent the requests, so the answers wait for their turn.
type orderedWriter struct {
	mu      sync.Mutex
	cond    *sync.Cond
	next    int
	pending map[int][]byte
	write   func([]byte) error
}

// newOrderedWriter builds a writer that keeps the order of the answers.
func newOrderedWriter(write func([]byte) error) *orderedWriter {
	writer := &orderedWriter{
		pending: map[int][]byte{},
		write:   write,
	}
	writer.cond = sync.NewCond(&writer.mu)
	return writer
}

// put hands an answer to the writer.
func (w *orderedWriter) put(seq int, message []byte) {
	w.mu.Lock()
	w.pending[seq] = message
	w.mu.Unlock()
	w.cond.Broadcast()
}

// run writes the answers in the order of the requests.
//
// The writer stops when the client closes and the queue is empty: the
// answers that are ready are written before the client exits.
func (w *orderedWriter) run(ctx context.Context, closing <-chan struct{}) {
	// The writer waits for the turn of the next answer, so it has to be
	// woken up when the client stops.
	go func() {
		select {
		case <-ctx.Done():
			w.cond.Broadcast()
		case <-closing:
			w.cond.Broadcast()
		}
	}()
	for {
		w.mu.Lock()
		var message []byte
		for {
			value, ok := w.pending[w.next]
			if ok {
				delete(w.pending, w.next)
				w.next++
				message = value
				break
			}
			select {
			case <-ctx.Done():
				w.mu.Unlock()
				return
			case <-closing:
				if len(w.pending) == 0 {
					w.mu.Unlock()
					return
				}
			default:
			}
			w.cond.Wait()
		}
		w.mu.Unlock()
		if err := w.write(message); err != nil {
			return
		}
	}
}

// handleMessage serves one message of the harness.
//
// A notification of the harness is answered right away, a request is served
// in the background, so a slow answer of the server does not block the input
// of the harness.
func handleMessage(ctx context.Context, client *http.Client, opts proxyOptions,
	message string, readSession func() string, writeSession func(string),
	write func([]byte) error, answers *orderedWriter, readers *sync.WaitGroup,
	requests *sync.WaitGroup, activeMutex *sync.Mutex,
	active map[string]context.CancelFunc, sequenceMutex *sync.Mutex,
	sequence *int) {

	var envelope struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			RequestID json.RawMessage `json:"requestId"`
		} `json:"params"`
	}
	if err := json.Unmarshal([]byte(message), &envelope); err != nil {
		// A message that is not JSON is not a message of the protocol: the
		// client stays alive, the harness sees the diagnostic.
		fmt.Fprintf(os.Stderr, "taskmesh-mcp: the message is not JSON: %v\n", err)
		return
	}

	if envelope.Method == "notifications/cancelled" {
		id := messageID(envelope.Params.RequestID)
		activeMutex.Lock()
		cancel, ok := active[id]
		debugf("cancel request %q, known: %t, active: %d", id, ok, len(active))
		activeMutex.Unlock()
		if !ok {
			return
		}
		// The request of the harness is cancelled: the answer of the server
		// is not needed, and the harness is told that the request is over.
		cancel()
		return
	}

	if len(envelope.ID) == 0 {
		// A notification without an answer: the server decides what to do
		// with it.
		requests.Add(1)
		go func() {
			defer requests.Done()
			if _, _, err := forward(ctx, client, opts, readSession(),
				[]byte(message), write, readers); err != nil {
				fmt.Fprintf(os.Stderr, "taskmesh-mcp: %v\n", err)
			}
		}()
		return
	}

	id := messageID(envelope.ID)
	rawID := envelope.ID
	sequenceMutex.Lock()
	seq := *sequence
	*sequence++
	sequenceMutex.Unlock()
	requestCtx, cancelRequest := context.WithCancel(ctx)
	activeMutex.Lock()
	active[id] = cancelRequest
	debugf("request %q started, active: %d", id, len(active))
	activeMutex.Unlock()

	requests.Add(1)
	go func() {
		defer requests.Done()
		defer cancelRequest()
		defer func() {
			activeMutex.Lock()
			delete(active, id)
			activeMutex.Unlock()
		}()

		sessionID, answer, err := forward(requestCtx, client, opts, readSession(),
			[]byte(message), write, readers)
		if err != nil {
			// The harness waits for an answer of every request. A request
			// that failed or was cancelled is answered with an error, so
			// the harness does not wait for an answer that will not come.
			code := -32000
			text := err.Error()
			if errors.Is(err, context.Canceled) {
				code = -32800
				text = "the request was cancelled"
			}
			answers.put(seq, errorMessage(rawID, code, text))
			return
		}
		if len(answer) > 0 {
			answers.put(seq, answer)
		}
		writeSession(sessionID)
	}()
}

// messageID returns the identifier of a message as a plain string.
//
// The identifier of a request and the identifier of the cancellation of that
// request have to be compared, so both are read the same way.
func messageID(raw json.RawMessage) string {
	value := strings.TrimSpace(string(raw))
	if value == "" || value == "null" {
		return ""
	}
	if strings.HasPrefix(value, `"`) {
		var text string
		if err := json.Unmarshal(raw, &text); err == nil {
			return text
		}
	}
	return value
}

// errorMessage builds the JSON-RPC error of a failed request.
//
// The identifier of the request is written as it came: a request with a
// string identifier is answered with the same string identifier.
func errorMessage(id json.RawMessage, code int, text string) []byte {
	if len(id) == 0 {
		id = json.RawMessage("null")
	}
	encoded, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   map[string]any{"code": code, "message": text},
	})
	if err != nil {
		return []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"the answer cannot be built"}}`)
	}
	return encoded
}

// forward sends a message to the server and returns the answer.
//
// The answer of a request is returned, not written: the answers leave the
// client in the order of the requests. The messages of an open event stream
// are written as they arrive: the server may answer with a stream, and
// waiting for its end would hang the client.
func forward(ctx context.Context, client *http.Client, opts proxyOptions,
	session string, message []byte, out func([]byte) error,
	readers *sync.WaitGroup) (string, []byte, error) {

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, opts.endpoint,
		bytes.NewReader(message))
	if err != nil {
		return session, nil, fmt.Errorf("taskmesh-mcp: build request: %w", err)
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
		return session, nil, fmt.Errorf("taskmesh-mcp: send message: %w", err)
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
		return sessionID, nil, nil
	}
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return sessionID, nil, fmt.Errorf("taskmesh-mcp: read answer: %w", err)
	}
	return sessionID, bytes.TrimSpace(body), nil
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
		return out(message)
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

// debugf writes a diagnostic message when the debug mode is on.
func debugf(format string, args ...any) {
	if os.Getenv("TASKMESH_MCP_DEBUG") == "" {
		return
	}
	fmt.Fprintf(os.Stderr, "taskmesh-mcp: "+format+"\n", args...)
}

// ensure the json import stays used by the message validation.
var _ = json.Valid
