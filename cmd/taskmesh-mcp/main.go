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

// outgoing is a message of the harness that waits for its turn on the wire.
type outgoing struct {
	// seq is the order of the answer of the request. A notification has no
	// answer, so it takes no number.
	seq int
	// id is the identifier of the request, empty for a notification.
	id string
	// rawID is the identifier of the request as it came.
	rawID json.RawMessage
	// body is the message of the harness.
	body []byte
	// cancelID is the identifier of the request that the harness cancels.
	cancelID string
}

// proxy forwards the messages of the harness to the server.
//
// The messages of the harness keep their order on the wire: the session of
// the server is built by them, so a notification that opens the session has
// to be sent before the request that uses it. The answers are read in the
// background, so the loop of the input stays free: the harness can cancel a
// request it does not wait for any more, and the cancelled request is
// answered with an error, so the harness never waits for an answer that will
// not come.
func proxy(ctx context.Context, opts proxyOptions) error {
	client := &http.Client{Timeout: opts.timeout}
	reader := bufio.NewReader(opts.in)
	writer := bufio.NewWriter(opts.out)

	// The output is written by the writer of the answers and by the readers
	// of the open event streams, so the writes are serialized.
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
	// requests, even though they are read in parallel.
	answers := newOrderedWriter(write)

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

	// The running requests can be cancelled by the harness. A request that
	// is cancelled before it is sent is never sent.
	var activeMutex sync.Mutex
	active := map[string]context.CancelFunc{}
	cancelled := map[string]bool{}

	var readers sync.WaitGroup
	var requests sync.WaitGroup

	// The context of the streams is cancelled when the harness closes the
	// input, so the background readers finish before the proxy returns.
	runCtx, cancel := context.WithCancel(ctx)

	// The writer of the answers stops with the client. It writes the answers
	// that are already in the queue before it stops.
	var writerDone sync.WaitGroup
	closing := make(chan struct{})
	var closingOnce sync.Once
	writerDone.Add(1)
	go func() {
		defer writerDone.Done()
		answers.run(runCtx, closing)
	}()

	// The client stops in an order: the requests of the harness are
	// finished, the writer writes the answers that are ready, and only then
	// the streams are closed.
	shutdown := func() {
		finished := make(chan struct{})
		go func() {
			requests.Wait()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
		}
		closingOnce.Do(func() { close(closing) })
		writerDone.Wait()
		cancel()
		readers.Wait()
	}
	defer shutdown()

	// The messages wait for their turn on the wire.
	messages := make(chan *outgoing, 64)
	senderDone := make(chan struct{})
	go func() {
		defer close(senderDone)
		for message := range messages {
			sendMessage(runCtx, client, opts, message, readSession, writeSession,
				write, answers, &readers, &requests, &activeMutex, active, cancelled)
		}
	}()

	sequence := 0
	for {
		line, err := reader.ReadString('\n')
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			debugf("client -> %s", trimmed)
			message, ok := parseOutgoing(trimmed)
			if !ok {
				// A message that is not JSON is not a message of the
				// protocol: the client stays alive, the harness sees the
				// diagnostic.
				fmt.Fprintf(os.Stderr, "taskmesh-mcp: the message is not JSON\n")
			} else if message.cancelID != "" {
				// The harness does not wait for the answer of the request
				// any more: the request is cancelled and answered with an
				// error.
				cancelRequest(active, &activeMutex, message.cancelID)
				activeMutex.Lock()
				cancelled[message.cancelID] = true
				activeMutex.Unlock()
			} else {
				if message.id != "" {
					sequence++
					message.seq = sequence
				}
				messages <- message
			}
		}
		if err != nil {
			close(messages)
			<-senderDone
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("taskmesh-mcp: read message: %w", err)
		}
		if runCtx.Err() != nil {
			close(messages)
			<-senderDone
			return nil
		}
	}
}

// cancelRequest cancels the request of the harness that it does not wait for
// any more.
func cancelRequest(active map[string]context.CancelFunc, mutex *sync.Mutex, id string) {
	mutex.Lock()
	cancel, ok := active[id]
	mutex.Unlock()
	if !ok {
		return
	}
	cancel()
}

// parseOutgoing reads the envelope of a message of the harness.
func parseOutgoing(text string) (*outgoing, bool) {
	var envelope struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			RequestID json.RawMessage `json:"requestId"`
		} `json:"params"`
	}
	if err := json.Unmarshal([]byte(text), &envelope); err != nil {
		return nil, false
	}
	message := &outgoing{
		id:    messageID(envelope.ID),
		rawID: envelope.ID,
		body:  []byte(text),
	}
	if envelope.Method == "notifications/cancelled" {
		message.cancelID = messageID(envelope.Params.RequestID)
	}
	return message, true
}

// sendMessage sends one message of the harness to the server.
//
// The message is sent in the order of the harness. The answer of a request is
// read in the background, so the next message goes on the wire while the
// answer is on its way.
func sendMessage(ctx context.Context, client *http.Client, opts proxyOptions,
	message *outgoing, readSession func() string, writeSession func(string),
	write func([]byte) error, answers *orderedWriter, readers *sync.WaitGroup,
	requests *sync.WaitGroup, activeMutex *sync.Mutex,
	active map[string]context.CancelFunc, cancelled map[string]bool) {

	if message.id != "" {
		activeMutex.Lock()
		already := cancelled[message.id]
		delete(cancelled, message.id)
		activeMutex.Unlock()
		if already {
			// The harness cancelled the request before it was sent.
			answers.put(message.seq, errorMessage(message.rawID, -32800,
				"the request was cancelled"))
			return
		}
	}

	requestCtx, cancelRequest := context.WithCancel(ctx)
	if message.id != "" {
		activeMutex.Lock()
		active[message.id] = cancelRequest
		activeMutex.Unlock()
	}

	// The message goes on the wire in the order of the harness: the sender
	// waits for the answer of the server, so the next message is sent after
	// this one. The answer itself is read in the background.
	requests.Add(1)
	answer, first, err := sendRequest(requestCtx, client, opts, message,
		readSession, writeSession, write, readers)
	requests.Done()
	if message.id != "" {
		activeMutex.Lock()
		delete(active, message.id)
		activeMutex.Unlock()
	}

	if err != nil {
		cancelRequest()
		if message.id == "" {
			fmt.Fprintf(os.Stderr, "taskmesh-mcp: %v\n", err)
			return
		}
		code := -32000
		text := err.Error()
		if errors.Is(err, context.Canceled) {
			code = -32800
			text = "the request was cancelled"
		}
		answers.put(message.seq, errorMessage(message.rawID, code, text))
		return
	}
	if first == nil {
		// The answer is in the hands of the client: the request is over.
		cancelRequest()
		if len(answer) > 0 {
			answers.put(message.seq, answer)
		}
		return
	}
	// The answer of the request is the first message of the stream: it
	// waits for its turn in the queue of the answers.
	requests.Add(1)
	go func() {
		defer requests.Done()
		select {
		case value := <-first:
			// The answer is in the hands of the client: the stream of the
			// server is not needed any more.
			cancelRequest()
			answers.put(message.seq, value)
		case <-ctx.Done():
			cancelRequest()
			answers.put(message.seq, errorMessage(message.rawID, -32800,
				"the request was cancelled"))
		}
	}()
}

// sendRequest sends a message to the server and returns the answer of the
// request.
//
// The answer of a request that the server answers with a stream is the first
// message of the stream: it comes in the channel. The rest of the stream is
// copied in the background.
func sendRequest(ctx context.Context, client *http.Client, opts proxyOptions,
	message *outgoing, readSession func() string, writeSession func(string),
	write func([]byte) error, readers *sync.WaitGroup) ([]byte, chan []byte,
	error) {

	session := readSession()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, opts.endpoint,
		bytes.NewReader(message.body))
	if err != nil {
		return nil, nil, fmt.Errorf("taskmesh-mcp: build request: %w", err)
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
		return nil, nil, fmt.Errorf("taskmesh-mcp: send message: %w", err)
	}

	// The session of the server is known as soon as the answer starts: the
	// next message of the harness has to carry it, or the server does not
	// recognize the message.
	if value := response.Header.Get("Mcp-Session-Id"); value != "" {
		writeSession(value)
	}

	contentType := response.Header.Get("Content-Type")
	if strings.Contains(contentType, "text/event-stream") {
		// The server answers with an open event stream. The first message
		// of the stream is the answer of the request: it is handed to the
		// caller. The rest of the stream is copied in the background, so
		// the request loop stays free for the next message of the harness.
		first := make(chan []byte, 1)
		readers.Add(1)
		go func(body io.ReadCloser) {
			defer readers.Done()
			defer func() { _ = body.Close() }()
			if err := forwardEventStream(body, write, first); err != nil {
				fmt.Fprintf(os.Stderr, "taskmesh-mcp: %v\n", err)
			}
		}(response.Body)
		return nil, first, nil
	}
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, nil, fmt.Errorf("taskmesh-mcp: read answer: %w", err)
	}
	return bytes.TrimSpace(body), nil, nil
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
		// The answers are numbered from one: a notification has no answer,
		// so it takes no number.
		next:    1,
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

// forwardEventStream copies the JSON-RPC messages of a server sent event
// stream to the output.
//
// The messages are written as soon as they arrive and the stream is closed
// with a cancel, so an open stream never blocks the harness.
func forwardEventStream(body io.Reader, out func([]byte) error, first chan<- []byte) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	var data []string
	// The first message of the stream is the answer of the request: it is
	// handed to the caller, the rest of the stream is written to the output.
	answered := false
	write := func() error {
		if len(data) == 0 {
			return nil
		}
		message := []byte(strings.Join(data, "\n"))
		data = nil
		if !answered {
			answered = true
			select {
			case first <- message:
			case <-time.After(10 * time.Second):
			}
			return nil
		}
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
