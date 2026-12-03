package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestProxyAnswersACancelledRequest checks that a request the harness cancels
// is answered with an error.
//
// The harness waits for the answer of every request. If a cancelled request
// stays unanswered, the dialogue of the harness is blocked: the agent waits
// for an answer that will never come.
func TestProxyAnswersACancelledRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The answer of the server comes late: the request has to be
		// cancelled before it.
		select {
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":"2","result":{"ok":true}}`))
	}))
	defer server.Close()

	inReader, inWriter := io.Pipe()
	outReader, outWriter := io.Pipe()
	defer inReader.Close()
	defer outReader.Close()

	done := make(chan error, 1)
	go func() {
		done <- proxy(context.Background(), proxyOptions{
			endpoint: server.URL,
			timeout:  30 * time.Second,
			in:       inReader,
			out:      outWriter,
		})
	}()

	write := func(line string) {
		if _, err := inWriter.Write([]byte(line + "\n")); err != nil {
			t.Fatalf("write the message: %v", err)
		}
	}
	write(`{"jsonrpc":"2.0","id":"2","method":"tools/call","params":{"name":"task_get"}}`)

	// The harness cancels the request and waits for the answer.
	time.Sleep(200 * time.Millisecond)
	write(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"2"}}`)

	answer := make(chan map[string]any, 1)
	go func() {
		decoder := json.NewDecoder(outReader)
		for {
			var message map[string]any
			if err := decoder.Decode(&message); err != nil {
				return
			}
			if id, ok := message["id"].(string); ok && id == "2" {
				answer <- message
				return
			}
		}
	}()

	select {
	case message := <-answer:
		failure, ok := message["error"].(map[string]any)
		if !ok {
			t.Fatalf("the cancelled request must be answered with an error: %v", message)
		}
		if !strings.Contains(strings.ToLower(failure["message"].(string)), "cancel") {
			t.Fatalf("the error must name the cancellation: %v", failure)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the cancelled request was not answered")
	}

	inWriter.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the proxy did not stop")
	}
}

// TestProxySurvivesAMessageThatIsNotJSON checks that a message that is not a
// message of the protocol does not kill the client: the harness keeps its
// tools.
func TestProxySurvivesAMessageThatIsNotJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":"1","result":{"ok":true}}`))
	}))
	defer server.Close()

	inReader, inWriter := io.Pipe()
	outReader, outWriter := io.Pipe()
	defer inReader.Close()
	defer outReader.Close()

	done := make(chan error, 1)
	go func() {
		done <- proxy(context.Background(), proxyOptions{
			endpoint: server.URL,
			timeout:  5 * time.Second,
			in:       inReader,
			out:      outWriter,
		})
	}()

	if _, err := inWriter.Write([]byte("this is not JSON\n")); err != nil {
		t.Fatalf("write the message: %v", err)
	}
	if _, err := inWriter.Write([]byte(
		`{"jsonrpc":"2.0","id":"1","method":"initialize","params":{}}` + "\n")); err != nil {
		t.Fatalf("write the message: %v", err)
	}

	decoder := json.NewDecoder(outReader)
	var message map[string]any
	if err := decoder.Decode(&message); err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	if id, ok := message["id"].(string); !ok || id != "1" {
		t.Fatalf("the client must answer the request after a broken message: %v", message)
	}

	inWriter.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the proxy did not stop")
	}
}
