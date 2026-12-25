// output.go renders results and errors. In --json mode stdout carries
// exactly one JSON value: either the server response passed through
// unchanged, or one error envelope. In human mode successes are short
// one-line summaries that keep ids and statuses; errors are one stderr line.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// errorEnvelopeBody is the --json error object of proposal §5.
type errorEnvelopeBody struct {
	Kind       string          `json:"kind"`
	Code       string          `json:"code"`
	Message    string          `json:"message"`
	Details    json.RawMessage `json:"details,omitempty"`
	HTTPStatus int             `json:"http_status,omitempty"`
	RequestKey string          `json:"request_key,omitempty"`
}

type errorEnvelope struct {
	Error errorEnvelopeBody `json:"error"`
}

// renderSuccess writes a successful server response.
func (a *app) renderSuccess(raw []byte) {
	if raw == nil {
		raw = []byte(`{"claimed":false}`)
	}
	if a.jsonMode {
		_, _ = a.stdout.Write(raw)
		_, _ = io.WriteString(a.stdout, "\n")
		return
	}
	_, _ = io.WriteString(a.stdout, humanSummary(raw)+"\n")
}

// renderError writes an error and returns its exit code. The bearer token
// never reaches this function through a rendered field (client errors are
// sanitized when created), but a defensive scrub keeps the invariant even
// for server-provided messages.
func (a *app) renderError(err *cliError) int {
	code := a.scrub(err.Code)
	message := a.scrub(err.Message)
	if a.jsonMode {
		env := errorEnvelope{Error: errorEnvelopeBody{
			Kind:       err.Kind,
			Code:       code,
			Message:    message,
			Details:    err.Details,
			HTTPStatus: err.HTTPStatus,
			RequestKey: err.RequestKey,
		}}
		data, mErr := json.Marshal(env)
		if mErr == nil {
			_, _ = a.stdout.Write(data)
			_, _ = io.WriteString(a.stdout, "\n")
			return err.Exit
		}
	}
	line := fmt.Sprintf("%s: %s", code, oneline(message))
	if len(err.Details) > 0 {
		line += " details=" + string(err.Details)
	}
	if err.RequestKey != "" {
		line += " request_key=" + err.RequestKey
	}
	_, _ = io.WriteString(a.stderr, line+"\n")
	return err.Exit
}

// scrub removes the bearer token from a rendered string. It is a no-op in
// normal operation because no error path includes the token; it guards
// against a hostile or confused server echoing request data back.
func (a *app) scrub(s string) string {
	if a.token == "" {
		return s
	}
	return strings.ReplaceAll(s, a.token, "***")
}

func oneline(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	return strings.ReplaceAll(s, "\n", " ")
}

// humanSummary renders a recognized server object as a short line. Unknown
// shapes fall back to the compact JSON so no identifier or status is lost.
func humanSummary(raw []byte) string {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return oneline(string(raw))
	}
	text := func(m map[string]any, key string) string {
		if s, ok := m[key].(string); ok {
			return oneline(s)
		}
		return ""
	}
	numText := func(m map[string]any, key string) string {
		if f, ok := m[key].(float64); ok {
			return fmt.Sprintf("%v", f)
		}
		return ""
	}
	sub := func(key string) map[string]any {
		if m, ok := obj[key].(map[string]any); ok {
			return m
		}
		return nil
	}

	// Task list.
	if tasksRaw, ok := obj["tasks"].([]any); ok {
		var lines []string
		for _, item := range tasksRaw {
			t, _ := item.(map[string]any)
			if t == nil {
				continue
			}
			line := fmt.Sprintf("task %s status=%s", text(t, "id"), text(t, "status"))
			if title := text(t, "title"); title != "" {
				line += " title=" + title
			}
			lines = append(lines, line)
		}
		if cursor := text(obj, "next_cursor"); cursor != "" {
			lines = append(lines, "next_cursor="+cursor)
		}
		if len(lines) == 0 {
			return "tasks=[]"
		}
		return strings.Join(lines, "\n")
	}
	// Event page.
	if eventsRaw, ok := obj["events"].([]any); ok {
		var lines []string
		for _, item := range eventsRaw {
			ev, _ := item.(map[string]any)
			if ev == nil {
				continue
			}
			lines = append(lines, fmt.Sprintf("event cursor=%s type=%s task=%s run=%s",
				numText(ev, "cursor"), text(ev, "type"), text(ev, "task_id"), text(ev, "run_id")))
		}
		if cursor := numText(obj, "next_cursor"); cursor != "" {
			lines = append(lines, "next_cursor="+cursor)
		}
		if len(lines) == 0 {
			return "events=[]"
		}
		return strings.Join(lines, "\n")
	}
	commentLine := func(c map[string]any) string {
		line := fmt.Sprintf("comment %s task=%s author=%s", text(c, "id"), text(c, "task_id"), text(c, "author_id"))
		if body := text(c, "body"); body != "" {
			runes := []rune(body)
			if len(runes) > 120 {
				body = string(runes[:120]) + "…"
			}
			line += " body=" + body
		}
		return line
	}
	// Comment list.
	if commentsRaw, ok := obj["comments"].([]any); ok {
		var lines []string
		for _, item := range commentsRaw {
			c, _ := item.(map[string]any)
			if c == nil {
				continue
			}
			lines = append(lines, commentLine(c))
		}
		if cursor := text(obj, "next_cursor"); cursor != "" {
			lines = append(lines, "next_cursor="+cursor)
		}
		if len(lines) == 0 {
			return "comments=[]"
		}
		return strings.Join(lines, "\n")
	}
	// Comment creation result.
	if c := sub("comment"); c != nil {
		return commentLine(c)
	}
	// Claim result, including the synthetic claimed=false body.
	if claimed, ok := obj["claimed"].(bool); ok {
		if !claimed {
			if reason := text(obj, "reason"); reason != "" {
				return "claimed=false reason=" + reason
			}
			return "claimed=false"
		}
		line := "claimed=true"
		if task := sub("task"); task != nil {
			line += " task=" + text(task, "id")
		}
		if run := sub("run"); run != nil {
			line += " run=" + text(run, "id") + " fencing_token=" + numText(run, "fencing_token")
		}
		return line
	}
	// Terminal result.
	if task := sub("task"); task != nil && text(obj, "status") != "" {
		line := fmt.Sprintf("status=%s task=%s", text(obj, "status"), text(task, "id"))
		if run := sub("run"); run != nil {
			line += " run=" + text(run, "id")
		}
		return line
	}
	// Heartbeat result.
	if run := sub("run"); run != nil && text(obj, "lease_expires_at") != "" {
		return fmt.Sprintf("run=%s lease_expires_at=%s", text(run, "id"), text(obj, "lease_expires_at"))
	}
	// Review result.
	if task := sub("task"); task != nil {
		if review := sub("review"); review != nil {
			return fmt.Sprintf("task=%s status=%s review=%s decision=%s",
				text(task, "id"), text(task, "status"), text(review, "id"), text(review, "decision"))
		}
	}
	// Single task (create / get envelope / cancel). TaskDetail wraps the
	// task under "task" and carries runs/reviews arrays.
	if task := sub("task"); task != nil && text(task, "title") != "" {
		line := fmt.Sprintf("task %s status=%s", text(task, "id"), text(task, "status"))
		if title := text(task, "title"); title != "" {
			line += " title=" + title
		}
		if _, detail := obj["reviews"]; detail {
			line += " reviews=" + numText(obj, "reviews_len")
		}
		return line
	}
	if text(obj, "title") != "" && text(obj, "id") != "" {
		line := fmt.Sprintf("task %s status=%s title=%s", text(obj, "id"), text(obj, "status"), text(obj, "title"))
		return line
	}
	// Single event (progress).
	if text(obj, "type") != "" && text(obj, "cursor") != "" || numText(obj, "cursor") != "" {
		return fmt.Sprintf("event cursor=%s type=%s task=%s run=%s",
			numText(obj, "cursor"), text(obj, "type"), text(obj, "task_id"), text(obj, "run_id"))
	}
	// Artifact metadata.
	if text(obj, "sha256") != "" && text(obj, "state") != "" {
		return fmt.Sprintf("artifact %s run=%s name=%s size=%s sha256=%s state=%s",
			text(obj, "id"), text(obj, "run_id"), text(obj, "name"),
			numText(obj, "size"), text(obj, "sha256"), text(obj, "state"))
	}
	compact, err := json.Marshal(obj)
	if err != nil {
		return oneline(string(raw))
	}
	return string(compact)
}
