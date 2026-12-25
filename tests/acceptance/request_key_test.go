//go:build integration

package acceptance

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/httpapi"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
)

// target is the resource of an idempotent command.
type target struct {
	// task is the task of the command.
	task domain.Task
	// run is the run of the command, if the command needs one.
	run domain.Run
}

// command is one idempotent operation of the request key matrix.
//
// The target is prepared once: the replay of a command must use the very
// same target, otherwise the fingerprint of the request changes and the
// replay is a conflict by design.
type command struct {
	// name is the name of the operation.
	name string
	// prepare creates the target of the command.
	prepare func(t *testing.T, s *scenario, title string) target
	// run executes the command with a request key and a payload marker.
	run func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error
	// markerAffectsPayload reports whether the marker changes the payload
	// of the command. The claim of a task has no other payload than its
	// target, so the marker does not change it.
	markerAffectsPayload bool
}

// TestRequestKeyMatrix проверяет поведение request key для всех операций.
//
// Для каждой операции проверяется: повтор с тем же ключом и тем же payload
// возвращает сохранённый ответ, другой payload даёт conflict, а другой
// target даёт conflict (SPEC ACC-023).
//
// Artifact creation сюда не входит: его публичная one-shot операция — REST
// multipart upload, поэтому она проверяется через HTTP в
// TestArtifactRequestKeyMatrix вместе с числом мутаций.
func TestRequestKeyMatrix(t *testing.T) {
	commands := []command{
		{
			name:                 "task.create",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.tasks.Create(context.Background(), s.principal, tasks.CreateRequest{
					Title: "matrix " + marker, RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.update",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{task: s.createTask(t, tasks.CreateRequest{Title: title})}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				title := "changed " + marker
				_, err := s.tasks.Update(context.Background(), s.principal, tasks.UpdateRequest{
					TaskID: item.task.ID, ExpectedRevision: item.task.Revision,
					Title: &title, RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.claim",
			markerAffectsPayload: false,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{task: s.createTask(t, tasks.CreateRequest{Title: title})}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &item.task.ID, RequestKey: key})
				return err
			},
		},
		{
			name:                 "task.complete",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Complete(context.Background(), s.principal, runs.CompleteRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Result:     domain.RunResult{Outcome: "success", Summary: marker},
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.fail",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Fail(context.Background(), s.principal, runs.FailRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Error:      domain.RunError{Code: "temporary", Message: marker},
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.block",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Block(context.Background(), s.principal, runs.BlockRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Reason:     marker,
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.release",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Release(context.Background(), s.principal, runs.ReleaseRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Reason:     marker,
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.cancel",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{task: s.createTask(t, tasks.CreateRequest{Title: title})}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Cancel(context.Background(), s.principal,
					commands.CancelRequest{
						TaskID: item.task.ID, Reason: marker, RequestKey: key,
					})
				return err
			},
		},
		{
			name:                 "task.resolve",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				if _, err := s.runs.Block(context.Background(), s.principal, runs.BlockRequest{
					RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
					Reason: "need a decision",
				}); err != nil {
					t.Fatalf("Block: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Resolve(context.Background(), s.principal,
					commands.ResolveRequest{
						TaskID: item.task.ID, Decision: marker, RequestKey: key,
					})
				return err
			},
		},
		{
			name:                 "task.requeue",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				if _, err := s.runs.Fail(context.Background(), s.principal, runs.FailRequest{
					RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
					Error: domain.RunError{Code: "permanent", Message: "broken"},
				}); err != nil {
					t.Fatalf("Fail: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Requeue(context.Background(), s.principal,
					commands.RequeueRequest{
						TaskID: item.task.ID, Reason: marker, RequestKey: key,
					})
				return err
			},
		},
		{
			name:                 "task.review",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{
					Title: title, ReviewPolicy: domain.ReviewPolicyRequired,
				})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				if _, err := s.runs.Complete(context.Background(), s.principal, runs.CompleteRequest{
					RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
					Result: domain.RunResult{Outcome: "success"},
				}); err != nil {
					t.Fatalf("Complete: %v", err)
				}
				current, err := s.tasks.Get(context.Background(), s.principal, task.ID)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				return target{task: current, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Review(context.Background(), s.principal, commands.ReviewRequest{
					TaskID: item.task.ID, RunID: item.run.ID, TaskRevision: item.task.ContentRevision,
					Decision: domain.ReviewDecisionApproved, Summary: marker,
					RequestKey: key,
				})
				return err
			},
		},
	}

	for _, item := range commands {
		t.Run(item.name, func(t *testing.T) {
			s := newScenario(t)
			key := domain.RequestKey("matrix-key")

			primary := item.prepare(t, s, "matrix task")
			if err := item.run(t, s, key, primary, "first"); err != nil {
				t.Fatalf("the command must succeed: %v", err)
			}
			// The replay with the same payload returns the stored response.
			if err := item.run(t, s, key, primary, "first"); err != nil {
				t.Fatalf("the replay must succeed: %v", err)
			}
			// Another payload with the same key is a conflict.
			if item.markerAffectsPayload {
				err := item.run(t, s, key, primary, "second")
				if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
					t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
				}
			}
			// Another target with the same key is a conflict as well.
			alternate := item.prepare(t, s, "alternate task")
			err := item.run(t, s, key, alternate, "alternate")
			if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
				t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
			}
		})
	}
}

// TestArtifactRequestKeyMatrix проверяет request key создания артефакта.
//
// Публичная one-shot операция — REST multipart upload
// POST /v1/runs/{id}/artifacts, поэтому сценарий идёт через HTTP: ключ
// передаётся заголовком X-Request-Key. Сохранённый ответ — снимок создания
// (staged), а replay возвращает текущее состояние того же артефакта, то
// есть finalized-артефакт после успешной one-shot операции
// (SPEC IDEM-001, ART-001, ACC-023).
//
// Для replay и обоих конфликтов проверяется не только код ответа, но и
// отсутствие мутаций: второй artifact, второй файл в storage и новые
// события. Ключ обязателен, upload без него отклоняется.
func TestArtifactRequestKeyMatrix(t *testing.T) {
	s := newScenario(t)
	api := newArtifactAPI(t, s)

	run := s.claimRun(t, "artifact request key")
	key := domain.RequestKey("artifact-key")
	name := "result.txt"
	content := []byte("the artifact content")

	// The key is mandatory: an upload without X-Request-Key is rejected and
	// does not touch the run.
	empty := api.counts(t, run.ID)
	if empty.artifacts != 0 {
		t.Fatalf("artifacts before the upload = %d, want 0", empty.artifacts)
	}
	status, body := api.upload(t, run, "", name, content)
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", status, body)
	}
	if code := errorCode(t, body); code != string(domain.CodeInvalidRequest) {
		t.Fatalf("code = %q, want invalid_request", code)
	}
	assertCounts(t, api, run.ID, empty)

	status, first := api.upload(t, run, key, name, content)
	if status != http.StatusCreated {
		t.Fatalf("upload status = %d, want 201: %s", status, first)
	}
	var artifact domain.Artifact
	if err := json.Unmarshal(first, &artifact); err != nil {
		t.Fatalf("decode the upload response %s: %v", first, err)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", artifact.State)
	}

	// The operation creates exactly one artifact, one file and the
	// events of the upload.
	base := api.counts(t, run.ID)
	if base.artifacts != 1 {
		t.Fatalf("artifacts = %d, want 1", base.artifacts)
	}
	if base.files != 1 {
		t.Fatalf("files = %d, want 1", base.files)
	}

	t.Run("replay returns the stored response without mutations", func(t *testing.T) {
		status, replay := api.upload(t, run, key, name, content)
		if status != http.StatusCreated {
			t.Fatalf("replay status = %d, want 201: %s", status, replay)
		}
		if !sameJSON(t, first, replay) {
			t.Fatalf("replay response = %s, want the stored response %s", replay, first)
		}
		assertCounts(t, api, run.ID, base)
	})

	t.Run("another payload is a conflict without mutations", func(t *testing.T) {
		status, body := api.upload(t, run, key, name, []byte("another content"))
		if status != http.StatusConflict {
			t.Fatalf("status = %d, want 409: %s", status, body)
		}
		if code := errorCode(t, body); code != string(domain.CodeIdempotencyConflict) {
			t.Fatalf("code = %q, want idempotency_conflict", code)
		}
		assertCounts(t, api, run.ID, base)
	})

	t.Run("another target resource is a conflict without mutations", func(t *testing.T) {
		alternate := s.claimRun(t, "alternate artifact request key")
		alternateBase := api.counts(t, alternate.ID)
		if alternateBase.artifacts != 0 {
			t.Fatalf("artifacts of the alternate run = %d, want 0", alternateBase.artifacts)
		}

		status, body := api.upload(t, alternate, key, name, content)
		if status != http.StatusConflict {
			t.Fatalf("status = %d, want 409: %s", status, body)
		}
		if code := errorCode(t, body); code != string(domain.CodeIdempotencyConflict) {
			t.Fatalf("code = %q, want idempotency_conflict", code)
		}
		assertCounts(t, api, alternate.ID, alternateBase)
		assertCounts(t, api, run.ID, base)
	})
}

// claimRun creates a task and claims it, so the returned run can own an
// artifact.
func (s *scenario) claimRun(t *testing.T, title string) domain.Run {
	t.Helper()
	task := s.createTask(t, tasks.CreateRequest{Title: title})
	claimed, err := s.claims.Claim(context.Background(), s.principal,
		claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Run == nil {
		t.Fatal("the task must be claimed")
	}
	return *claimed.Run
}

// artifactAPI is the REST transport of the artifact upload over a scenario.
type artifactAPI struct {
	server   *httptest.Server
	token    string
	root     string
	scenario *scenario
}

// newArtifactAPI builds the REST transport of the artifact upload.
//
// The storage root is kept, so the test can count the files of the uploads.
func newArtifactAPI(t *testing.T, s *scenario) *artifactAPI {
	t.Helper()
	ctx := context.Background()

	root := t.TempDir()
	storage, err := artifacts.NewLocalStorage(root)
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	store := pgauth.NewStore(s.harness.Pool)
	raw, hash, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	// The HTTP transport must act as the principal of the scenario: the
	// artifact service checks the ownership of the run.
	if _, err := s.harness.Pool.Exec(ctx,
		`UPDATE agents SET token_hash = $1 WHERE id = $2`,
		hash, s.principal.AgentID); err != nil {
		t.Fatalf("set the agent token: %v", err)
	}

	handler := httpapi.New(httpapi.Dependencies{
		Tasks:       s.tasks,
		Claims:      s.claims,
		Runs:        s.runs,
		Commands:    s.commands,
		Artifacts:   artifacts.NewService(s.harness.Pool, storage),
		Auth:        &auth.Authenticator{Store: store},
		Health:      app.NewHealthHandler(s.harness.Pool, 0, "test"),
		Limits:      httpapi.Limits{MaxRequestBytes: 1 << 20, RateLimitPerMinute: 600, RateBurst: 600},
		RateLimiter: ratelimit.New(600, 600),
	})

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	return &artifactAPI{server: server, token: raw, root: root, scenario: s}
}

// upload sends one multipart artifact upload with the given request key.
func (f *artifactAPI) upload(t *testing.T, run domain.Run, key domain.RequestKey,
	name string, content []byte) (int, []byte) {
	t.Helper()

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", name)
	if err != nil {
		t.Fatalf("create the form file: %v", err)
	}
	if _, err := part.Write(content); err != nil {
		t.Fatalf("write the content: %v", err)
	}
	for field, value := range map[string]string{
		"name":          name,
		"media_type":    "text/plain",
		"sha256":        fmt.Sprintf("%x", sha256.Sum256(content)),
		"fencing_token": fmt.Sprintf("%d", run.FencingToken),
	} {
		if err := writer.WriteField(field, value); err != nil {
			t.Fatalf("write the field %q: %v", field, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close the multipart writer: %v", err)
	}

	request, err := http.NewRequest(http.MethodPost,
		f.server.URL+"/v1/runs/"+string(run.ID)+"/artifacts", &body)
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+f.token)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	if key != "" {
		request.Header.Set("X-Request-Key", string(key))
	}

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("send the request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()

	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the response: %v", err)
	}
	return response.StatusCode, data
}

// artifactCounts is the number of the observable mutations of a run.
type artifactCounts struct {
	// artifacts is the number of the artifact rows of the run.
	artifacts int
	// events is the number of the events of the run.
	events int
	// files is the number of the files in the storage.
	files int
}

// counts reads the current mutations of the run.
func (f *artifactAPI) counts(t *testing.T, runID domain.RunID) artifactCounts {
	t.Helper()
	ctx := context.Background()

	var counts artifactCounts
	if err := f.scenario.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM artifacts WHERE run_id = $1`, runID).
		Scan(&counts.artifacts); err != nil {
		t.Fatalf("count artifacts: %v", err)
	}
	if err := f.scenario.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE run_id = $1`, runID).
		Scan(&counts.events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	counts.files = countStorageFiles(t, f.root)
	return counts
}

// countStorageFiles counts the files of the artifact storage.
func countStorageFiles(t *testing.T, root string) int {
	t.Helper()
	files := 0
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			files++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk the storage: %v", err)
	}
	return files
}

// assertCounts checks that the operation did not create a mutation.
func assertCounts(t *testing.T, api *artifactAPI, runID domain.RunID, want artifactCounts) {
	t.Helper()
	got := api.counts(t, runID)
	if got != want {
		t.Fatalf("mutations = %+v, want %+v", got, want)
	}
}

// sameJSON reports whether two JSON documents are equal.
func sameJSON(t *testing.T, left, right []byte) bool {
	t.Helper()
	var leftValue, rightValue any
	if err := json.Unmarshal(left, &leftValue); err != nil {
		t.Fatalf("decode %s: %v", left, err)
	}
	if err := json.Unmarshal(right, &rightValue); err != nil {
		t.Fatalf("decode %s: %v", right, err)
	}
	return reflect.DeepEqual(leftValue, rightValue)
}

// errorCode returns the API error code of a response.
func errorCode(t *testing.T, data []byte) string {
	t.Helper()
	var body struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(data, &body); err != nil {
		t.Fatalf("decode the error response %s: %v", data, err)
	}
	return body.Code
}
