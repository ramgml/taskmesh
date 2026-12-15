# TaskMesh developer commands.
#
# Targets:
#   make fmt         gofmt all Go files
#   make test        unit tests (no external services required)
#   make race        unit tests with the race detector
#   make integration PostgreSQL integration tests (requires TEST_DATABASE_URL)
#   make build       build all binaries into bin/
#   make smoke       build + print the version of each binary
#   make check       fmt check, vet, unit tests, race tests
#   make docker           build the API image
#   make docker-runner    build the managed runner image
#   make backup           back up the database and the artifacts
#   make restore BACKUP=<dir> restore the database and artifacts from <dir>

GO ?= go
BIN_DIR ?= bin
TEST_DATABASE_URL ?= postgres://taskmesh:taskmesh@127.0.0.1:55432/taskmesh?sslmode=disable
LDFLAGS ?= -X github.com/taskmesh/taskmesh/internal/buildinfo.Commit=$(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)

GO_FILES := $(shell find . -name '*.go' -not -path './bin/*')

.PHONY: all fmt fmt-check vet test race integration build smoke check tidy clean docker docker-runner backup restore

all: check

fmt:
	$(GO) fmt ./...

fmt-check:
	@out="$$(gofmt -l $(GO_FILES))"; \
	if [ -n "$$out" ]; then echo "gofmt needed for:"; echo "$$out"; exit 1; fi

vet:
	$(GO) vet ./...

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

integration:
	@test -n "$(TEST_DATABASE_URL)" || { echo "TEST_DATABASE_URL is required" >&2; exit 1; }
	TEST_DATABASE_URL="$(TEST_DATABASE_URL)" ./scripts/integration.sh

build:
	mkdir -p $(BIN_DIR)
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/taskmesh-server ./cmd/taskmesh-server
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/taskmesh-mcp ./cmd/taskmesh-mcp
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/taskmesh-admin ./cmd/taskmesh-admin
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/taskmesh-runner ./cmd/taskmesh-runner
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/taskmesh-observer ./cmd/taskmesh-observer

smoke: build
	./$(BIN_DIR)/taskmesh-server -version
	./$(BIN_DIR)/taskmesh-mcp -version
	./$(BIN_DIR)/taskmesh-admin version
	./$(BIN_DIR)/taskmesh-runner -version
	./$(BIN_DIR)/taskmesh-observer -version

check: fmt-check vet test race

tidy:
	$(GO) mod tidy

docker:
	docker build -f deploy/Dockerfile -t taskmesh:local .

docker-runner:
	docker build --target runner -f deploy/Dockerfile -t taskmesh-runner:local .

backup:
	./scripts/backup.sh

restore:
	./scripts/restore.sh $(BACKUP)

clean:
	rm -rf $(BIN_DIR)
