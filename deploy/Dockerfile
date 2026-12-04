# Build the TaskMesh binaries in a reproducible image.
FROM golang:1.27 AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" \
    -o /out/taskmesh-server ./cmd/taskmesh-server && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" \
    -o /out/taskmesh-admin ./cmd/taskmesh-admin && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" \
    -o /out/taskmesh-mcp ./cmd/taskmesh-mcp && \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" \
    -o /out/taskmesh-runner ./cmd/taskmesh-runner

# The managed runner image: a separate target, so the API image stays small.
# Build it with: docker build --target runner -f deploy/Dockerfile .
#
# bubblewrap is deliberately not installed. The default isolation of the
# runner needs user namespaces and additional --security-opt privileges inside
# a container, so the image is meant for isolation "none" or a custom
# executor. A real sandbox needs a native install (deploy/runner/install.sh).
FROM debian:stable-slim AS runner

# The workspaces and the mount root of the sandbox are created before the
# user switch: the runner runs as taskmesh and can not mkdir in / on its own.
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates git openssh-client && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --system --create-home --uid 10001 taskmesh && \
    mkdir -p /var/lib/taskmesh/workspaces /taskmesh-workspace && \
    chown -R taskmesh:taskmesh /var/lib/taskmesh /taskmesh-workspace

COPY --from=build /out/taskmesh-runner /usr/local/bin/taskmesh-runner

USER taskmesh

ENTRYPOINT ["/usr/local/bin/taskmesh-runner"]

# The API image is the default target and does not contain the runner.
FROM debian:stable-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --system --create-home --uid 10001 taskmesh && \
    mkdir -p /var/lib/taskmesh/artifacts && \
    chown -R taskmesh:taskmesh /var/lib/taskmesh

COPY --from=build /out/taskmesh-server /usr/local/bin/taskmesh-server
COPY --from=build /out/taskmesh-admin /usr/local/bin/taskmesh-admin
COPY --from=build /out/taskmesh-mcp /usr/local/bin/taskmesh-mcp

ENV TASKMESH_ARTIFACTS_ROOT_DIR=/var/lib/taskmesh/artifacts

EXPOSE 8080

COPY deploy/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

USER taskmesh

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
