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
    -o /out/taskmesh-mcp ./cmd/taskmesh-mcp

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
USER taskmesh

EXPOSE 8080

COPY deploy/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
