# syntax=docker/dockerfile:1

# ---- Build stage -----------------------------------------------------------
# Go version matches go.mod (go 1.23).
FROM golang:1.23-alpine AS builder

ARG VERSION=1.0.0-rc1

WORKDIR /src

# Cache module downloads separately from source changes.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Static binaries; version is injected the same way the Makefile does it
# (make build VERSION=...).
ENV CGO_ENABLED=0
RUN go build -trimpath -ldflags "-X main.version=${VERSION}" -o /out/gofka-broker ./cmd/gofka-broker \
 && go build -trimpath -o /out/gofka-passwd ./cmd/gofka-passwd

# ---- Runtime stage ---------------------------------------------------------
# alpine (not distroless) so compose healthchecks can use busybox wget.
FROM alpine:3.20

RUN apk add --no-cache ca-certificates \
 && adduser -D -u 10001 gofka \
 && mkdir -p /data \
 && chown gofka:gofka /data

COPY --from=builder /out/gofka-broker /usr/local/bin/gofka-broker
COPY --from=builder /out/gofka-passwd /usr/local/bin/gofka-passwd

# Port conventions (derived from the client port, here the default 9092):
#   9092  client protocol      (--addr)
#   10092 gRPC (inter-broker)  = client port + 1000
#   11092 metrics/health HTTP  = client port + 2000
#   19092 Raft                 = client port + 10000 (--raft.addr)
EXPOSE 9092 10092 11092 19092

# All persistent state (message logs + Raft state) lives under /data.
VOLUME /data

USER gofka

# Defaults keep state on the /data volume; append flags like --node.id,
# --addr, --bootstrap or --peers as container arguments (with Go's flag
# package, a repeated flag's last occurrence wins, so appended flags
# override these defaults too).
ENTRYPOINT ["/usr/local/bin/gofka-broker", "--log.dir=/data/logs", "--raft.dir=/data/raft"]
