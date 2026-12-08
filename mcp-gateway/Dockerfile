# Multi-stage build for mcp-gateway. The audit log uses modernc.org/sqlite
# (pure Go, no CGO), so both binaries build with CGO_ENABLED=0 and run on a
# distroless static base with no C toolchain or libc. See README.md.

FROM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mcp-gateway ./cmd/mcp-gateway \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/issue-token ./cmd/issue-token

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/mcp-gateway /app/mcp-gateway
COPY --from=build /out/issue-token /app/issue-token

# Audit DB path is overridable; default lands in /app, mount a volume/PVC for
# persistence beyond pod restarts if desired.
ENV MCP_AUDIT_DB_PATH=/app/audit.db
ENV MCP_LISTEN_ADDR=:7331

EXPOSE 7331
USER nonroot:nonroot
ENTRYPOINT ["/app/mcp-gateway"]
