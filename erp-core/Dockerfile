# syntax=docker/dockerfile:1

# ---- build stage ----
FROM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/erp-core ./cmd/erp-core

# ---- final stage: distroless static, minimal attack surface ----
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app

COPY --from=build /out/erp-core /app/erp-core

# IDoc flat-file directories (also mountable as volumes in k8s). Owned by
# the nonroot user so the binary can write/rename files into them at runtime.
COPY --from=build --chown=nonroot:nonroot /src/idoc_outbound /app/idoc_outbound
COPY --from=build --chown=nonroot:nonroot /src/idoc_inbound /app/idoc_inbound

ENV IDOC_OUTBOUND_DIR=/app/idoc_outbound \
    IDOC_INBOUND_DIR=/app/idoc_inbound

EXPOSE 8080
USER nonroot:nonroot

ENTRYPOINT ["/app/erp-core"]
