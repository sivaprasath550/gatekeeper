# Multi-stage build: compile in a full Go image, ship static binaries in a
# minimal distroless image (no shell, no package manager, runs as non-root).
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
EXPOSE 8080 9091
ENTRYPOINT ["/usr/local/bin/gateway"]
CMD ["-config", "/etc/gatekeeper/config.yaml"]
