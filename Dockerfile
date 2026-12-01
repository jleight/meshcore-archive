# One image for both jobs: `record` (Deployment) and `compact` (CronJob). The
# compactor drives the DuckDB CLI, which needs glibc, hence Debian over
# distroless.

FROM golang:1.27 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath -tags timetzdata -ldflags='-s -w' -o /out/meshcore-archive ./cmd/meshcore-archive

# Latest DuckDB release on every build. The image is rebuilt on a schedule, so
# this tracks upstream without a pin to bump.
FROM debian:trixie-slim AS duckdb
ARG TARGETARCH
ADD https://github.com/duckdb/duckdb/releases/latest/download/duckdb-cli-linux-${TARGETARCH}.tar.gz /tmp/duckdb.tar.gz
RUN tar -xzf /tmp/duckdb.tar.gz -C /usr/local/bin duckdb && /usr/local/bin/duckdb -version

# No apt: it drops to the _apt user for downloads, which has no mapping in
# rootless BuildKit's user namespace. The CA bundle comes from the Go image
# (Debian, with ca-certificates installed), Go embeds its own tzdata via the
# timetzdata tag, and DuckDB carries its own.
FROM debian:trixie-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=duckdb /usr/local/bin/duckdb /usr/local/bin/duckdb
COPY --from=build /out/meshcore-archive /usr/local/bin/meshcore-archive

# Extensions for `serve -quack`, installed at build time so the pod never
# downloads code at runtime. The Quack server can't load anything once it is
# locked down.
ENV MESHCORE_DUCKDB_EXTENSIONS=/usr/local/lib/duckdb/extensions
RUN duckdb -c "SET extension_directories = ['${MESHCORE_DUCKDB_EXTENSIONS}']; INSTALL quack; INSTALL httpfs;" \
 && chmod -R a+rX /usr/local/lib/duckdb

# DuckDB keeps its extension cache and history under $HOME; point it at the
# writable /tmp so the root filesystem can stay read-only.
ENV HOME=/tmp
USER 1000:1000
ENTRYPOINT ["meshcore-archive"]
