# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
ARG GO_IMAGE=golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34
ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/nekodb-server ./cmd/nekodb-server \
 && CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/nekodb-healthcheck ./cmd/nekodb-healthcheck \
 && CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/nekodb-admin ./cmd/nekodb-admin
RUN mkdir -p /out/var/lib/nekodb /out/var/backups/nekodb

FROM ${RUNTIME_IMAGE}
COPY --from=build --chown=65532:65532 /out/nekodb-server /nekodb-server
COPY --from=build --chown=65532:65532 /out/nekodb-healthcheck /nekodb-healthcheck
COPY --from=build --chown=65532:65532 /out/nekodb-admin /nekodb-admin
COPY --from=build --chown=65532:65532 /out/var/lib/nekodb /var/lib/nekodb
COPY --from=build --chown=65532:65532 /out/var/backups/nekodb /var/backups/nekodb
COPY --chown=65532:65532 config/principals.docker.example.json /etc/nekodb/principals.json
WORKDIR /
USER 65532:65532
EXPOSE 8721
ENTRYPOINT ["/nekodb-server"]
