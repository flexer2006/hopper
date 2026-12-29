# syntax=docker/dockerfile:1

ARG GO_VERSION=1.27.5

FROM --platform=linux/amd64 golang:${GO_VERSION}-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src

ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64 \
    GOFLAGS="-trimpath" \
    GOTOOLCHAIN=local

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -buildvcs=false -ldflags="-s -w" -o /out/hopper ./cmd/hopper

FROM --platform=linux/amd64 gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS runtime

ARG OCI_VERSION=dev
ARG OCI_REVISION=unknown
ARG OCI_CREATED=unknown

LABEL org.opencontainers.image.title="hopper" \
      org.opencontainers.image.description="Outgoing work delivery system." \
      org.opencontainers.image.source="https://github.com/flexer2006/hopper" \
      org.opencontainers.image.version="${OCI_VERSION}" \
      org.opencontainers.image.revision="${OCI_REVISION}" \
      org.opencontainers.image.created="${OCI_CREATED}"

WORKDIR /
COPY --from=build --chown=65532:65532 --chmod=0555 /out/hopper /hopper

USER 65532:65532

ENTRYPOINT ["/hopper"]
CMD ["api"]
