# The layer workflows' worker, ghcr.io/holos-run/previews-worker, with the
# holos-run fly it runs for deploys. Both base images are pinned by index
# digest, resolved with docker buildx imagetools inspect on 2026-12-05:
# golang:1.27 (go1.27.4) and gcr.io/distroless/static-debian12:nonroot,
# the bases of holos-run/distro's examples/temporal-hello-worker.

# fly: the holos-run fork, built from the head of its dated branch
# holos-2026-12-03, the fly the platform's people run (distro docs/forks.md).
FROM golang:1.27@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5 AS fly
ARG FLYCTL_COMMIT=00a4061f04d28a375812e3b517ce1d13037756a1
ARG FLYCTL_VERSION=0.0.0-holos-2026-12-03
# The commit's date: a production build panics without one.
ARG FLYCTL_DATE=2026-12-04T02:14:20Z
WORKDIR /src
RUN git init -q flyctl \
 && git -C flyctl fetch -q --depth 1 https://github.com/holos-run/flyctl.git "${FLYCTL_COMMIT}" \
 && git -C flyctl checkout -q FETCH_HEAD \
 && test "$(git -C flyctl rev-parse HEAD)" = "${FLYCTL_COMMIT}"
WORKDIR /src/flyctl
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -tags production \
      -ldflags="-s -w -X github.com/superfly/flyctl/internal/buildinfo.buildDate=${FLYCTL_DATE} -X github.com/superfly/flyctl/internal/buildinfo.buildVersion=${FLYCTL_VERSION} -X github.com/superfly/flyctl/internal/buildinfo.commit=${FLYCTL_COMMIT}" \
      -o /out/fly .

FROM golang:1.27@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/previews ./cmd/previews

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
LABEL org.opencontainers.image.source="https://github.com/holos-run/previews" \
      org.opencontainers.image.description="Temporal worker that builds and retires Onyx persistence layers on Holos" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=fly /out/fly /usr/local/bin/fly
COPY --from=build /out/worker /worker
COPY --from=build /out/previews /usr/local/bin/previews
USER 65532:65532
ENTRYPOINT ["/worker"]
