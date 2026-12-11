# Agents and contributors

`CLAUDE.md` is a symlink to this file.

## What this is

The Temporal worker and starter of the persistence-layer workflows
(README.md). Go, module `github.com/holos-run/previews`, Temporal Go SDK.

- `cmd/worker`: the worker, which runs on shipyard in the claim `previews`.
  At start it creates or updates the Schedule `poll-schema`.
- `cmd/previews`: the starter, `build-layer`, `retire-layer`,
  `deploy-live` and `poll-schema` (one poll, now).
- `internal/layer`: the workflows, the activities and their tests;
  `poll.go` and `schedule.go` are the schema poll and its Schedule, and
  `live.go` the layer's live app.
- `internal/alembic`: the alembic head of a versions directory.
- `internal/machines`: the machines-api client.
- `internal/fly`: the fork's deploy files and the fly runner.
- `internal/images`, `internal/oidc`, `internal/temporalx`.

## Rules

- **Activities are idempotent.** Each may run again after any failure, and
  must find what an earlier attempt did and go on. A refusal from
  machines-api that the same call would meet again is non-retryable
  (`ErrRefused`); anything else is retried. `machines.IsRefused` is a
  4xx other than 404 and 429 with no `Retry-After` header: machines-api
  marks a refusal for a moment, such as its 403 "Try again in a minute",
  with one. Never match its text.
- **Workflows are deterministic.** No clock, randomness, network or
  goroutines in a workflow: use `workflow.Now`, `workflow.Sleep` and
  activities.
- **Versioning.** The worker runs under temporal-worker-controller with
  worker versioning. `BuildLayer`, `RetireLayer`, `DeployLive` and
  `PollSchema` are pinned, so a change to them is safe. `WatchLayer` is
  auto-upgrade, since it lives as long as its layer: a change to it must
  replay its earlier histories, or use `workflow.GetVersion`.
- **No secrets** in code, tests, logs or workflow history. The fly runner
  redacts the token from its output; keep it that way.
- **No CI runs the workflows.** CI tests and builds the worker's image only.
- Before a pull request: `gofmt -l .` prints nothing, `go mod tidy -diff`,
  `go vet ./...` and `go test -race ./...` pass.

## Commits

Sign every commit with GPG and give it a DCO sign-off: `git commit -s -S`.
Write the subject in the imperative, and say why in a wrapped body above the
`Signed-off-by` trailer. The DCO check (`dco / dco`) is required on `main`.
