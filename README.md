# previews

Temporal workflows that build and retire the **persistence layers** of Onyx
preview environments on Holos. A layer is one Onyx schema revision's shared
data: a `persistence-layer` record on marina (CloudNativePG and Valkey) and
three apps of kind `layer-app` that join it, `<layer>-rustfs`,
`<layer>-opensearch` and `<layer>-background`. Developers make previews that
join a layer with fly itself:

```sh
fly kinds show onyx-preview      # lists the ready layers
fly launch --kind onyx-preview --root onyx-layer-6fb7
```

The workflows run in Temporal, not in CI, so they can be reused for stacks
other than Onyx and depend on no CI system.

## Where it runs

| What | Where |
| --- | --- |
| Temporal namespace and task queue | `previews` on shipyard, the claim `previews` (`temporal: true`, `ownerAccess: view`) in holos-run/distro |
| The worker | A `WorkerDeployment` the platform renders in the claim's namespace, image `ghcr.io/holos-run/previews-worker` pinned by digest |
| Its identity at machines-api | The creator client `previews-worker` of shipyard's realm: a client-credentials token, audience `machines-api`, 15 minutes |
| machines-api | `https://machines-api.marina.bank.internal`, under marina's private root |

The worker reads its Temporal token from `/etc/temporal/tls-ca/token` for
every call, as the platform's guide says (distro `docs/temporal.md`), and
mints the `previews-worker` token from the client secret mounted at
`/etc/previews/oidc/client-secret`.

## Build a layer

```sh
export TEMPORAL_ADDRESS=temporal-grpc.shipyard.bank.internal:443
export TEMPORAL_NAMESPACE=previews
export TEMPORAL_TLS_SERVER_CA_CERT_PATH=$HOME/shipyard-root-ca.pem
export PREVIEWS_TOKEN_COMMAND='kubectl oidc-login get-token --oidc-issuer-url=https://keycloak.shipyard.bank.internal/realms/default --oidc-client-id=temporal --oidc-use-access-token --certificate-authority=$HOME/shipyard-root-ca.pem | jq -r .status.token'

go run ./cmd/previews build-layer --schema 6fb778103ec0 --commit <fork sha> --wait
```

`--schema` is the alembic revision at the head of the fork's
`backend/alembic/versions/` at `--commit`, a commit of holos-run/onyx-foss
whose images the fork's "Holos images" workflow has built (or is building:
the build waits). The layer is named `onyx-layer-<first four hex digits>`
unless `--name` says otherwise. Starting the same build again attaches to the
running one; starting it after a failure goes through the steps already
done.

`BuildLayer`'s steps, each an activity retried where it failed:

0. Check the commit is on one of the fork's `holos-*` branches, which its
   ruleset protects and its images workflow builds (GitHub's compare API,
   anonymously), and refuse it otherwise.
1. Create the `persistence-layer` record, with the parameter `schema`.
2. Wait for its CloudNativePG and Valkey; create the three `layer-app`
   records and wait for them.
3. Find the fork's images for the commit, by digest:
   `onyx-layer-rustfs-nginx`, `onyx-layer-opensearch-nginx` and
   `onyx-backend`, tagged `sha-<commit>` on `ghcr.io/holos-run`.
4. Copy each image into its app's own repository through machines-api's
   registry front (`<front>/<app>:sha-<commit>`, linux/amd64, as user `x`
   with the client's token, as fly pushes an image it built): machines-api
   deploys an app's main image only from the app's own repository. Then
   `fly deploy --image <that image>` each app from the fork's deploy files at the
   commit, RustFS, OpenSearch, then the background. A deploy refused while
   machines-api copies an image is retried. A deploy that left the
   background's Machine as it was, as when a build runs again with the same
   image, is followed by a restart, so its setup runs and logs again. So is
   a deploy that left it stopped or suspended: fly deploy updates such a
   Machine without starting it, and machines-api suspends a ready layer's
   background while it has no previews, so a rebuild of that layer would
   otherwise never run its setup. A rebuild of a ready layer with no
   previews also closes the layer to joins (`PUT /v1/apps/<layer>/set/ready`
   with false) before it deploys, and opens it again at step 6, or when the
   build fails: machines-api keeps the background of a layer the client
   has not marked ready running, so a setup that waits minutes for a
   cold OpenSearch is not suspended after machines-api's 5 minute idle
   window, and no preview joins a layer half rebuilt. A layer with
   previews stays open, since they keep its background running.
5. Wait for the background's log lines: its setup (`alembic upgrade head`,
   `setup_onyx`, the bucket), the Anthropic provider with the placeholder
   key, the holos.run web connector, and the first index. A line matches
   when its message, after any log header ending in `: `, starts with the
   expected text, and it was written after the deploy began. A line saying
   the index failed ends the wait at once; the background is then restarted
   once, and a second failure fails the build.
6. Mark the layer ready (`PUT /v1/apps/<layer>/set/ready`), so
   `fly kinds show onyx-preview` lists it and people may join it.
7. Start the layer's watch, `watch-<layer>`.

### Why the worker never builds, migrates or calls Onyx

- **No Docker in a pod.** The worker deploys images the fork's own workflow
  built, copied into each app's own repository, with `--image`; fly puts the
  image in place of the compose service that builds.
- **No database password.** The background is a member of the layer and
  already holds the layer's credentials; it runs the migrations and
  `setup_onyx` at each start. The worker, on shipyard, could not reach the
  layer's PostgreSQL on marina anyway, and reading the password would give a
  second cluster's client a grant it does not need.
- **No Onyx API.** Only a preview runs Onyx's api, behind a person's
  sign-in. The background's setup sets the provider and the web connector
  with Onyx's own database functions, from its `[env]`, and its watch logs
  the first index. The worker reads those lines from machines-api's logs, as
  the apps' creator.

## Poll the fork for schema changes

The worker keeps a Temporal Schedule, `poll-schema`, that starts the
workflow `PollSchema` every 10 minutes (`PREVIEWS_POLL_INTERVAL`), so a
schema change makes a new layer without anyone starting the build. Once
the worker's version is the deployment's current version, the worker
creates the Schedule, or updates the one there, so deploying the worker is
all it takes: the workers' token holds `previews:write`, which makes
schedules (distro `docs/temporal.md`, Roles). A version that is not
current, or never becomes current, leaves the Schedule alone. A poll still
running when the next is due is skipped, and polls missed while Temporal
was down are not run in a burst. Each poll:

1. Starts the watch of each ready layer that has none running, as for a
   layer built by hand before the watch existed. The watch retires an
   older layer once it has no members; the poll retires nothing itself.
2. Reads the fork's default branch and its head commit, anonymously (two
   calls of GitHub's API, 12 an hour of the 60 an address may make), and
   the alembic head of `backend/alembic/versions/` at that commit: the
   revision no other revision names as its `down_revision`, which may be a
   tuple for a merge revision. The files come from the commit's tarball on
   `codeload.github.com`, read in memory (at most 8 MiB of them), once per
   commit while the worker runs. More than one head, or a head that is not
   12 hex digits, fails the poll and builds nothing; so does GitHub's rate
   limit, primary or secondary, until the next poll.
3. Reads the layer `onyx-layer-<first four>`. A layer of that name that
   exists with another `schema` fails the poll, loudly
   (`LayerOfAnotherSchema`): machines-api serves no app's parameters, so
   the poll asks for the layer's create again, which machines-api answers
   with a success that changes nothing for the same schema and a refusal
   for another.
4. Reads the latest `build-<layer>` and `retire-<layer>` in Temporal, and
   starts the build with the head's revision and commit unless:
   - a retire or a build of the layer is running;
   - the layer is ready;
   - a person terminated or cancelled the last build: it stays stopped,
     unless the poll started it for an older commit;
   - the last build failed or timed out for the same commit less than 6
     hours ago (`PollInput.RetryFailedAfter`), so a failing build is not
     started every poll. A new commit on the branch starts it at once, and
     so does a failed build whose memo names no commit;
   - the last build completed but the layer is not ready, as a retire
     left it part way: the watch, or a person, sees to it.

   A layer retired since its build, and the head again, is built again. A
   build the poll or `build-layer` starts carries the commit in its memo,
   which is how a later poll knows what a failed build was for. The namespace keeps a
   closed workflow for 3 days; after that the poll knows only the layer.

Run a poll now, as the starter, and print what it did:

```sh
go run ./cmd/previews poll-schema --wait
```

Each start of a current worker writes the Schedule's interval, action and
policies again, so a change made to them by hand lasts until the next
restart; only a pause is kept. `PREVIEWS_POLL_INTERVAL=off` (or `0`)
pauses the Schedule, with a note; set again, the worker unpauses only its
own pause, not one a person made.

**Rollouts.** A version waits to be current before it writes the Schedule.
After a rollback to a version that does not know `PollSchema`, the
Schedule stays, and each poll fails until a version that knows it is
current again, or a person pauses the Schedule
(`temporal schedule toggle --schedule-id poll-schema --pause`).

## Retire a layer

```sh
go run ./cmd/previews retire-layer onyx-layer-6fb7 --wait
```

`RetireLayer` refuses a layer that previews still use, naming them, and
destroys nothing then. Otherwise it closes the layer to joins, reads it again
(a preview that joined in between stops the retire and reopens the layer),
destroys the three layer apps and then the record. machines-api refuses the
record's destroy while it has members, too.

`WatchLayer`, started by the build, reads the layer every 2 minutes and
retires it once it is not the newest ready layer and has had no preview for
10 minutes. It polls machines-api, so machines-api needs no address for
Temporal. A retire of its own that fails part way, after it closed the
layer, is tried again every round; if a preview is found on the layer then,
the layer is marked ready again for it. It ends when the layer is gone.

While a layer the client made is not marked ready, machines-api counts it
as in use and keeps its background running (from v0.37.0), so a build's
setup and first index are never suspended.

## Differs from the Plan

- **The setup runs in the background, at every boot.** `alembic upgrade
  head`, `setup_onyx`, the provider and the connector run in the layer's
  background before its workers start, each idempotent, not once from a
  one-off container. The build waits for their log lines.
- **The provider is written with Onyx's own functions**, the ones
  `PUT /admin/llm/provider` calls, not through the HTTP API, which only a
  preview serves, behind a person's sign-in.
- **The worker never reads the layer's database password.** The
  background, a member that holds the layer's credentials, does the
  database work.
- **Retire is triggered by a poll**, every 2 minutes with a 10-minute
  grace, not by machines-api calling the worker.
- **The schema poll reads the fork's default branch, not `main`.** The fork
  has no `main` to poll: its default is the dated `holos-*` branch of its
  last sync with upstream, which a sync moves.
- **The schema poll retires nothing.** Each ready layer's watch retires it;
  the poll only starts a watch that is missing.

## Configuration

The worker's environment, with the defaults:

| Variable | Default |
| --- | --- |
| `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_DEPLOYMENT_NAME`, `TEMPORAL_WORKER_BUILD_ID`, `TEMPORAL_TLS_SERVER_CA_CERT_PATH` | set by temporal-worker-controller |
| `TEMPORAL_TOKEN_FILE` | `/etc/temporal/tls-ca/token` |
| `PREVIEWS_MACHINES_API` | `https://machines-api.marina.bank.internal` |
| `PREVIEWS_MACHINES_CA_FILE` | `/etc/previews/marina-ca/ca.crt` |
| `PREVIEWS_ORG` | `marina` |
| `PREVIEWS_APP_DOMAIN` | `app.<org>.bank.internal` |
| `PREVIEWS_TOKEN_URL` | `https://keycloak.shipyard.bank.internal/realms/default/protocol/openid-connect/token` |
| `PREVIEWS_CLIENT_ID` | `previews-worker` |
| `PREVIEWS_CLIENT_SECRET_FILE` | `/etc/previews/oidc/client-secret` |
| `PREVIEWS_REALM_CA_FILE` | the Temporal CA, shipyard's root |
| `PREVIEWS_FORK` | `holos-run/onyx-foss` |
| `PREVIEWS_IMAGE_REGISTRY`, `PREVIEWS_IMAGE_NAMESPACE` | `ghcr.io`, `holos-run` |
| `PREVIEWS_FLY` | `/usr/local/bin/fly` |
| `PREVIEWS_WORK_DIR` | `/tmp/previews` |
| `PREVIEWS_POLL_INTERVAL` | `10m`: how often the Schedule `poll-schema` polls the fork; at least `1m`, or `off` or `0` to pause it |

The worker reaches machines-api and the apps' domain on marina, Keycloak and
Temporal on shipyard, `api.github.com` to check a commit's branch and read
the default branch's head, `codeload.github.com` for the fork's deploy files
and alembic versions, and `ghcr.io` for the images' digests.

## Development

```sh
go vet ./...
go test -race ./...
docker build --platform linux/amd64 -t previews-worker:dev .
```

The workflow tests use Temporal's test suite against an in-memory
machines-api (`internal/layer/fake_test.go`), and the poll's against a fake
fork and Temporal (`internal/layer/poll_test.go`).

## License

Apache-2.0.
