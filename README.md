> [!NOTE]
> This repository is archived since 2026-12-23. It built the data layers of the preview environments on the machines API.
> The Holos API replaces the machines API on the Holos platform. What was
> released stays available, and nothing here is maintained.

# previews

Temporal workflows that build and retire the **persistence layers** of Onyx
preview environments on Holos. A layer is one Onyx schema revision's shared
data: an `onyx-root-v2` app on marina, on a managed Postgres and a Valkey
that the workflows make through the Fly API, as a Fly customer makes them,
so `fly mpg list` and `fly redis list` show them, and
three apps of kind `onyx-data` that join it, `<layer>-rustfs`,
`<layer>-opensearch` and `<layer>-background`. Each layer also has one
**live app**, `<layer>-live` of kind `onyx-live`: Onyx at the head of the
fork's default branch, the version the previews come from, which the
workflows deploy and keep there. Developers make previews that join a layer
with fly itself:

```sh
fly kinds show onyx-app      # lists the ready layers
fly launch --kind onyx-app --root onyx-6fb7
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
the build waits). The layer is named `onyx-<first four hex digits>`
unless `--name` says otherwise. Starting the same build again attaches to the
running one; starting it after a failure goes through the steps already
done.

`BuildLayer`'s steps, each an activity retried where it failed:

0. Check the commit is on the fork's `holos` branch or a `holos-*` branch, which its
   ruleset protects and its images workflow builds (GitHub's compare API,
   anonymously), and refuse it otherwise.
1. Make the layer's data services through the Fly API, as `fly mpg` and
   `fly redis` do:
   - Look up the managed Postgres whose name is `<layer>-postgres`
     (`GET /v1/postgres`), and create it (`POST /v1/postgres`, the
     platform's default plan) only when there is none. Its id, which
     machines-api picks, is its record's name. Then put the members' user
     `member`, of the role `writer`, in its spec
     (`POST /v1/postgres/<id>/users`), unless its users list it already.
     The platform keeps the name `writer` for the role itself.
   - Look up the Valkey add-on `<layer>-valkey` (`ListAddOns`), and create
     it (`createAddOn`, `upstash_redis`, the default plan, no eviction,
     since Celery keeps its queues there) only when it is missing.
     machines-api answers a create whose Valkey is not ready within its
     wait with an error and keeps the add-on, so a create that fails is
     followed by a second look.
   - Wait for both to be ready (`GET /v1/postgres/<id>`, `GetAddOn`), for
     up to 40 minutes, and stop the build with `ServiceFailed` on a status
     of `failed` (Postgres) or `error` (Valkey). machines-api reads a
     service that is not ready after 30 minutes as failed.

   Each look comes before a create, so a Temporal retry, or a second
   build, makes no second copy. A Postgres of the layer's name that the
   client may only view, another creator's in its project, is skipped: it
   is never taken, nor destroyed. A service found failed while no layer
   record names it is destroyed and made again, so a failure does not block
   the layer for good; under a layer, a failed service stops the build, and
   the layer must be retired first. Then create the layer, of kind
   `onyx-root-v2`, with the parameters `schema`, `postgres` (the
   Postgres's id) and `valkey` (the add-on's name).

   A rebuild of a layer of the first kind, `onyx-root`, which ran its own
   CloudNativePG and Valkey, makes no service and creates the layer with
   its own kind, so the layers that still run it are rebuilt and retired as
   before, until the item remove-the-old-onyx-graph-versions removes it.
2. Wait for the layer's record, whose graph reads the services'
   credentials and CA Secrets in the cluster and writes the layer's set
   secrets from them; create the three `onyx-data` apps and wait for them.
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
   `fly kinds show onyx-app` lists it and people may join it.
7. Start the layer's watch, `watch-<layer>`.
8. Deploy the layer's live app at the commit, `DeployLive` (below), as a
   child under `deploy-live-<layer>`. A live deploy that fails is logged
   and named in the result's `live_error`, and fails no build: the layer
   is ready, and the poll starts the live deploy again once 20 minutes
   have passed since it failed (`PollInput.RetryLiveFailedAfter`). A
   build cancelled during this step ends cancelled, and its live deploy
   with it.

## The live app

`DeployLive` keeps one live Onyx app on a ready layer, `<layer>-live` (today
`onyx-6fb7-live`), at a commit of the fork, so the demo shows the version
the previews come from beside them. The previews-worker client creates and
deploys it, not a person: people make `onyx-app`, and machines-api lets a
kind be created by people or by the clients its AppKind names, never both,
so the live app has a kind of its own, `onyx-live`, which holos-run/distro
registers beside `onyx-app` with the same Machines, registries and
credential, created by `previews-worker` alone. A client's app counts
toward no member's cap, so a run of the demo still makes its 3 previews.

1. Check the commit is on the fork's `holos` branch or a `holos-*` branch.
2. Refuse a layer that does not exist or is not marked ready
   (`LayerNotReady`).
3. Create `<layer>-live` of kind `onyx-live`, joined to the layer, and wait
   for its record.
4. Find the fork's `onyx-app` image of the commit, waiting while it
   builds. The fork builds it from holos-run/onyx-foss#18 on; an older
   commit has none, so deploy the live app at a later one.
5. Copy it into the app's own repository through the registry front, as
   step 4 of the build does for the background, and `fly deploy --image` it
   from `backend/` with the fork's `deployment/fly/fly.preview.toml` at the
   commit. The live app runs as a preview does: one Machine, asleep when
   idle and woken by a request. A deploy that leaves it asleep is not
   restarted; its next request wakes it on the new version.

A live deploy runs under the ID `deploy-live-<layer>`, so a second start
attaches to a running one, and carries the commit in its memo
(`commit`). That memo is how the poll knows what the live app runs: the
commit of the layer's last live deploy that completed. The people of the
creator client's project in holos-run/distro open it as they open the
layer's other members. The layer's retire cancels a running live deploy,
then destroys the live app first, then the layer's own apps; the live app
is the client's, so it keeps no layer from being retired.

While `<layer>-live` exists, machines-api keeps the layer's background
running, its 3 CPUs among them: the live app is a member of a kind that
does not serve, as a preview is, and the background does its indexing.
Marina is sized for a layer, two previews and the live app awake at once,
about 11 of its 12 gVisor CPUs.

Deploy it by hand, as the starter:

```sh
go run ./cmd/previews deploy-live --layer onyx-6fb7 --commit <fork sha> --wait
```

A start for the commit of a running live deploy attaches to it; a start
for another commit while one runs is refused, naming the commit it runs.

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
3. Reads the layer `onyx-<first four>`. A layer of that name that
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
5. When the head's layer is ready, so no build starts, reads the layer's
   last live deploy, `deploy-live-<layer>`, and starts `DeployLive` at the
   head unless:
   - a retire, a build or a live deploy of the layer is running, so a live
     deploy never runs beside a build of its layer;
   - the last live deploy completed for the head and the live app exists;
   - a person terminated or cancelled the last live deploy: it stays
     stopped, unless it was for an older commit;
   - the last live deploy failed for the head less than 20 minutes ago
     (`PollInput.RetryLiveFailedAfter`): a live deploy is one app's, so it
     is retried far sooner than a build.

   So a head that moves and keeps its schema moves the live app in place
   of a build, and a ready layer with no live app, such as one built
   before the live app existed, gets one at the next poll. A live app
   whose last deploy is older than the namespace's 3 days of retention is
   deployed again at the head, which changes nothing when it already runs
   that image.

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
go run ./cmd/previews retire-layer onyx-6fb7 --wait
```

`RetireLayer` refuses a layer that previews still use, naming them, and
destroys nothing then. Otherwise it closes the layer to joins, reads it again
(a preview that joined in between stops the retire and reopens the layer),
cancels the layer's live deploy, `deploy-live-<layer>`, if one runs, and
waits for it to end, so that no deploy past its ready check makes the live
app after the retire has read the layer. It reads the layer again, destroys
the live app, then the three layer apps, reads the layer once more for an
app made meanwhile, and destroys the record. machines-api refuses the
record's destroy while it has members, too. Last, it destroys the layer's
managed Postgres (`DELETE /v1/postgres/<id>`, for each of the name) and
Valkey (`deleteAddOn`), once nothing reads their Secrets. A service that is
gone already counts as destroyed: a 404 for the Postgres, and, for the
Valkey, whose destroy machines-api answers with an error for a name it no
longer finds, its absence from `ListAddOns`. A retire run for a layer that
is gone destroys its services too, so a retire that failed after the
record's destroy, run again, leaves none; a layer of the first kind has
none to destroy. While the layer's build runs, which makes the services
before the layer's record, the retire destroys no service and fails with
`LayerBuildRunning`: cancel the build, or wait for it, and retire again.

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
- **The worker never reads the layer's database password.** It calls
  neither a Postgres user's `credentials` nor an attach, and selects no
  field that carries a password. The layer's graph moves the services'
  credentials into its set secrets in the cluster, and the background, as
  `fly-user` through the owner set secrets, runs the migrations. Its
  GraphQL queries select no add-on field that carries a password
  (`publicUrl`, `privateUrl`, `password`), and machines-api leaves those
  out of an answer that does not select them.
- **Retire is triggered by a poll**, every 2 minutes with a 10-minute
  grace, not by machines-api calling the worker.
- **The schema poll reads the fork's default branch, not `main`.** The fork
  has no `main` to poll: its default is `holos`, which carries the fork's
  commits on upstream's.
- **The schema poll retires nothing.** Each ready layer's watch retires it;
  the poll only starts a watch that is missing.
- **The poll also deploys a live app that is missing or behind.** Beside
  a head whose schema stayed, the poll deploys the head's ready layer's
  live app when it has none or its last live deploy was for another
  commit, so the live app of a layer built before it existed appears at
  the next poll, with no one starting a workflow.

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
