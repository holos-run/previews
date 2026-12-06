// Command worker is the layer workflows' Temporal worker. It runs in the
// claim previews on shipyard, the cluster that runs Temporal, as a
// WorkerDeployment the platform renders (holos-run/distro), and polls the
// task queue "previews" of the claim's Temporal namespace, previews.
//
// It calls machines-api on marina as the creator client previews-worker,
// with a token it mints from the client's secret in shipyard's realm, and
// runs the holos-run fly bundled in its image for deploys.
//
// Its configuration is the environment. temporal-worker-controller sets
// TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE, TEMPORAL_DEPLOYMENT_NAME,
// TEMPORAL_WORKER_BUILD_ID and TEMPORAL_TLS_SERVER_CA_CERT_PATH, and mounts
// the token at /etc/temporal/tls-ca/token, which is read for every call
// (never TEMPORAL_API_KEY, which goes stale in 15 minutes). The PREVIEWS_*
// variables, below with their defaults, say where machines-api and the
// realm are. PREVIEWS_POLL_INTERVAL (default 10m, or off) is how often the
// Schedule poll-schema, which the worker creates or updates at start,
// polls the fork for a new alembic head.
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"time"

	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"

	"github.com/holos-run/previews/internal/fly"
	"github.com/holos-run/previews/internal/images"
	"github.com/holos-run/previews/internal/layer"
	"github.com/holos-run/previews/internal/machines"
	"github.com/holos-run/previews/internal/oidc"
	"github.com/holos-run/previews/internal/temporalx"
)

func env(key, def string) string { return cmp.Or(os.Getenv(key), def) }

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

// httpClient trusts caFile alone, for a host on a private root.
func httpClient(caFile string) (*http.Client, error) {
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no PEM certificates", caFile)
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return &http.Client{Transport: t, Timeout: 5 * time.Minute}, nil
}

// pollInterval reads PREVIEWS_POLL_INTERVAL: a duration of at least a
// minute, or off (or 0), which pauses the Schedule.
func pollInterval(v string) (time.Duration, error) {
	if v == "off" || v == "0" {
		return 0, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < time.Minute {
		return 0, fmt.Errorf("PREVIEWS_POLL_INTERVAL %q must be a duration of at least 1m, or off", v)
	}
	return d, nil
}

// waitCurrent returns once build is the deployment's current version, so a
// version not yet promoted, which may never be, does not point the
// Schedule at a workflow the current version does not know, nor a version
// being rolled back from undo the rollback's Schedule.
func waitCurrent(log *slog.Logger, h client.WorkerDeploymentHandle, build string) {
	for i := 0; ; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		d, err := h.Describe(ctx, client.WorkerDeploymentDescribeOptions{})
		cancel()
		cur := d.Info.RoutingConfig.CurrentVersion
		switch {
		case err != nil:
			log.Error("reading the worker deployment", "error", err)
		case cur != nil && cur.BuildID == build:
			log.Info("this version is current", "build", build)
			return
		case i%10 == 0:
			log.Info("this version is not current yet; the schedule waits", "build", build)
		}
		time.Sleep(30 * time.Second)
	}
}

// ensureSchedule makes the Schedule poll-schema, trying again until it
// succeeds: a new worker's first token may carry no roles yet, and the
// worker serves builds and retires meanwhile.
func ensureSchedule(log *slog.Logger, sc client.ScheduleClient, every time.Duration) {
	for wait := 10 * time.Second; ; wait = min(2*wait, 5*time.Minute) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		what, err := layer.EnsureSchedule(ctx, sc, every)
		cancel()
		if err == nil {
			log.Info("schedule", "id", layer.PollScheduleID, "every", every.String(), "result", what)
			return
		}
		log.Error("schedule not ensured; trying again", "id", layer.PollScheduleID, "error", err, "in", wait.String())
		time.Sleep(wait)
	}
}

func run(log *slog.Logger) error {
	temporalCA := cmp.Or(os.Getenv("TEMPORAL_CA_FILE"), os.Getenv("TEMPORAL_TLS_SERVER_CA_CERT_PATH"), "/etc/temporal/tls-ca/ca.crt")
	machinesURL := env("PREVIEWS_MACHINES_API", "https://machines-api.marina.bank.internal")
	machinesCA := env("PREVIEWS_MACHINES_CA_FILE", "/etc/previews/marina-ca/ca.crt")
	// The realm is shipyard's, under the same private root as Temporal.
	realmCA := env("PREVIEWS_REALM_CA_FILE", temporalCA)

	realmHTTP, err := httpClient(realmCA)
	if err != nil {
		return fmt.Errorf("the realm's root: %w", err)
	}
	machinesHTTP, err := httpClient(machinesCA)
	if err != nil {
		return fmt.Errorf("machines-api's root: %w", err)
	}
	tokens := &oidc.Source{
		TokenURL:   env("PREVIEWS_TOKEN_URL", "https://keycloak.shipyard.bank.internal/realms/default/protocol/openid-connect/token"),
		ClientID:   env("PREVIEWS_CLIENT_ID", "previews-worker"),
		SecretFile: env("PREVIEWS_CLIENT_SECRET_FILE", "/etc/previews/oidc/client-secret"),
		HTTP:       realmHTTP,
	}
	u, err := url.Parse(machinesURL)
	if err != nil {
		return err
	}
	org := env("PREVIEWS_ORG", "marina")
	work := env("PREVIEWS_WORK_DIR", "/tmp/previews")
	if err := os.MkdirAll(work, 0o755); err != nil {
		return err
	}
	public := &http.Client{Timeout: 5 * time.Minute, Transport: http.DefaultTransport}
	fork := &fly.Source{Repository: env("PREVIEWS_FORK", "holos-run/onyx-foss"), Dir: work + "/src", HTTP: public}
	every, err := pollInterval(env("PREVIEWS_POLL_INTERVAL", "10m"))
	if err != nil {
		return err
	}
	acts := &layer.Activities{
		Machines: &machines.Client{BaseURL: machinesURL, Org: org, HTTP: machinesHTTP, Tokens: tokens},
		Images:   &images.Resolver{Registry: env("PREVIEWS_IMAGE_REGISTRY", "ghcr.io"), Namespace: env("PREVIEWS_IMAGE_NAMESPACE", "holos-run"), HTTP: public},
		Source:   fork,
		Fork:     fork,
		Heads:    &layer.HeadCache{},
		Fly: &fly.Runner{
			Binary:       env("PREVIEWS_FLY", "/usr/local/bin/fly"),
			BaseURL:      machinesURL,
			RegistryHost: u.Host,
			AppDomain:    env("PREVIEWS_APP_DOMAIN", "app."+org+".bank.internal"),
			Org:          org,
			CAFile:       machinesCA,
			Home:         work,
		},
		Tokens: tokens,
		Mirror: &images.Mirror{Front: u.Host, FrontTransport: machinesHTTP.Transport, SourceTransport: public.Transport},
	}

	c, err := temporalx.Dial(temporalx.Options{
		Address:   os.Getenv("TEMPORAL_ADDRESS"),
		Namespace: os.Getenv("TEMPORAL_NAMESPACE"),
		CAFile:    temporalCA,
		Token:     temporalx.FileToken(env("TEMPORAL_TOKEN_FILE", "/etc/temporal/tls-ca/token")),
		Logger:    tlog.NewStructuredLogger(log),
	})
	if err != nil {
		return err
	}
	defer c.Close()
	acts.Temporal = c

	var opts worker.Options
	name, build := os.Getenv("TEMPORAL_DEPLOYMENT_NAME"), os.Getenv("TEMPORAL_WORKER_BUILD_ID")
	if name != "" && build != "" {
		opts.DeploymentOptions = worker.DeploymentOptions{
			UseVersioning: true,
			Version:       worker.WorkerDeploymentVersion{DeploymentName: name, BuildID: build},
		}
	}
	// A deploy runs fly for minutes and holds a large process: a few at
	// once are plenty for one layer's three apps.
	opts.MaxConcurrentActivityExecutionSize = 4
	go func() {
		if opts.DeploymentOptions.UseVersioning {
			waitCurrent(log, c.WorkerDeploymentClient().GetHandle(name), build)
		}
		ensureSchedule(log, c.ScheduleClient(), every)
	}()
	w := worker.New(c, layer.TaskQueue, opts)
	layer.Register(w, acts)
	log.Info("worker polling", "task_queue", layer.TaskQueue, "machines_api", machinesURL, "org", org, "versioned", opts.DeploymentOptions.UseVersioning)
	return w.Run(worker.InterruptCh())
}
