// Package fly runs the holos-run fork of fly for the layer workflows, as
// previews-worker, the way the layer's apps were deployed by hand in the
// persistence-layer proof (Preview_Environments,
// the-persistence-layer-and-onyx-preview-kinds): from the fork's deploy
// files at the layer's commit, one Machine each (--ha=false). The worker
// has no Docker, so it never builds: it deploys the images the fork's
// workflow built for the commit with --image, which fly puts in place of
// the compose service that builds.
package fly

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Deploy is one fly deploy.
type Deploy struct {
	App string
	// Dir is where fly runs, relative to the fork's root, such as
	// deployment/fly/layer-rustfs or backend.
	Dir string
	// Config is --config, relative to Dir, or "" for Dir's fly.toml.
	Config string
	// Image is --image, pinned by digest.
	Image string
	// Env is fly deploy's --env, added to the toml's [env].
	Env map[string]string
}

// Args are fly's arguments for d. The wait timeout counts the image pull and
// the app's wakeup probe: the layer's OpenSearch pulls about 1.2 GB and its
// probe may take 480 s (its fly.toml grace_period). It stays under the
// deploying activity's 20-minute StartToCloseTimeout.
func (d Deploy) Args() []string {
	args := []string{"deploy", "--app", d.App, "--ha=false", "--image", d.Image, "--now", "--wait-timeout", "15m"}
	if d.Config != "" {
		args = append(args, "--config", d.Config)
	}
	keys := make([]string, 0, len(d.Env))
	for k := range d.Env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		args = append(args, "--env", k+"="+d.Env[k])
	}
	return args
}

// Runner runs the fly binary against machines-api.
type Runner struct {
	// Binary is the holos-run fly.
	Binary string
	// BaseURL is machines-api, for FLY_API_BASE_URL, FLY_FLAPS_BASE_URL
	// and FLY_UIEX_BASE_URL.
	BaseURL string
	// RegistryHost is FLY_REGISTRY_HOST, machines-api's host.
	RegistryHost string
	// AppDomain is FLY_APP_DOMAIN, such as app.marina.bank.internal.
	AppDomain string
	// Org is FLY_ORG.
	Org string
	// CAFile is the root machines-api's address is served under, for
	// SSL_CERT_FILE.
	CAFile string
	// Home holds fly's config and state, one directory per run.
	Home string
}

// Env is the environment of a fly run with token, as `kubectl machines
// env` sets it for a person, with no tracing, metrics or update checks.
func (r *Runner) Env(token, home string) []string {
	return []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"HOME=" + home,
		"FLY_CONFIG_DIR=" + filepath.Join(home, ".fly"),
		"FLY_API_TOKEN=" + token,
		"FLY_API_BASE_URL=" + r.BaseURL,
		"FLY_FLAPS_BASE_URL=" + r.BaseURL,
		"FLY_UIEX_BASE_URL=" + r.BaseURL,
		"FLY_REGISTRY_HOST=" + r.RegistryHost,
		"FLY_APP_DOMAIN=" + r.AppDomain,
		"FLY_ORG=" + r.Org,
		"FLY_SEND_METRICS=0",
		"FLY_NO_UPDATE_CHECK=1",
		"FLY_NO_INCIDENTS_CHECK=1",
		"FLY_TRACE_COLLECTOR_URL=127.0.0.1",
		"OTEL_TRACES_SAMPLER=always_off",
		"SSL_CERT_FILE=" + r.CAFile,
		"NO_COLOR=1",
		"LOG_LEVEL=info",
	}
}

// Tail is how much of fly's output an error keeps.
const Tail = 4096

// Run runs d from root, the fork's tree, with token, calling beat every
// interval while fly runs so the activity heartbeats. Its error holds the
// tail of fly's output, which says why a deploy was refused, such as an
// image still copying.
func (r *Runner) Run(ctx context.Context, root string, d Deploy, token string, beat func(), interval time.Duration) (string, error) {
	home, err := os.MkdirTemp(r.Home, "fly-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(home)
	cmd := exec.CommandContext(ctx, r.Binary, d.Args()...)
	cmd.Dir = filepath.Join(root, filepath.FromSlash(d.Dir))
	cmd.Env = r.Env(token, home)
	cmd.WaitDelay = 10 * time.Second
	var out tailBuffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		return "", err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case err := <-done:
			text := redact(out.String(), token)
			if err != nil {
				return text, fmt.Errorf("fly deploy of %s failed: %w: %s", d.App, err, lastLines(text, Tail))
			}
			return text, nil
		case <-t.C:
			if beat != nil {
				beat()
			}
		}
	}
}

// tailBuffer keeps the last 64 KiB written to it.
type tailBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Write(p)
	if over := b.buf.Len() - 64<<10; over > 0 {
		b.buf.Next(over)
	}
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

var _ io.Writer = (*tailBuffer)(nil)

func lastLines(s string, max int) string {
	if len(s) <= max {
		return s
	}
	s = s[len(s)-max:]
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[i+1:]
	}
	return s
}

// redact keeps the token out of anything that reaches Temporal's history.
func redact(s, token string) string {
	if token == "" {
		return s
	}
	return strings.ReplaceAll(s, token, "[token]")
}
