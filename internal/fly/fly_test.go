package fly

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const commit = "072354250d0000000000000000000000000000aa"

func tarball(t *testing.T, entries []tar.Header, bodies map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, h := range entries {
		h := h
		body := bodies[h.Name]
		h.Size = int64(len(body))
		if h.Typeflag != tar.TypeReg {
			h.Size = 0
		}
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = tw.Write([]byte(body))
		}
	}
	_ = tw.Close()
	_ = gz.Close()
	return buf.Bytes()
}

func TestSourceFetchKeepsOnlyDeployFiles(t *testing.T) {
	top := "onyx-foss-" + commit + "/"
	body := tarball(t, []tar.Header{
		{Name: top, Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: top + "deployment/fly/layer-rustfs/fly.toml", Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: top + "deployment/fly/compose.layer-background.yaml", Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: top + "backend/compose.layer-background.yaml", Typeflag: tar.TypeSymlink, Linkname: "../deployment/fly/compose.layer-background.yaml"},
		{Name: top + "backend/onyx/main.py", Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: top + "README.md", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{
		top + "deployment/fly/layer-rustfs/fly.toml":         "primary_region = 'mar'\n",
		top + "deployment/fly/compose.layer-background.yaml": "services: {}\n",
		top + "backend/onyx/main.py":                         "print()\n",
		top + "README.md":                                    "x\n",
	})
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.URL.Path != "/holos-run/onyx-foss/tar.gz/"+commit {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	s := &Source{Repository: "holos-run/onyx-foss", Dir: t.TempDir(), BaseURL: srv.URL}
	root, err := s.Fetch(context.Background(), commit)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(root, "backend", "compose.layer-background.yaml"))
	if err != nil || string(b) != "services: {}\n" {
		t.Fatalf("symlinked compose: %q %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(root, "backend", "onyx", "main.py")); !os.IsNotExist(err) {
		t.Fatalf("backend source must not be written: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "README.md")); !os.IsNotExist(err) {
		t.Fatalf("README must not be written: %v", err)
	}
	if _, err := s.Fetch(context.Background(), commit); err != nil || hits != 1 {
		t.Fatalf("a second fetch must reuse the first: %v, %d hits", err, hits)
	}
	if _, err := s.Fetch(context.Background(), "main"); err == nil {
		t.Fatal("a branch name must be refused")
	}
}

func TestSourceRefusesEscapingSymlink(t *testing.T) {
	top := "onyx-foss-" + commit + "/"
	body := tarball(t, []tar.Header{
		{Name: top + "deployment/fly/evil", Typeflag: tar.TypeSymlink, Linkname: "../../../etc/passwd"},
	}, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) }))
	defer srv.Close()
	s := &Source{Repository: "holos-run/onyx-foss", Dir: t.TempDir(), BaseURL: srv.URL}
	if _, err := s.Fetch(context.Background(), commit); err == nil || !strings.Contains(err.Error(), "outside") {
		t.Fatalf("want a refusal, got %v", err)
	}
}

func TestDeployArgs(t *testing.T) {
	d := Deploy{App: "onyx-6fb7-background", Dir: "backend", Config: "../deployment/fly/fly.layer-background.toml",
		Image: "ghcr.io/holos-run/onyx-backend:sha-x@sha256:y", Env: map[string]string{"B": "2", "A": "1"}}
	got := d.Args()
	want := []string{"deploy", "--app", "onyx-6fb7-background", "--ha=false", "--image", "ghcr.io/holos-run/onyx-backend:sha-x@sha256:y",
		"--now", "--wait-timeout", "15m", "--config", "../deployment/fly/fly.layer-background.toml", "--env", "A=1", "--env", "B=2"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q", got)
	}
}

func TestRunnerRunsAndRedacts(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fly")
	script := "#!/bin/sh\necho \"pwd=$(pwd) org=$FLY_ORG token=$FLY_API_TOKEN args=$*\"\nsleep 0.2\n[ \"$3\" = ok ] || { echo 'Error: the image is still being copied'; exit 1; }\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	_ = os.MkdirAll(filepath.Join(root, "backend"), 0o755)
	r := &Runner{Binary: bin, BaseURL: "https://m", Org: "marina", Home: t.TempDir(), CAFile: "/ca"}
	beats := 0
	out, err := r.Run(context.Background(), root, Deploy{App: "ok", Dir: "backend", Image: "i"}, "secret-token", func() { beats++ }, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "secret-token") || !strings.Contains(out, "token=[token]") || !strings.Contains(out, "org=marina") || !strings.Contains(out, "/backend") {
		t.Fatalf("output %q", out)
	}
	if beats == 0 {
		t.Fatal("want heartbeats while fly runs")
	}
	_, err = r.Run(context.Background(), root, Deploy{App: "copying", Dir: "backend", Image: "i"}, "secret-token", nil, time.Second)
	if err == nil || !strings.Contains(err.Error(), "still being copied") || strings.Contains(err.Error(), "secret-token") {
		t.Fatalf("want the refusal in the error, got %v", err)
	}
}

func fetchTar(t *testing.T, entries []tar.Header, bodies map[string]string) error {
	t.Helper()
	body := tarball(t, entries, bodies)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) }))
	defer srv.Close()
	dir := t.TempDir()
	s := &Source{Repository: "holos-run/onyx-foss", Dir: filepath.Join(dir, "src"), BaseURL: srv.URL}
	_, err := s.Fetch(context.Background(), commit)
	// Nothing lands outside the source directory, whatever happened.
	ents, _ := os.ReadDir(dir)
	if len(ents) > 1 {
		t.Fatalf("wrote outside the source directory: %v", ents)
	}
	return err
}

func TestSourceRefusesASymlinkChain(t *testing.T) {
	top := "onyx-foss-" + commit + "/"
	// A link to a directory inside the tree, then a link below it whose
	// lexical target looks local but, through the first link, leaves it.
	err := fetchTar(t, []tar.Header{
		{Name: top + "deployment/fly/d", Typeflag: tar.TypeSymlink, Linkname: "../../backend"},
		{Name: top + "deployment/fly/d/evil", Typeflag: tar.TypeSymlink, Linkname: "../../.."},
		{Name: top + "deployment/fly/d/evil/pwned", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{top + "deployment/fly/d/evil/pwned": "x"})
	if err == nil || !strings.Contains(err.Error(), "below a symlink") {
		t.Fatalf("want a refusal, got %v", err)
	}
	// A file written through a link to a directory is refused too.
	err = fetchTar(t, []tar.Header{
		{Name: top + "deployment/fly/d", Typeflag: tar.TypeSymlink, Linkname: "layer-rustfs"},
		{Name: top + "deployment/fly/d/fly.toml", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{top + "deployment/fly/d/fly.toml": "x"})
	if err == nil || !strings.Contains(err.Error(), "below a symlink") {
		t.Fatalf("want a refusal, got %v", err)
	}
	// A dot-dot entry name is refused, not skipped into place.
	err = fetchTar(t, []tar.Header{
		{Name: top + "deployment/fly/../../../escape", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{top + "deployment/fly/../../../escape": "x"})
	if err == nil {
		t.Fatal("want a refusal of a dot-dot entry")
	}
}

func TestSourceRefusesAnOversizedFile(t *testing.T) {
	top := "onyx-foss-" + commit + "/"
	big := strings.Repeat("x", MaxFile+1)
	err := fetchTar(t, []tar.Header{
		{Name: top + "deployment/fly/fly.toml", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{top + "deployment/fly/fly.toml": big})
	if err == nil || !strings.Contains(err.Error(), "over the") {
		t.Fatalf("want a refusal, got %v", err)
	}
}

func TestSourceVerify(t *testing.T) {
	other := strings.Repeat("b", 40)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/repos/holos-run/onyx-foss/branches":
			_, _ = w.Write([]byte(`[{"name":"main"},{"name":"holos-2026-12-04"},{"name":"layer-workflow"}]`))
		case r.URL.Path == "/repos/holos-run/onyx-foss/compare/holos-2026-12-04..."+commit:
			_, _ = w.Write([]byte(`{"status":"behind"}`))
		case r.URL.Path == "/repos/holos-run/onyx-foss/compare/holos-2026-12-04..."+other:
			_, _ = w.Write([]byte(`{"status":"diverged"}`))
		case strings.Contains(r.URL.Path, "/compare/main") || strings.Contains(r.URL.Path, "/compare/layer-workflow"):
			t.Errorf("compared an unprotected branch: %s", r.URL.Path)
			_, _ = w.Write([]byte(`{"status":"behind"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	s := &Source{Repository: "holos-run/onyx-foss", APIURL: srv.URL}
	if b, err := s.Verify(context.Background(), commit); err != nil || b != "holos-2026-12-04" {
		t.Fatalf("got %q %v", b, err)
	}
	if _, err := s.Verify(context.Background(), other); !errors.Is(err, ErrNotOnBranch) {
		t.Fatalf("want ErrNotOnBranch, got %v", err)
	}
}

// The fork's default branch, holos, is protected as the holos-* branches
// are; a branch that only starts with holos is not.
func TestSourceVerifyDefaultBranch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/repos/holos-run/onyx-foss/branches":
			_, _ = w.Write([]byte(`[{"name":"holos"},{"name":"holosx"},{"name":"main"}]`))
		case r.URL.Path == "/repos/holos-run/onyx-foss/compare/holos..."+commit:
			_, _ = w.Write([]byte(`{"status":"identical"}`))
		case strings.Contains(r.URL.Path, "/compare/holosx") || strings.Contains(r.URL.Path, "/compare/main"):
			t.Errorf("compared an unprotected branch: %s", r.URL.Path)
			_, _ = w.Write([]byte(`{"status":"behind"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	s := &Source{Repository: "holos-run/onyx-foss", APIURL: srv.URL}
	if b, err := s.Verify(context.Background(), commit); err != nil || b != "holos" {
		t.Fatalf("got %q %v", b, err)
	}
}

func TestProtected(t *testing.T) {
	for name, want := range map[string]bool{
		"holos": true, "holos-2026-12-04": true, "holos-": true,
		"holosx": false, "main": false, "hol": false, "layer-workflow": false,
	} {
		if got := protected(name, "holos-"); got != want {
			t.Errorf("protected(%q) = %v, want %v", name, got, want)
		}
	}
}
