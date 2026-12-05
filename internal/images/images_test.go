package images

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func TestResolve(t *testing.T) {
	digest := "sha256:" + strings.Repeat("ab", 32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/token":
			if r.URL.Query().Get("scope") != "repository:holos-run/onyx-backend:pull" {
				t.Errorf("scope %q", r.URL.Query().Get("scope"))
			}
			_, _ = w.Write([]byte(`{"token":"anon"}`))
		case r.URL.Path == "/v2/holos-run/onyx-backend/manifests/sha-abc":
			if r.Header.Get("Authorization") != "Bearer anon" || r.Method != http.MethodHead {
				t.Errorf("manifest request %s %q", r.Method, r.Header.Get("Authorization"))
			}
			w.Header().Set("Docker-Content-Digest", digest)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	r := &Resolver{Registry: "ghcr.io", Namespace: "holos-run", BaseURL: srv.URL}
	got, err := r.Resolve(context.Background(), Backend, Tag("abc"))
	if err != nil || got != digest {
		t.Fatalf("got %q %v", got, err)
	}
	if ref := r.Ref(Backend, Tag("abc"), got); ref != "ghcr.io/holos-run/onyx-backend:sha-abc@"+digest {
		t.Fatalf("ref %s", ref)
	}
	if _, err := r.Resolve(context.Background(), Backend, Tag("def")); !errors.Is(err, ErrNotBuilt) {
		t.Fatalf("want ErrNotBuilt, got %v", err)
	}
}

func TestMirrorCopiesTheAmd64ImageIntoTheAppRepository(t *testing.T) {
	// The source: an index with an amd64 image, on one registry; the front,
	// which wants basic auth x:<token>, on another.
	src := httptest.NewServer(registry.New())
	defer src.Close()
	var sawAuth atomic.Bool
	front := registry.New()
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); ok && u == "x" && p == "tok" {
			sawAuth.Store(true)
			front.ServeHTTP(w, r)
			return
		}
		w.Header().Set("WWW-Authenticate", `Basic realm="machines-api"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer dst.Close()
	srcHost := strings.TrimPrefix(src.URL, "http://")
	dstHost := strings.TrimPrefix(dst.URL, "http://")
	img, err := random.Image(1024, 2)
	if err != nil {
		t.Fatal(err)
	}
	img = mutate.ConfigMediaType(img, types.OCIConfigJSON)
	cf, _ := img.ConfigFile()
	cf.OS, cf.Architecture = "linux", "amd64"
	img, _ = mutate.ConfigFile(img, cf)
	idx := mutate.AppendManifests(empty.Index, mutate.IndexAddendum{Add: img, Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: "amd64"}}})
	srcTag, _ := name.NewTag(srcHost + "/holos-run/onyx-backend:sha-abc")
	if err := remote.WriteIndex(srcTag, idx); err != nil {
		t.Fatal(err)
	}
	m := &Mirror{Front: dstHost, FrontTransport: http.DefaultTransport}
	got, digest, err := m.Copy(context.Background(), "onyx-layer-6fb7-background", srcHost+"/holos-run/onyx-backend:sha-abc", "tok", nil)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := img.Digest()
	if got != dstHost+"/onyx-layer-6fb7-background:sha-abc" || digest != want.String() || !sawAuth.Load() {
		t.Fatalf("got %s %s auth %v", got, digest, sawAuth.Load())
	}
	ref, _ := name.ParseReference(got)
	if _, err := remote.Image(ref, remote.WithAuth(&authn.Basic{Username: "x", Password: "tok"})); err != nil {
		t.Fatalf("the image is not in the app's repository: %v", err)
	}
}
