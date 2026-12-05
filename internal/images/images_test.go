package images

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
