package fly

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSourceTip(t *testing.T) {
	var calls int
	limited, secondary := false, false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if limited {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", "1765000000")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if secondary {
			w.Header().Set("X-RateLimit-Remaining", "42")
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.URL.Path {
		case "/repos/holos-run/onyx-foss":
			_, _ = w.Write([]byte(`{"default_branch":"holos-2026-12-04"}`))
		case "/repos/holos-run/onyx-foss/branches/holos-2026-12-04":
			_, _ = w.Write([]byte(`{"name":"holos-2026-12-04","commit":{"sha":"` + commit + `"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	s := &Source{Repository: "holos-run/onyx-foss", APIURL: srv.URL}
	b, c, err := s.Tip(context.Background())
	if err != nil || b != "holos-2026-12-04" || c != commit {
		t.Fatalf("got %q %q %v", b, c, err)
	}
	if calls != 2 {
		t.Fatalf("%d calls, want 2", calls)
	}
	limited = true
	if _, _, err := s.Tip(context.Background()); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want ErrRateLimited, got %v", err)
	}
	limited, secondary = false, true
	if _, _, err := s.Tip(context.Background()); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("secondary limit: want ErrRateLimited, got %v", err)
	}
}

func TestReadVersionsCapsTheTotal(t *testing.T) {
	top := "onyx-foss-" + commit + "/"
	var hs []tar.Header
	bodies := map[string]string{}
	big := strings.Repeat("#", MaxFile)
	for i := range 9 {
		n := fmt.Sprintf("%sbackend/alembic/versions/%02d.py", top, i)
		hs = append(hs, tar.Header{Name: n, Typeflag: tar.TypeReg, Mode: 0o644})
		bodies[n] = big
	}
	_, err := readVersions(bytes.NewReader(tarball(t, hs, bodies)))
	if err == nil || !strings.Contains(err.Error(), "over") {
		t.Fatalf("want the total refused, got %v", err)
	}
}

func TestSourceAlembicVersions(t *testing.T) {
	top := "onyx-foss-" + commit + "/"
	body := tarball(t, []tar.Header{
		{Name: top, Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: top + "backend/alembic/env.py", Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: top + "backend/alembic/versions/", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: top + "backend/alembic/versions/6fb778103ec0_x.py", Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: top + "backend/alembic/versions/README", Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: top + "backend/alembic/versions/sub/nested.py", Typeflag: tar.TypeReg, Mode: 0o644},
		{Name: top + "backend/alembic/versions/link.py", Typeflag: tar.TypeSymlink, Linkname: "6fb778103ec0_x.py"},
		{Name: top + "web/README.md", Typeflag: tar.TypeReg, Mode: 0o644},
	}, map[string]string{
		top + "backend/alembic/env.py":                     "x",
		top + "backend/alembic/versions/6fb778103ec0_x.py": "revision = \"6fb778103ec0\"\n",
		top + "backend/alembic/versions/README":            "x",
		top + "backend/alembic/versions/sub/nested.py":     "x",
		top + "web/README.md":                              "x",
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/holos-run/onyx-foss/tar.gz/"+commit {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	s := &Source{Repository: "holos-run/onyx-foss", BaseURL: srv.URL}
	files, err := s.AlembicVersions(context.Background(), commit)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files["6fb778103ec0_x.py"] != "revision = \"6fb778103ec0\"\n" {
		t.Fatalf("got %v", files)
	}
}
