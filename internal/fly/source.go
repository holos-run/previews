package fly

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

// Source fetches the fork's deploy files at a commit: deployment/fly/ and
// the compose symlinks in backend/, which fly deploy reads. It needs no git:
// GitHub serves a public repository's commit as a tarball, and only the
// files a deploy reads are written, through an os.Root, so nothing in the
// tarball can write outside the commit's directory.
type Source struct {
	// Repository is owner/name, holos-run/onyx-foss.
	Repository string
	// BranchPrefix names the branches a deployed commit must be on, holos-,
	// with the branch it names without its trailing hyphen, holos, the
	// fork's default branch: the fork's ruleset protects them and requires
	// signed commits, and its images workflow builds only them.
	BranchPrefix string
	// Dir holds one directory per commit.
	Dir  string
	HTTP *http.Client
	// BaseURL overrides https://codeload.github.com, for tests.
	BaseURL string
	// APIURL overrides https://api.github.com, for tests.
	APIURL string

	mu sync.Mutex
}

// MaxFile is the largest file a deploy reads; a larger one is refused.
const MaxFile = 1 << 20

var commitRE = regexp.MustCompile(`^[0-9a-f]{40}$`)

// ErrNotOnBranch is a commit that is on none of the fork's protected
// branches.
var ErrNotOnBranch = errors.New("not on a protected branch")

// protected reports whether a branch is one of the fork's protected
// branches: the default branch named by the prefix without its trailing
// hyphen, holos, or one that starts with the prefix, holos-*, as the fork's
// ruleset names them.
func protected(name, prefix string) bool {
	return name == strings.TrimSuffix(prefix, "-") || strings.HasPrefix(name, prefix)
}

// wanted reports whether a path in the fork, relative to its root, is one
// the deploys read: the deploy files, and backend's compose files and
// Dockerfile, which fly reads from the backend directory.
func wanted(p string) bool {
	switch {
	case strings.HasPrefix(p, "deployment/fly/"):
		return true
	case path.Dir(p) == "backend" && (strings.HasPrefix(path.Base(p), "compose.") || path.Base(p) == "Dockerfile" || path.Base(p) == ".dockerignore"):
		return true
	}
	return false
}

func (s *Source) api() string {
	if s.APIURL != "" {
		return s.APIURL
	}
	return "https://api.github.com"
}

func (s *Source) client() *http.Client {
	if s.HTTP != nil {
		return s.HTTP
	}
	return http.DefaultClient
}

func (s *Source) getJSON(ctx context.Context, u string, out any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := s.client().Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, nil
	}
	return resp.StatusCode, json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out)
}

// Verify returns the protected branch the commit is on, or an error
// wrapping ErrNotOnBranch: a commit the fork's ruleset never saw, such as
// one pushed only to a fork of the fork, is refused. It asks GitHub's API
// anonymously, comparing holos and each holos-* branch with the commit.
func (s *Source) Verify(ctx context.Context, commit string) (string, error) {
	if !commitRE.MatchString(commit) {
		return "", fmt.Errorf("%q is not a full commit SHA", commit)
	}
	prefix := s.BranchPrefix
	if prefix == "" {
		prefix = "holos-"
	}
	var branches []struct {
		Name string `json:"name"`
	}
	code, err := s.getJSON(ctx, s.api()+"/repos/"+s.Repository+"/branches?per_page=100", &branches)
	if err != nil {
		return "", fmt.Errorf("listing %s's branches: %w", s.Repository, err)
	}
	if code != http.StatusOK {
		return "", fmt.Errorf("listing %s's branches: GitHub answered %d", s.Repository, code)
	}
	for _, b := range branches {
		if !protected(b.Name, prefix) {
			continue
		}
		var cmp struct {
			Status string `json:"status"`
		}
		code, err := s.getJSON(ctx, s.api()+"/repos/"+s.Repository+"/compare/"+url.PathEscape(b.Name)+"..."+commit, &cmp)
		if err != nil {
			return "", fmt.Errorf("comparing %s with %s: %w", b.Name, commit, err)
		}
		if code == http.StatusNotFound {
			continue
		}
		if code != http.StatusOK {
			return "", fmt.Errorf("comparing %s with %s: GitHub answered %d", b.Name, commit, code)
		}
		// The commit is in the branch's history when the branch is the
		// same or ahead of it: compared base...commit, "behind" or
		// "identical".
		if cmp.Status == "identical" || cmp.Status == "behind" {
			return b.Name, nil
		}
	}
	return "", fmt.Errorf("commit %s of %s: %w (%s or %s*)", commit, s.Repository, ErrNotOnBranch, strings.TrimSuffix(prefix, "-"), prefix)
}

// Fetch returns the directory that holds the fork at commit, fetching it
// once. A partial fetch is never left in place of a whole one.
func (s *Source) Fetch(ctx context.Context, commit string) (string, error) {
	if !commitRE.MatchString(commit) {
		return "", fmt.Errorf("%q is not a full commit SHA", commit)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dst := filepath.Join(s.Dir, commit)
	if _, err := os.Stat(filepath.Join(dst, ".complete")); err == nil {
		return dst, nil
	}
	if err := os.MkdirAll(s.Dir, 0o755); err != nil {
		return "", err
	}
	tmp, err := os.MkdirTemp(s.Dir, commit+".tmp-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	base := s.BaseURL
	if base == "" {
		base = "https://codeload.github.com"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/"+s.Repository+"/tar.gz/"+commit, nil)
	if err != nil {
		return "", err
	}
	resp, err := s.client().Do(req)
	if err != nil {
		return "", fmt.Errorf("fetching %s at %s: %w", s.Repository, commit, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("fetching %s at %s: GitHub answered %d", s.Repository, commit, resp.StatusCode)
	}
	n, err := extract(resp.Body, tmp)
	if err != nil {
		return "", fmt.Errorf("fetching %s at %s: %w", s.Repository, commit, err)
	}
	if n == 0 {
		return "", fmt.Errorf("fetching %s at %s: the commit has no deployment/fly/", s.Repository, commit)
	}
	if err := os.WriteFile(filepath.Join(tmp, ".complete"), nil, 0o644); err != nil {
		return "", err
	}
	_ = os.RemoveAll(dst)
	if err := os.Rename(tmp, dst); err != nil {
		return "", err
	}
	return dst, nil
}

// extract writes the wanted files of a GitHub tarball, whose entries sit
// under one top directory, <repo>-<sha>/, into dst, through an os.Root. A
// symlink is kept only when its target, read lexically, stays inside the
// tree, and an entry below a symlink is refused, so no chain of links
// leads out; the os.Root refuses any that would. A file over MaxFile is
// refused, not cut short.
func extract(r io.Reader, dst string) (int, error) {
	root, err := os.OpenRoot(dst)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	gz, err := gzip.NewReader(r)
	if err != nil {
		return 0, err
	}
	tr := tar.NewReader(gz)
	links := map[string]bool{}
	underLink := func(rel string) bool {
		for d := path.Dir(rel); d != "." && d != "/"; d = path.Dir(d) {
			if links[d] {
				return true
			}
		}
		return false
	}
	n := 0
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		i := strings.IndexByte(h.Name, '/')
		if i < 0 {
			continue
		}
		rel := strings.TrimSuffix(h.Name[i+1:], "/")
		if rel == "" || rel != path.Clean(rel) || !filepath.IsLocal(rel) {
			if wanted(path.Clean(rel)) || strings.Contains(rel, "..") {
				return n, fmt.Errorf("entry %s is not a clean path in the tree", h.Name)
			}
			continue
		}
		if !wanted(rel) {
			continue
		}
		if underLink(rel) {
			return n, fmt.Errorf("entry %s is below a symlink", rel)
		}
		name := filepath.FromSlash(rel)
		switch h.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(name, 0o755); err != nil {
				return n, err
			}
		case tar.TypeReg:
			if h.Size > MaxFile {
				return n, fmt.Errorf("file %s is %d bytes, over the %d a deploy file may be", rel, h.Size, MaxFile)
			}
			if err := root.MkdirAll(filepath.Dir(name), 0o755); err != nil {
				return n, err
			}
			f, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return n, err
			}
			w, err := io.Copy(f, io.LimitReader(tr, MaxFile+1))
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return n, err
			}
			if w > MaxFile {
				return n, fmt.Errorf("file %s is over the %d bytes a deploy file may be", rel, MaxFile)
			}
			n++
		case tar.TypeSymlink:
			resolved := path.Join(path.Dir(rel), h.Linkname)
			if path.IsAbs(h.Linkname) || !filepath.IsLocal(resolved) {
				return n, fmt.Errorf("symlink %s points outside the tree", rel)
			}
			if err := root.MkdirAll(filepath.Dir(name), 0o755); err != nil {
				return n, err
			}
			_ = root.Remove(name)
			if err := root.Symlink(h.Linkname, name); err != nil {
				return n, err
			}
			links[rel] = true
		}
	}
}
