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
	"path"
	"strings"
)

// VersionsDir is the fork's alembic versions directory.
const VersionsDir = "backend/alembic/versions"

// ErrRateLimited is GitHub's refusal of an anonymous call over its limit,
// 60 an hour for an address.
var ErrRateLimited = errors.New("GitHub's rate limit for anonymous calls is spent")

// maxVersions bounds the migration files read from a tarball, and
// maxVersionBytes their total size: the fork's 560 files are 1.3 MB.
const (
	maxVersions     = 10000
	maxVersionBytes = 8 << 20
)

// getAPI is getJSON that tells a spent rate limit from other refusals.
func (s *Source) getAPI(ctx context.Context, u string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := s.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
		return json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out)
	case resp.StatusCode == http.StatusTooManyRequests, resp.StatusCode == http.StatusForbidden:
		// The primary limit (X-RateLimit-Remaining 0) or a secondary one
		// (Retry-After, or neither header): GitHub answers a public
		// repository's reads with 403 for nothing else.
		return fmt.Errorf("GET %s: %w (answered %d; X-RateLimit-Reset %q, Retry-After %q)", u, ErrRateLimited,
			resp.StatusCode, resp.Header.Get("X-RateLimit-Reset"), resp.Header.Get("Retry-After"))
	}
	return fmt.Errorf("GET %s: GitHub answered %d", u, resp.StatusCode)
}

// Tip returns the fork's default branch and the commit at its head. The
// fork has no main: its default is the dated holos-* branch of its last
// sync with upstream, which a sync moves. Two anonymous calls.
func (s *Source) Tip(ctx context.Context) (branch, commit string, err error) {
	var repo struct {
		DefaultBranch string `json:"default_branch"`
	}
	if err := s.getAPI(ctx, s.api()+"/repos/"+s.Repository, &repo); err != nil {
		return "", "", fmt.Errorf("reading %s: %w", s.Repository, err)
	}
	if repo.DefaultBranch == "" {
		return "", "", fmt.Errorf("reading %s: no default branch", s.Repository)
	}
	var b struct {
		Commit struct {
			SHA string `json:"sha"`
		} `json:"commit"`
	}
	if err := s.getAPI(ctx, s.api()+"/repos/"+s.Repository+"/branches/"+url.PathEscape(repo.DefaultBranch), &b); err != nil {
		return "", "", fmt.Errorf("reading %s's branch %s: %w", s.Repository, repo.DefaultBranch, err)
	}
	if !commitRE.MatchString(b.Commit.SHA) {
		return "", "", fmt.Errorf("reading %s's branch %s: %q is not a commit", s.Repository, repo.DefaultBranch, b.Commit.SHA)
	}
	return repo.DefaultBranch, b.Commit.SHA, nil
}

// AlembicVersions returns the text of each file in the fork's
// backend/alembic/versions/ at commit, by file name. It reads the commit's
// tarball from codeload.github.com, which counts against no API limit, in
// memory: nothing is written to disk. The whole tarball is read, so no
// file is missed whatever order the entries come in.
func (s *Source) AlembicVersions(ctx context.Context, commit string) (map[string]string, error) {
	if !commitRE.MatchString(commit) {
		return nil, fmt.Errorf("%q is not a full commit SHA", commit)
	}
	base := s.BaseURL
	if base == "" {
		base = "https://codeload.github.com"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/"+s.Repository+"/tar.gz/"+commit, nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.client().Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetching %s at %s: %w", s.Repository, commit, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetching %s at %s: GitHub answered %d", s.Repository, commit, resp.StatusCode)
	}
	out, err := readVersions(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("fetching %s at %s: %w", s.Repository, commit, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("fetching %s at %s: no %s/", s.Repository, commit, VersionsDir)
	}
	return out, nil
}

// readVersions reads the regular .py files directly in VersionsDir of a
// GitHub tarball, under its one top directory.
func readVersions(r io.Reader) (map[string]string, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, err
	}
	tr := tar.NewReader(gz)
	out := map[string]string{}
	var total int64
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		i := strings.IndexByte(h.Name, '/')
		if i < 0 || h.Typeflag != tar.TypeReg {
			continue
		}
		rel := h.Name[i+1:]
		if path.Dir(rel) != VersionsDir || path.Ext(rel) != ".py" {
			continue
		}
		if h.Size > MaxFile {
			return nil, fmt.Errorf("file %s is %d bytes, over %d", rel, h.Size, MaxFile)
		}
		if len(out) >= maxVersions {
			return nil, fmt.Errorf("more than %d files in %s", maxVersions, VersionsDir)
		}
		if total += h.Size; total > maxVersionBytes {
			return nil, fmt.Errorf("the files in %s are over %d bytes", VersionsDir, maxVersionBytes)
		}
		b, err := io.ReadAll(io.LimitReader(tr, MaxFile))
		if err != nil {
			return nil, err
		}
		out[path.Base(rel)] = string(b)
	}
}
