// Package images finds the digests of the fork's images for a commit. The
// fork's "Holos images" workflow builds them on every push to holos or a
// holos-* branch and tags each sha-<commit> (deployment/fly/README.md in
// holos-run/onyx-foss). The worker deploys them by digest with
// fly deploy --image, since it cannot build an image itself, and
// machines-api copies an image from ghcr.io/holos-run by digest.
package images

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// The layer's images, by the role the workflow deploys them in.
const (
	Backend    = "onyx-backend"
	RustFS     = "onyx-layer-rustfs-nginx"
	OpenSearch = "onyx-layer-opensearch-nginx"
)

// All are the images a layer needs.
var All = []string{RustFS, OpenSearch, Backend}

// ErrNotBuilt is the answer for a tag the registry does not have yet: the
// fork's workflow may still be building it.
var ErrNotBuilt = errors.New("not built yet")

// Resolver resolves tags on an OCI registry that serves anonymous pulls,
// such as ghcr.io for public packages.
type Resolver struct {
	// Registry is the registry's host, ghcr.io.
	Registry string
	// Namespace is the owner, holos-run.
	Namespace string
	HTTP      *http.Client
	// BaseURL overrides https://<Registry>, for tests.
	BaseURL string
}

// Ref is an image pinned by digest: <registry>/<ns>/<name>:<tag>@<digest>.
func (r *Resolver) Ref(name, tag, digest string) string {
	return fmt.Sprintf("%s/%s/%s:%s@%s", r.Registry, r.Namespace, name, tag, digest)
}

// Tag is the fork's tag of a commit's image.
func Tag(commit string) string { return "sha-" + commit }

// Resolve returns the digest of name:tag, or an error wrapping ErrNotBuilt
// when the registry has no such tag.
func (r *Resolver) Resolve(ctx context.Context, name, tag string) (string, error) {
	base := r.BaseURL
	if base == "" {
		base = "https://" + r.Registry
	}
	repo := r.Namespace + "/" + name
	token, err := r.anonymousToken(ctx, base, repo)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, base+"/v2/"+repo+"/manifests/"+url.PathEscape(tag), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", strings.Join([]string{
		"application/vnd.oci.image.index.v1+json",
		"application/vnd.docker.distribution.manifest.list.v2+json",
		"application/vnd.oci.image.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.v2+json",
	}, ", "))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := r.client().Do(req)
	if err != nil {
		return "", fmt.Errorf("%s/%s:%s: %w", r.Registry, repo, tag, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return "", fmt.Errorf("%s/%s:%s: %w", r.Registry, repo, tag, ErrNotBuilt)
	case resp.StatusCode != http.StatusOK:
		return "", fmt.Errorf("%s/%s:%s: the registry answered %d", r.Registry, repo, tag, resp.StatusCode)
	}
	d := resp.Header.Get("Docker-Content-Digest")
	if !strings.HasPrefix(d, "sha256:") || len(d) != len("sha256:")+64 {
		return "", fmt.Errorf("%s/%s:%s: the registry answered no digest", r.Registry, repo, tag)
	}
	return d, nil
}

func (r *Resolver) client() *http.Client {
	if r.HTTP != nil {
		return r.HTTP
	}
	return http.DefaultClient
}

// anonymousToken asks the registry's token service for a pull token, as
// docker does for a public repository. A registry that wants none answers
// the /v2/ probe with 200 and the token is "".
func (r *Resolver) anonymousToken(ctx context.Context, base, repo string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/token?scope="+url.QueryEscape("repository:"+repo+":pull")+"&service="+url.QueryEscape(r.Registry), nil)
	if err != nil {
		return "", err
	}
	resp, err := r.client().Do(req)
	if err != nil {
		return "", fmt.Errorf("%s token: %w", r.Registry, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return "", nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s token: the registry answered %d", r.Registry, resp.StatusCode)
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return "", fmt.Errorf("%s token: %w", r.Registry, err)
	}
	return out.Token, nil
}
