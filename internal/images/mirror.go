package images

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

// Mirror pushes a fork image into an app's own repository through
// machines-api's registry front, as fly deploy pushes an image it built:
// machines-api deploys as an app's main image only one from the app's own
// repository, <registry front>/<app>, and copies only a compose container's
// other images. The worker builds nothing, so it copies the image the fork's
// workflow built there, linux/amd64 alone, logged in as user x with the
// client's token, the one credential the front takes, as flyctl does.
type Mirror struct {
	// Front is the registry front's host, machines-api's own,
	// FLY_REGISTRY_HOST.
	Front string
	// FrontTransport reaches the front, trusting its root.
	FrontTransport http.RoundTripper
	// SourceTransport reaches the source registry, ghcr.io, on the public
	// roots. Nil is http.DefaultTransport.
	SourceTransport http.RoundTripper
}

// Target is the reference src takes in app's repository: <front>/<app>,
// tagged with src's tag.
func (m *Mirror) Target(app, src string) (string, error) {
	tag, err := name.NewTag(strings.SplitN(src, "@", 2)[0])
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/%s:%s", m.Front, app, tag.TagStr()), nil
}

// Copy copies src's linux/amd64 image to app's repository and returns the
// target reference and its digest. Blobs the repository already holds are
// not sent again, so a repeat is cheap. progress is called as blobs go.
func (m *Mirror) Copy(ctx context.Context, app, src, token string, progress func()) (string, string, error) {
	dst, err := m.Target(app, src)
	if err != nil {
		return "", "", err
	}
	srcRef, err := name.ParseReference(src)
	if err != nil {
		return "", "", err
	}
	dstRef, err := name.ParseReference(dst)
	if err != nil {
		return "", "", err
	}
	st := m.SourceTransport
	if st == nil {
		st = http.DefaultTransport
	}
	img, err := remote.Image(srcRef, remote.WithContext(ctx), remote.WithTransport(st),
		remote.WithPlatform(v1.Platform{OS: "linux", Architecture: "amd64"}))
	if err != nil {
		return "", "", fmt.Errorf("reading %s: %w", src, err)
	}
	updates := make(chan v1.Update, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range updates {
			if progress != nil {
				progress()
			}
		}
	}()
	err = remote.Write(dstRef, img, remote.WithContext(ctx), remote.WithTransport(m.FrontTransport),
		remote.WithAuth(&authn.Basic{Username: "x", Password: token}), remote.WithProgress(updates))
	<-done
	if err != nil {
		return "", "", fmt.Errorf("pushing %s to %s: %w", src, dst, err)
	}
	d, err := img.Digest()
	if err != nil {
		return "", "", err
	}
	return dst, d.String(), nil
}
