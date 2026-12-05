// Package oidc mints the previews-worker access token with the client
// credentials grant against shipyard's realm, the token machines-api on
// marina takes from the creator client (Preview_Environments,
// the-previews-worker-creator). The client's secret is read from a file,
// the Secret previews-worker-oidc that holos-controller delivers to the
// claim's namespace, mounted as a directory so the kubelet keeps it
// current. A token lasts 15 minutes; Source hands one out until a minute
// before it expires and then mints the next.
package oidc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// Source is a token source for one confidential client.
type Source struct {
	// TokenURL is the realm's token endpoint, such as
	// https://keycloak.shipyard.bank.internal/realms/default/protocol/openid-connect/token.
	TokenURL string
	// ClientID is the client, previews-worker.
	ClientID string
	// SecretFile holds the client's secret, read for every mint.
	SecretFile string
	// HTTP is the client that reaches TokenURL, trusting its root.
	HTTP *http.Client
	// Now is the clock, time.Now when nil.
	Now func() time.Time

	mu     sync.Mutex
	token  string
	expiry time.Time
}

// Margin is how long before its expiry a token is no longer handed out:
// long enough for one machines-api call, and for fly to start a deploy.
const Margin = 60 * time.Second

// Token returns a current access token, minting one when the last is
// within Margin of its expiry.
func (s *Source) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if s.token != "" && now.Add(Margin).Before(s.expiry) {
		return s.token, nil
	}
	tok, exp, err := s.mint(ctx)
	if err != nil {
		return "", err
	}
	s.token, s.expiry = tok, exp
	return tok, nil
}

// Fresh mints a token now, whatever is cached, for a fly run that may last
// several minutes and must not start with a token about to expire.
func (s *Source) Fresh(ctx context.Context) (string, error) {
	s.mu.Lock()
	s.token = ""
	s.mu.Unlock()
	return s.Token(ctx)
}

func (s *Source) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Source) mint(ctx context.Context) (string, time.Time, error) {
	b, err := os.ReadFile(s.SecretFile)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("could not read the client secret of %s: %w", s.ClientID, err)
	}
	secret := strings.TrimSpace(string(b))
	if secret == "" {
		return "", time.Time{}, fmt.Errorf("the client secret file of %s is empty", s.ClientID)
	}
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {s.ClientID},
		"client_secret": {secret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", time.Time{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	hc := s.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("token endpoint: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		// Keycloak's error body names the error, never the secret.
		var e struct {
			Error       string `json:"error"`
			Description string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &e)
		return "", time.Time{}, fmt.Errorf("token endpoint answered %d: %s %s", resp.StatusCode, e.Error, e.Description)
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", time.Time{}, fmt.Errorf("token endpoint: %w", err)
	}
	if out.AccessToken == "" {
		return "", time.Time{}, errors.New("token endpoint answered no access_token")
	}
	exp := s.now().Add(time.Duration(out.ExpiresIn) * time.Second)
	if e, ok := expiryOf(out.AccessToken); ok && e.Before(exp) {
		exp = e
	}
	return out.AccessToken, exp, nil
}

// expiryOf reads a JWT's exp without checking its signature: the token is
// the realm's answer to this client, used only to know when to mint again.
func expiryOf(jwt string) (time.Time, bool) {
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var c struct {
		Exp int64 `json:"exp"`
	}
	if json.Unmarshal(b, &c) != nil || c.Exp == 0 {
		return time.Time{}, false
	}
	return time.Unix(c.Exp, 0), true
}
