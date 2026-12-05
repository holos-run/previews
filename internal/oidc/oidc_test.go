package oidc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func jwtWithExp(exp time.Time) string {
	h := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`))
	p := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"exp":%d}`, exp.Unix())))
	return h + "." + p + ".sig"
}

func TestSourceMintsAndCaches(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	var mints atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		if r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("client_id") != "previews-worker" || r.Form.Get("client_secret") != "s3cret" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized_client"}`))
			return
		}
		n := mints.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": jwtWithExp(now.Add(900*time.Second)) + fmt.Sprint(n),
			"expires_in":   900,
		})
	}))
	defer srv.Close()
	dir := t.TempDir()
	secret := filepath.Join(dir, "client-secret")
	if err := os.WriteFile(secret, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := &Source{TokenURL: srv.URL, ClientID: "previews-worker", SecretFile: secret, Now: func() time.Time { return now }}
	ctx := context.Background()
	a, err := s.Token(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := s.Token(ctx)
	if a != b || mints.Load() != 1 {
		t.Fatalf("want one mint and the cached token, got %d mints", mints.Load())
	}
	now = now.Add(900*time.Second - Margin + time.Second)
	c, _ := s.Token(ctx)
	if c == a || mints.Load() != 2 {
		t.Fatalf("want a new token within the margin, got %d mints", mints.Load())
	}
	if _, err := s.Fresh(ctx); err != nil || mints.Load() != 3 {
		t.Fatalf("Fresh must mint: %v, %d", err, mints.Load())
	}
}

func TestSourceRefusalNamesNoSecret(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized_client","error_description":"Invalid client secret"}`))
	}))
	defer srv.Close()
	secret := filepath.Join(t.TempDir(), "client-secret")
	_ = os.WriteFile(secret, []byte("wrong-secret"), 0o600)
	s := &Source{TokenURL: srv.URL, ClientID: "previews-worker", SecretFile: secret}
	_, err := s.Token(context.Background())
	if err == nil || strings.Contains(err.Error(), "wrong-secret") || !strings.Contains(err.Error(), "401") {
		t.Fatalf("got %v", err)
	}
}
