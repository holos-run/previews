package machines

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

func TestClientCalls(t *testing.T) {
	var created createAppBody
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/apps", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("wait") != "true" || r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("create: %s %s", r.URL, r.Header.Get("Authorization"))
		}
		_ = json.NewDecoder(r.Body).Decode(&created)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"name":"onyx-layer-6fb7"}`))
	})
	mux.HandleFunc("GET /v1/apps/gone", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"Not Found","message":"App gone not found."}`))
	})
	mux.HandleFunc("DELETE /v1/apps/gone", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("DELETE /v1/apps/onyx-layer-6fb7", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"App onyx-layer-6fb7 has 1 members in its set (pe-1); destroy them first."}`))
	})
	mux.HandleFunc("GET /v1/apps/onyx-layer-6fb7/set", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"name":"onyx-layer-6fb7","kind":"persistence-layer","root":"","ready":true,
			"ready_at":"2026-12-05T13:36:36Z","created_at":"2026-12-05T13:36:00Z","record_state":"ACTIVE","record_ready":true,
			"members":[{"name":"onyx-layer-6fb7-rustfs","kind":"layer-app","serves":true,"creator_client":true,"record_ready":true},
			{"name":"pe-1","kind":"onyx-preview","serves":false,"creator_client":false,"record_ready":true}]}`))
	})
	mux.HandleFunc("PUT /v1/apps/onyx-layer-6fb7/set/ready", func(w http.ResponseWriter, r *http.Request) {
		var b map[string]bool
		_ = json.NewDecoder(r.Body).Decode(&b)
		_ = json.NewEncoder(w).Encode(map[string]any{"name": "onyx-layer-6fb7", "ready": b["ready"]})
	})
	mux.HandleFunc("GET /api/v1/apps/bg/logs", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"attributes":{"timestamp":"2026-12-05T14:00:23Z","message":"The persistence layer's setup is done."}}],"meta":{"next_token":"t2"}}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, Org: "marina", Tokens: staticToken("tok")}
	ctx := context.Background()

	if err := c.CreateApp(ctx, CreateApp{Name: "onyx-layer-6fb7", Kind: "persistence-layer", Params: map[string]string{"schema": "6fb778103ec0"}}); err != nil {
		t.Fatal(err)
	}
	if created.Org != "marina" || created.Holos == nil || created.Holos.Kind != "persistence-layer" || created.Holos.Params["schema"] != "6fb778103ec0" {
		t.Fatalf("create body %+v", created)
	}
	if _, err := c.GetApp(ctx, "gone"); !IsNotFound(err) {
		t.Fatalf("want not found, got %v", err)
	}
	if err := c.DeleteApp(ctx, "gone"); err != nil {
		t.Fatalf("a gone app's destroy is a success: %v", err)
	}
	err := c.DeleteApp(ctx, "onyx-layer-6fb7")
	if !IsRefused(err) {
		t.Fatalf("want a refusal, got %v", err)
	}
	set, err := c.GetSet(ctx, "onyx-layer-6fb7")
	if err != nil {
		t.Fatal(err)
	}
	if got := set.PersonMembers(); len(got) != 1 || got[0] != "pe-1" {
		t.Fatalf("person members %v", got)
	}
	if got := set.ClientMembers(); len(got) != 1 || got[0] != "onyx-layer-6fb7-rustfs" {
		t.Fatalf("client members %v", got)
	}
	if set.ReadyAt == nil || !set.RecordReady {
		t.Fatalf("set %+v", set)
	}
	if s, err := c.SetReady(ctx, "onyx-layer-6fb7", false); err != nil || s.Ready {
		t.Fatalf("set ready false: %+v %v", s, err)
	}
	lines, next, err := c.Logs(ctx, "bg", "")
	if err != nil || len(lines) != 1 || next != "t2" || lines[0].Time.IsZero() {
		t.Fatalf("logs %v %q %v", lines, next, err)
	}
}
