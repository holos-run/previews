package machines

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPostgresCalls(t *testing.T) {
	var created createPostgresBody
	var user PostgresUser
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/postgres", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("org_slug") != "marina" {
			t.Errorf("list: %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"data":[{"id":"x1y2z3","name":"onyx-6fb7-postgres","status":"provisioning","region":"bank","plan":"basic","created_at":"2026-12-11T12:00:00Z","attached_apps":[]}]}`))
	})
	mux.HandleFunc("POST /v1/postgres", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&created)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"data":{"id":"x1y2z3","name":"onyx-6fb7-postgres","status":"provisioning","endpoints":{"primary":{"direct":{"host":"","port":0}}}}}`))
	})
	mux.HandleFunc("GET /v1/postgres/x1y2z3", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"id":"x1y2z3","name":"onyx-6fb7-postgres","status":"ready"}}`))
	})
	mux.HandleFunc("GET /v1/postgres/x1y2z3/users", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":[{"username":"fly-user","role":"schema_admin"},{"username":"member","role":"writer"}]}`))
	})
	mux.HandleFunc("POST /v1/postgres/x1y2z3/users", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&user)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"data":{"username":"member","role":"writer"}}`))
	})
	mux.HandleFunc("DELETE /v1/postgres/gone", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"You have no managed service gone on this platform."}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, Org: "marina", Tokens: staticToken("tok")}
	ctx := context.Background()

	all, err := c.ListPostgres(ctx)
	if err != nil || len(all) != 1 || all[0].ID != "x1y2z3" || all[0].Name != "onyx-6fb7-postgres" {
		t.Fatalf("list %+v %v", all, err)
	}
	pg, err := c.CreatePostgres(ctx, CreatePostgres{Name: "onyx-6fb7-postgres"})
	if err != nil || pg.ID != "x1y2z3" {
		t.Fatalf("create %+v %v", pg, err)
	}
	if created.Org != "marina" || created.Name != "onyx-6fb7-postgres" || created.Plan != "" {
		t.Fatalf("create body %+v", created)
	}
	if pg, err = c.GetPostgres(ctx, "x1y2z3"); err != nil || pg.Status != PostgresReady {
		t.Fatalf("get %+v %v", pg, err)
	}
	users, err := c.ListPostgresUsers(ctx, "x1y2z3")
	if err != nil || len(users) != 2 || users[1] != (PostgresUser{Username: "member", Role: "writer"}) {
		t.Fatalf("users %+v %v", users, err)
	}
	if err := c.CreatePostgresUser(ctx, "x1y2z3", PostgresUser{Username: "member", Role: "writer"}); err != nil {
		t.Fatal(err)
	}
	if user != (PostgresUser{Username: "member", Role: "writer"}) {
		t.Fatalf("user body %+v", user)
	}
	if err := c.DeletePostgres(ctx, "gone"); err != nil {
		t.Fatalf("a gone Postgres's destroy is a success: %v", err)
	}
}

func TestValkeyCalls(t *testing.T) {
	const password = "s3cr3t-valkey-password"
	var ops []graphQLBody
	mux := http.NewServeMux()
	mux.HandleFunc("POST /graphql", func(w http.ResponseWriter, r *http.Request) {
		var g graphQLBody
		_ = json.NewDecoder(r.Body).Decode(&g)
		ops = append(ops, g)
		if !strings.Contains(g.Query, g.OperationName+"(") {
			t.Errorf("operation %s is not named in its query %q", g.OperationName, g.Query)
		}
		// machines-api answers an add-on's URL and password only to a
		// query that selects them.
		secret := ""
		if strings.Contains(g.Query, "publicUrl") || strings.Contains(g.Query, "password") {
			secret = `,"publicUrl":"rediss://default:` + password + `@valkey:6379","password":"` + password + `"`
		}
		switch g.OperationName {
		case "ListAddOns":
			_, _ = w.Write([]byte(`{"data":{"addOns":{"nodes":[{"id":"onyx-6fb7-valkey","name":"onyx-6fb7-valkey"}]}}}`))
		case "GetAddOn":
			_, _ = w.Write([]byte(`{"data":{"addOn":{"id":"onyx-6fb7-valkey","name":"onyx-6fb7-valkey","status":"ready","errorMessage":""` + secret + `}}}`))
		case "CreateAddOn":
			_, _ = w.Write([]byte(`{"data":{"createAddOn":{"addOn":{"name":"onyx-6fb7-valkey"` + secret + `}}}}`))
		case "DeleteAddOn":
			_, _ = w.Write([]byte(`{"data":null,"errors":[{"message":"You have no managed service gone on this platform.","extensions":{"code":"DENIED"}}]}`))
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c := &Client{BaseURL: srv.URL, Org: "marina", Tokens: staticToken("tok")}
	ctx := context.Background()

	names, err := c.ListValkey(ctx)
	if err != nil || len(names) != 1 || names[0] != "onyx-6fb7-valkey" {
		t.Fatalf("list %v %v", names, err)
	}
	v, err := c.GetValkey(ctx, "onyx-6fb7-valkey")
	if err != nil || v.Status != AddOnReady {
		t.Fatalf("get %+v %v", v, err)
	}
	if err := c.CreateValkey(ctx, "onyx-6fb7-valkey", ""); err != nil {
		t.Fatal(err)
	}
	err = c.DeleteValkey(ctx, "gone")
	if !IsGraphQLError(err) || IsRefused(err) || IsNotFound(err) {
		t.Fatalf("want a GraphQL error, got %v", err)
	}
	if !strings.Contains(err.Error(), "no managed service gone") {
		t.Fatalf("error %v", err)
	}
	// No operation selects a field that carries the password, so no
	// answer carries it.
	if len(ops) != 4 {
		t.Fatalf("operations %d, want 4", len(ops))
	}
	for _, g := range ops {
		for _, field := range []string{"publicUrl", "privateUrl", "password"} {
			if strings.Contains(g.Query, field) {
				t.Errorf("%s selects %s: %q", g.OperationName, field, g.Query)
			}
		}
	}
	input, _ := ops[2].Variables["input"].(map[string]any)
	if input["type"] != RedisAddOnType || input["name"] != "onyx-6fb7-valkey" || input["planId"] != nil {
		t.Fatalf("create input %+v", input)
	}
	if opts, _ := input["options"].(map[string]any); opts["eviction"] != false {
		t.Fatalf("create options %+v", input["options"])
	}
}
