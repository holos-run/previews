// Package machines is the layer workflows' client of machines-api, the
// Fly-compatible Machines API on marina, called as the creator client
// previews-worker. It covers the calls the workflows make themselves:
// creating and destroying apps with a Holos kind, the set extension
// (GET /v1/apps/{app}/set and PUT /v1/apps/{app}/set/ready, from
// machines-api v0.37.0), the Machines of an app, its logs, and a layer's
// managed Postgres and Valkey (services.go). Deploys go
// through the holos-run fly (package fly), as a person's do.
package machines

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// TokenSource hands out the client's current access token.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// Client calls machines-api.
type Client struct {
	// BaseURL is machines-api's address, such as
	// https://machines-api.marina.bank.internal, which serves the Machines
	// API (/v1) and the REST paths flyctl calls under /api/v1.
	BaseURL string
	// Org is the organization's slug, such as marina.
	Org    string
	HTTP   *http.Client
	Tokens TokenSource
}

// Error is a refusal or a failure machines-api answered, with its sentence.
type Error struct {
	Method, Path string
	Status       int
	Message      string
	// RetryAfter is the wait machines-api's Retry-After header asked for,
	// at least a second when it sent one, and zero when it sent none.
	// machines-api sends it with a refusal it answers for a moment only,
	// such as "could not read or write the platform's app records ... Try
	// again in a minute", which it answers with a 403 so that flyctl does
	// not retry it.
	RetryAfter time.Duration
}

func (e *Error) Error() string {
	return fmt.Sprintf("machines-api %s %s: %d: %s", e.Method, e.Path, e.Status, e.Message)
}

// IsNotFound reports whether err is machines-api's answer for an app that
// does not exist (or that the caller may not see, which it answers alike).
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

// IsRefused reports whether err is a lasting refusal, which the same call
// repeated will meet again: a 4xx other than 404 and 429 that carries no
// Retry-After.
func IsRefused(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status >= 400 && e.Status < 500 && e.Status != http.StatusNotFound && e.Status != http.StatusTooManyRequests &&
		e.RetryAfter == 0
}

// CreateApp is an app to create with its Holos kind.
type CreateApp struct {
	Name   string
	Kind   string
	Root   string
	Params map[string]string
}

type holosObject struct {
	Kind   string            `json:"kind,omitempty"`
	Root   string            `json:"root,omitempty"`
	Params map[string]string `json:"params,omitempty"`
}

type createAppBody struct {
	Name  string       `json:"name"`
	Org   string       `json:"org_slug"`
	Holos *holosObject `json:"holos,omitempty"`
}

// App is GetApp's answer, as much of it as the workflows read.
type App struct {
	Name   string `json:"name"`
	Status string `json:"status"`
}

// Member is a member of a set, as GET /v1/apps/{app}/set lists it.
type Member struct {
	Name          string `json:"name"`
	Kind          string `json:"kind"`
	Serves        bool   `json:"serves"`
	CreatorClient bool   `json:"creator_client"`
	RecordReady   bool   `json:"record_ready"`
}

// Set is GET /v1/apps/{app}/set: an app's place in a set, and for a root
// its members and whether its creator marked it ready.
type Set struct {
	Name        string     `json:"name"`
	Kind        string     `json:"kind"`
	Root        string     `json:"root"`
	Ready       bool       `json:"ready"`
	ReadyAt     *time.Time `json:"ready_at"`
	CreatedAt   time.Time  `json:"created_at"`
	RecordState string     `json:"record_state"`
	RecordReady bool       `json:"record_ready"`
	Members     []Member   `json:"members"`
}

// PersonMembers are the members a person made, such as previews: the
// members that keep a layer in use. The layer's own apps are the client's.
func (s *Set) PersonMembers() []string {
	var out []string
	for _, m := range s.Members {
		if !m.CreatorClient {
			out = append(out, m.Name)
		}
	}
	return out
}

// ClientMembers are the members the client made, the layer's own apps.
func (s *Set) ClientMembers() []string {
	var out []string
	for _, m := range s.Members {
		if m.CreatorClient {
			out = append(out, m.Name)
		}
	}
	return out
}

// Machine is a Machine of an app, as much as the workflows read.
type Machine struct {
	ID    string `json:"id"`
	State string `json:"state"`
	// InstanceID changes when an update replaces the Machine's config;
	// with Version, it tells a deploy that changed the Machine from one
	// that left it as it was.
	InstanceID string `json:"instance_id"`
	Version    string `json:"version"`
}

// LogLine is one line of an app's logs.
type LogLine struct {
	Time    time.Time
	Message string
}

// CreateApp creates the app, waiting until its deploy path is ready
// (wait=true). machines-api answers a repeat of the creator's own create,
// with the same kind, root and parameters, with a success.
func (c *Client) CreateApp(ctx context.Context, in CreateApp) error {
	body := createAppBody{Name: in.Name, Org: c.Org}
	if in.Kind != "" || in.Root != "" || len(in.Params) > 0 {
		body.Holos = &holosObject{Kind: in.Kind, Root: in.Root, Params: in.Params}
	}
	return c.do(ctx, http.MethodPost, "/v1/apps?wait=true", body, nil)
}

// GetApp returns the app, or an error IsNotFound reports.
func (c *Client) GetApp(ctx context.Context, name string) (*App, error) {
	var out App
	if err := c.do(ctx, http.MethodGet, "/v1/apps/"+url.PathEscape(name), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteApp asks machines-api to destroy the app. The destroy runs after
// the answer; an app already gone is a success.
func (c *Client) DeleteApp(ctx context.Context, name string) error {
	err := c.do(ctx, http.MethodDelete, "/v1/apps/"+url.PathEscape(name), nil, nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}

// GetSet returns the app's set.
func (c *Client) GetSet(ctx context.Context, name string) (*Set, error) {
	var out Set
	if err := c.do(ctx, http.MethodGet, "/v1/apps/"+url.PathEscape(name)+"/set", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SetReady marks the root ready, so people see and join it, or not.
func (c *Client) SetReady(ctx context.Context, name string, ready bool) (*Set, error) {
	var out Set
	if err := c.do(ctx, http.MethodPut, "/v1/apps/"+url.PathEscape(name)+"/set/ready", map[string]bool{"ready": ready}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListApps returns the names of the apps the client sees: its own.
func (c *Client) ListApps(ctx context.Context) ([]string, error) {
	var out struct {
		Apps []App `json:"apps"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/apps?org_slug="+url.QueryEscape(c.Org), nil, &out); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(out.Apps))
	for _, a := range out.Apps {
		names = append(names, a.Name)
	}
	return names, nil
}

// ListMachines returns the app's Machines.
func (c *Client) ListMachines(ctx context.Context, app string) ([]Machine, error) {
	var out []Machine
	if err := c.do(ctx, http.MethodGet, "/v1/apps/"+url.PathEscape(app)+"/machines", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// StartMachine starts a stopped or suspended Machine.
func (c *Client) StartMachine(ctx context.Context, app, id string) error {
	return c.do(ctx, http.MethodPost, "/v1/apps/"+url.PathEscape(app)+"/machines/"+url.PathEscape(id)+"/start", nil, nil)
}

// StopMachine stops a Machine.
func (c *Client) StopMachine(ctx context.Context, app, id string) error {
	return c.do(ctx, http.MethodPost, "/v1/apps/"+url.PathEscape(app)+"/machines/"+url.PathEscape(id)+"/stop", nil, nil)
}

// Logs returns the app's log lines after token ("" for the oldest
// machines-api still holds) and the token to pass next. machines-api holds
// the call for a while when there is nothing new.
func (c *Client) Logs(ctx context.Context, app, token string) ([]LogLine, string, error) {
	path := "/api/v1/apps/" + url.PathEscape(app) + "/logs"
	if token != "" {
		path += "?next_token=" + url.QueryEscape(token)
	}
	var out struct {
		Data []struct {
			Attributes struct {
				Timestamp string `json:"timestamp"`
				Message   string `json:"message"`
			} `json:"attributes"`
		} `json:"data"`
		Meta struct {
			NextToken string `json:"next_token"`
		} `json:"meta"`
	}
	if err := c.do(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, token, err
	}
	lines := make([]LogLine, 0, len(out.Data))
	for _, d := range out.Data {
		at, _ := time.Parse(time.RFC3339, d.Attributes.Timestamp)
		lines = append(lines, LogLine{Time: at, Message: d.Attributes.Message})
	}
	next := out.Meta.NextToken
	if next == "" {
		next = token
	}
	return lines, next, nil
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	tok, err := c.Tokens.Token(ctx)
	if err != nil {
		return err
	}
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("machines-api %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return fmt.Errorf("machines-api %s %s: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &Error{Method: method, Path: path, Status: resp.StatusCode, Message: sentence(b), RetryAfter: retryAfter(resp.Header.Get("Retry-After"), time.Now())}
	}
	if out == nil || len(bytes.TrimSpace(b)) == 0 {
		return nil
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("machines-api %s %s: %w", method, path, err)
	}
	return nil
}

// retryAfter reads a Retry-After header, delay-seconds or an HTTP date, as
// at least a second, or zero when there is none.
func retryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	d := time.Second
	if n, err := strconv.Atoi(v); err == nil {
		d = time.Duration(n) * time.Second
	} else if at, err := http.ParseTime(v); err == nil {
		d = at.Sub(now).Round(time.Second)
	}
	return max(d, time.Second)
}

// sentence is the refusal's text: machines-api answers {"error": "..."}
// on the Machines API, sometimes with a "message", and plain text on the
// REST paths.
func sentence(b []byte) string {
	var e struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(b, &e) == nil && (e.Error != "" || e.Message != "") {
		if e.Message != "" {
			return e.Message
		}
		return e.Error
	}
	s := strings.TrimSpace(string(b))
	if len(s) > 512 {
		s = s[:512]
	}
	return s
}
