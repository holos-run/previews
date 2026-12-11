package machines

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// Managed Postgres and Valkey, the data services a persistence layer of
// kind onyx-root-v2 runs on, made through the Fly API as a Fly customer
// makes them (machines-api v0.48.0): Managed Postgres through the Machines
// API's /v1/postgres, as fly mpg calls it, and Valkey through the GraphQL
// add-on operations of fly redis.
//
// The client never asks for a password. It calls neither a user's
// credentials nor an attach, and it decodes no field that carries one.
// machines-api answers a GraphQL operation with a fixed set of fields,
// whatever the query selects, so its answers about a ready Valkey carry the
// URL with its password (publicUrl); the types below have no such field, so
// that value is dropped at the decode and goes into no value, error or log.

// The statuses of a managed Postgres, which fly mpg polls (fly-go
// flaps.ManagedPostgresStatus*): ready, failed, and anything else while it
// is made.
const (
	PostgresReady  = "ready"
	PostgresFailed = "failed"
)

// The statuses of a Valkey add-on: ready, error with an errorMessage, and
// anything else while it is made.
const (
	AddOnReady = "ready"
	AddOnError = "error"
)

// RedisAddOnType is the add-on type of fly redis, which machines-api
// answers with Valkey.
const RedisAddOnType = "upstash_redis"

// Postgres is a managed Postgres as the workflows read it: its id, which is
// its record's name, the display name it was created with, and its status.
type Postgres struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at"`
}

// CreatePostgres is a managed Postgres to create. An empty Plan is the
// platform's default, as fly mpg create sends with no --plan.
type CreatePostgres struct {
	Name string
	Plan string
}

type createPostgresBody struct {
	Org  string `json:"org_slug"`
	Name string `json:"name"`
	Plan string `json:"plan,omitempty"`
}

// PostgresUser is a user of a managed Postgres and its role, such as
// writer.
type PostgresUser struct {
	Username string `json:"username"`
	Role     string `json:"role"`
}

// ListPostgres returns the managed Postgres the client sees.
func (c *Client) ListPostgres(ctx context.Context) ([]Postgres, error) {
	var out struct {
		Data []Postgres `json:"data"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/postgres?org_slug="+url.QueryEscape(c.Org), nil, &out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

// GetPostgres returns the managed Postgres id, or an error IsNotFound
// reports.
func (c *Client) GetPostgres(ctx context.Context, id string) (*Postgres, error) {
	var out struct {
		Data Postgres `json:"data"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/postgres/"+url.PathEscape(id), nil, &out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

// CreatePostgres creates a managed Postgres and returns it, provisioning.
// machines-api answers a repeat of the creator's own create, by the same
// display name and plan, with the record the first made.
func (c *Client) CreatePostgres(ctx context.Context, in CreatePostgres) (*Postgres, error) {
	var out struct {
		Data Postgres `json:"data"`
	}
	body := createPostgresBody{Org: c.Org, Name: in.Name, Plan: in.Plan}
	if err := c.do(ctx, http.MethodPost, "/v1/postgres", body, &out); err != nil {
		return nil, err
	}
	return &out.Data, nil
}

// DeletePostgres destroys the managed Postgres id. One already gone is a
// success: machines-api answers it with a 404.
func (c *Client) DeletePostgres(ctx context.Context, id string) error {
	err := c.do(ctx, http.MethodDelete, "/v1/postgres/"+url.PathEscape(id), nil, nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}

// ListPostgresUsers returns the users of the managed Postgres id with their
// roles; it carries no password.
func (c *Client) ListPostgresUsers(ctx context.Context, id string) ([]PostgresUser, error) {
	var out struct {
		Data []PostgresUser `json:"data"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/postgres/"+url.PathEscape(id)+"/users", nil, &out); err != nil {
		return nil, err
	}
	return out.Data, nil
}

// CreatePostgresUser puts the user in the managed Postgres's spec, which
// the platform's definition makes. machines-api answers a repeat of a user
// of the same role with a success, and one of another role with a refusal.
// It waits a while for the platform to make the user, and answers either
// way.
func (c *Client) CreatePostgresUser(ctx context.Context, id string, u PostgresUser) error {
	return c.do(ctx, http.MethodPost, "/v1/postgres/"+url.PathEscape(id)+"/users", u, nil)
}

// AddOn is a Valkey add-on as the workflows read it.
type AddOn struct {
	Name         string `json:"name"`
	Status       string `json:"status"`
	ErrorMessage string `json:"errorMessage"`
}

// GraphQLError is an error a GraphQL operation answered. machines-api
// answers every refusal of one with a 200 and one such error.
type GraphQLError struct {
	Operation string
	Message   string
	Code      string
}

func (e *GraphQLError) Error() string {
	return fmt.Sprintf("machines-api GraphQL %s: %s", e.Operation, e.Message)
}

// IsGraphQLError reports whether err is an error a GraphQL operation
// answered.
func IsGraphQLError(err error) bool {
	var e *GraphQLError
	return errors.As(err, &e)
}

// The GraphQL operations of fly redis that the workflows make, by the names
// machines-api recognizes them by, each selecting no field that carries a
// password.
const (
	listAddOnsQuery = `query ListAddOns($addOnType: AddOnType) {
  addOns(type: $addOnType) { nodes { id name } }
}`
	getAddOnQuery = `query GetAddOn($name: String, $provider: String) {
  addOn(name: $name, provider: $provider) { id name status errorMessage }
}`
	createAddOnMutation = `mutation CreateAddOn($input: CreateAddOnInput!) {
  createAddOn(input: $input) { addOn { name } }
}`
	deleteAddOnMutation = `mutation DeleteAddOn($name: String, $provider: String) {
  deleteAddOn(input: {name: $name, provider: $provider}) { deletedAddOnName }
}`
)

// ListValkey returns the names of the Valkey add-ons the client sees.
func (c *Client) ListValkey(ctx context.Context) ([]string, error) {
	var out struct {
		AddOns struct {
			Nodes []AddOn `json:"nodes"`
		} `json:"addOns"`
	}
	if err := c.graphql(ctx, "ListAddOns", listAddOnsQuery, map[string]any{"addOnType": RedisAddOnType}, &out); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(out.AddOns.Nodes))
	for _, n := range out.AddOns.Nodes {
		names = append(names, n.Name)
	}
	return names, nil
}

// GetValkey returns the Valkey add-on name: its status, never its URL.
func (c *Client) GetValkey(ctx context.Context, name string) (*AddOn, error) {
	var out struct {
		AddOn *AddOn `json:"addOn"`
	}
	if err := c.graphql(ctx, "GetAddOn", getAddOnQuery, map[string]any{"name": name, "provider": RedisAddOnType}, &out); err != nil {
		return nil, err
	}
	if out.AddOn == nil {
		return nil, &GraphQLError{Operation: "GetAddOn", Message: "no add-on " + name}
	}
	return out.AddOn, nil
}

// CreateValkey creates the Valkey add-on name, with no eviction, since Onyx
// keeps Celery's queues in it. An empty plan is the platform's default.
// machines-api waits a while for it to be ready and answers an error if it
// is not by then; the add-on stays, and a repeat of the same create answers
// it.
func (c *Client) CreateValkey(ctx context.Context, name, plan string) error {
	input := map[string]any{
		"type":        RedisAddOnType,
		"name":        name,
		"readRegions": []string{},
		"options":     map[string]any{"eviction": false},
	}
	if plan != "" {
		input["planId"] = plan
	}
	return c.graphql(ctx, "CreateAddOn", createAddOnMutation, map[string]any{"input": input}, nil)
}

// DeleteValkey destroys the Valkey add-on name. machines-api answers the
// destroy of a name it does not find with an error, as for one of someone
// else's, so a caller tells an add-on gone by its absence from ListValkey.
func (c *Client) DeleteValkey(ctx context.Context, name string) error {
	return c.graphql(ctx, "DeleteAddOn", deleteAddOnMutation, map[string]any{"name": name, "provider": RedisAddOnType}, nil)
}

type graphQLBody struct {
	Query         string         `json:"query"`
	OperationName string         `json:"operationName"`
	Variables     map[string]any `json:"variables"`
}

type graphQLAnswer struct {
	Data   any `json:"data"`
	Errors []struct {
		Message    string `json:"message"`
		Extensions struct {
			Code string `json:"code"`
		} `json:"extensions"`
	} `json:"errors"`
}

// graphql runs one GraphQL operation and decodes its data into out.
func (c *Client) graphql(ctx context.Context, op, query string, vars map[string]any, out any) error {
	ans := graphQLAnswer{Data: out}
	if out == nil {
		ans.Data = &struct{}{}
	}
	if err := c.do(ctx, http.MethodPost, "/graphql", graphQLBody{Query: query, OperationName: op, Variables: vars}, &ans); err != nil {
		return err
	}
	if len(ans.Errors) > 0 {
		msgs := make([]string, 0, len(ans.Errors))
		for _, e := range ans.Errors {
			msgs = append(msgs, e.Message)
		}
		return &GraphQLError{Operation: op, Message: strings.Join(msgs, " "), Code: ans.Errors[0].Extensions.Code}
	}
	return nil
}
