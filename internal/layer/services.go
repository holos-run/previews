package layer

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/holos-run/previews/internal/machines"
)

// The data services of a layer of KindLayer: a managed Postgres and a
// Valkey add-on, made through the Fly API as a Fly customer makes them
// (interview Q6), named after the layer (PostgresName, ValkeyName). Each
// activity finds what an earlier attempt made before it creates anything,
// so a retry makes no second copy. A service found failed is destroyed and
// made again, while no layer record names it yet, so a failure does not
// block the layer for good. None reads a password: the layer's graph moves
// the services' credentials into its set secrets in the cluster.

// layerPostgres returns the managed Postgres of the layer's display name
// that the client made, oldest first. machines-api keeps a display name
// unique to a creator and kind, but not across creators, and lists beside
// the client's own the Postgres it may only view, such as one a person of
// its project made, with no creator in the list. A Postgres the client may
// only view is skipped, so the workflows never pick or destroy one: its
// users list, which only its creator may read, is refused for good (a 4xx
// with no Retry-After, IsRefused). The client's own answers it, or refuses
// it for a moment, with a Retry-After, while it is provisioned, and is
// kept.
func (a *Activities) layerPostgres(ctx context.Context, layer string) ([]machines.Postgres, error) {
	all, err := a.Machines.ListPostgres(ctx)
	if err != nil {
		return nil, classify(err)
	}
	name := PostgresName(layer)
	var out []machines.Postgres
	for _, pg := range all {
		if pg.Name != name {
			continue
		}
		_, err := a.Machines.ListPostgresUsers(ctx, pg.ID)
		if machines.IsRefused(err) || machines.IsNotFound(err) {
			continue
		}
		out = append(out, pg)
	}
	slices.SortFunc(out, func(x, y machines.Postgres) int {
		return cmp.Or(cmp.Compare(x.CreatedAt, y.CreatedAt), cmp.Compare(x.ID, y.ID))
	})
	return out, nil
}

// findPostgres returns the layer's managed Postgres, the oldest of its
// display name the client made, or nil.
func (a *Activities) findPostgres(ctx context.Context, layer string) (*machines.Postgres, error) {
	found, err := a.layerPostgres(ctx, layer)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	return &found[0], nil
}

// replaceFailed decides what to do with a data service found failed: while
// no layer record exists, which would name it, it is destroyed and made
// again; under a layer it fails the build with ErrServiceFailed, since a
// new service would not be the one the layer names, and the layer must be
// retired first.
func (a *Activities) replaceFailed(ctx context.Context, layer, what string) error {
	ls, err := a.GetLayer(ctx, layer)
	if err != nil {
		return err
	}
	if ls.Exists {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s of layer %s failed; retire the layer and build it again", what, layer), ErrServiceFailed, nil)
	}
	activity.GetLogger(ctx).Warn("destroying a failed data service to make it again", "layer", layer, "service", what)
	return nil
}

// EnsurePostgres finds the layer's managed Postgres, or creates it, gives
// it the members' user MemberUser of the role MemberRole in its spec, and
// returns its id, which the layer names as its parameter postgres. One
// found failed is destroyed and created again while no layer names it.
func (a *Activities) EnsurePostgres(ctx context.Context, layer string) (string, error) {
	pg, err := a.findPostgres(ctx, layer)
	if err != nil {
		return "", err
	}
	if pg != nil && pg.Status == machines.PostgresFailed {
		if err := a.replaceFailed(ctx, layer, "managed Postgres "+pg.ID); err != nil {
			return "", err
		}
		if err := a.Machines.DeletePostgres(ctx, pg.ID); err != nil {
			return "", classify(err)
		}
		pg = nil
	}
	if pg == nil {
		pg, err = a.Machines.CreatePostgres(ctx, machines.CreatePostgres{Name: PostgresName(layer), Plan: PostgresPlan})
		if err != nil {
			return "", classify(err)
		}
	}
	users, err := a.Machines.ListPostgresUsers(ctx, pg.ID)
	if err != nil {
		return "", classifyMissing(err)
	}
	for _, u := range users {
		if u.Username != MemberUser {
			continue
		}
		if u.Role != MemberRole {
			return "", temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("managed Postgres %s has the user %s with the role %s, not %s", pg.ID, MemberUser, u.Role, MemberRole), ErrRefused, nil)
		}
		return pg.ID, nil
	}
	if err := a.Machines.CreatePostgresUser(ctx, pg.ID, machines.PostgresUser{Username: MemberUser, Role: MemberRole}); err != nil {
		return "", classifyMissing(err)
	}
	return pg.ID, nil
}

// CheckPostgresReady succeeds once the managed Postgres id is ready, and
// fails, to be retried, until then. A failed one fails the build with
// ErrServiceFailed; the next build makes it again.
func (a *Activities) CheckPostgresReady(ctx context.Context, id string) error {
	pg, err := a.Machines.GetPostgres(ctx, id)
	if err != nil {
		return classifyMissing(err)
	}
	switch pg.Status {
	case machines.PostgresReady:
		return nil
	case machines.PostgresFailed:
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("managed Postgres %s (%s) failed", id, pg.Name), ErrServiceFailed, nil)
	}
	return fmt.Errorf("managed Postgres %s is not ready yet (status %q)", id, pg.Status)
}

// EnsureValkey finds the layer's Valkey add-on, or creates it, and returns
// its name, which the layer names as its parameter valkey. machines-api
// answers a create whose Valkey is not ready within its wait with an
// error, and keeps the add-on: one found after a failed create is made.
// One found failed is destroyed and created again while no layer names it;
// its name is its namespace's, so the create is refused, and retried,
// until the namespace is gone.
func (a *Activities) EnsureValkey(ctx context.Context, layer string) (string, error) {
	name := ValkeyName(layer)
	names, err := a.Machines.ListValkey(ctx)
	if err != nil {
		return "", classify(err)
	}
	if slices.Contains(names, name) {
		v, err := a.Machines.GetValkey(ctx, name)
		if err != nil {
			return "", classify(err)
		}
		if v.Status != machines.AddOnError {
			return name, nil
		}
		if err := a.replaceFailed(ctx, layer, "Valkey "+name); err != nil {
			return "", err
		}
		if err := a.Machines.DeleteValkey(ctx, name); err != nil {
			return "", classify(err)
		}
	}
	cerr := a.Machines.CreateValkey(ctx, name, ValkeyPlan)
	if cerr == nil {
		return name, nil
	}
	if names, err = a.Machines.ListValkey(ctx); err != nil {
		return "", classify(err)
	}
	if slices.Contains(names, name) {
		return name, nil
	}
	// GraphQL answers every refusal alike, so this one is retried; the
	// build's retry policy bounds it.
	return "", classify(cerr)
}

// CheckValkeyReady succeeds once the Valkey add-on name is ready, and
// fails, to be retried, until then. One whose status is error fails the
// build with ErrServiceFailed.
func (a *Activities) CheckValkeyReady(ctx context.Context, name string) error {
	v, err := a.Machines.GetValkey(ctx, name)
	if err != nil {
		return classifyMissing(err)
	}
	switch v.Status {
	case machines.AddOnReady:
		return nil
	case machines.AddOnError:
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("Valkey %s failed: %s", name, v.ErrorMessage), ErrServiceFailed, nil)
	}
	return fmt.Errorf("Valkey %s is not ready yet (status %q)", name, v.Status)
}

// DestroyServices destroys the layer's managed Postgres and Valkey add-on,
// and returns what it asked to destroy. A service already gone counts as
// destroyed, so a retry, or a layer of KindLayerV1, which has none, is a
// success. While the layer's build runs it destroys nothing and fails
// with ErrBuildRunning: a build makes the services before the layer's
// record, so a retire that finds no record may meet a build using them.
func (a *Activities) DestroyServices(ctx context.Context, layer string) ([]string, error) {
	st, err := a.describe(ctx, BuildWorkflowID(layer))
	if err != nil {
		return nil, err
	}
	if st.Running {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("the build %s of layer %s is running and uses its data services; cancel it, or wait for it to end, and retire the layer again",
				BuildWorkflowID(layer), layer), ErrBuildRunning, nil)
	}
	pgs, err := a.layerPostgres(ctx, layer)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, pg := range pgs {
		if err := a.Machines.DeletePostgres(ctx, pg.ID); err != nil {
			return out, classify(err)
		}
		out = append(out, pg.ID)
	}
	name := ValkeyName(layer)
	names, err := a.Machines.ListValkey(ctx)
	if err != nil {
		return out, classify(err)
	}
	if !slices.Contains(names, name) {
		return out, nil
	}
	derr := a.Machines.DeleteValkey(ctx, name)
	if derr != nil {
		// machines-api answers the destroy of a name it no longer finds
		// with an error: gone since the list is destroyed.
		if names, err = a.Machines.ListValkey(ctx); err != nil {
			return out, classify(err)
		}
		if slices.Contains(names, name) {
			return out, classify(derr)
		}
	}
	return append(out, name), nil
}
