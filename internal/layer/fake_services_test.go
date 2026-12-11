package layer

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/holos-run/previews/internal/machines"
)

// fakePostgres is a managed Postgres on the fake machines-api.
type fakePostgres struct {
	machines.Postgres
	users []machines.PostgresUser
	// notReady is how many more reads answer it provisioning.
	notReady int
	failed   bool
	// viewOnly is another creator's, which the client sees through its
	// project and may not act on.
	viewOnly bool
}

// status is the Postgres's status as machines-api lists it.
func (pg *fakePostgres) status() string {
	switch {
	case pg.failed:
		return machines.PostgresFailed
	case pg.notReady > 0:
		return "provisioning"
	}
	return machines.PostgresReady
}

// notYours is machines-api's lasting refusal of a call on a service the
// client may only view.
func notYours(id string) error {
	return refusal(http.StatusForbidden, "Managed service "+id+" is not yours: it belongs to your project.")
}

// fakeValkey is a Valkey add-on on the fake machines-api.
type fakeValkey struct {
	// notReady is how many more reads answer it pending.
	notReady int
	failed   bool
}

// fakeServices are the data services of the fake machines-api, which
// fakeMachines embeds.
type fakeServices struct {
	postgres map[string]*fakePostgres
	valkey   map[string]*fakeValkey
	nextID   int
	// serviceDelay is notReady for each new service.
	serviceDelay int
	// failService fails each new service: its status reads failed.
	failService bool
	// loseCreate makes that many creates succeed and answer an error, as
	// when the answer is lost, or machines-api's wait for a Valkey ends
	// first.
	loseCreate int
	// valkeyGoneAtDestroy makes a destroy of a Valkey find it gone, as
	// when another destroy took it between the list and the destroy.
	valkeyGoneAtDestroy bool
	// refuseValkey refuses every Valkey create and makes nothing.
	refuseValkey bool
}

func (f *fakeMachines) ensureServices() {
	if f.postgres == nil {
		f.postgres = map[string]*fakePostgres{}
		f.valkey = map[string]*fakeValkey{}
	}
}

func (f *fakeMachines) lostCreate() bool {
	if f.loseCreate > 0 {
		f.loseCreate--
		return true
	}
	return false
}

func (f *fakeMachines) ListPostgres(context.Context) ([]machines.Postgres, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	var out []machines.Postgres
	for _, pg := range f.postgres {
		x := pg.Postgres
		x.Status = pg.status()
		out = append(out, x)
	}
	slices.SortFunc(out, func(x, y machines.Postgres) int { return strings.Compare(x.ID, y.ID) })
	return out, nil
}

func (f *fakeMachines) GetPostgres(_ context.Context, id string) (*machines.Postgres, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	pg, ok := f.postgres[id]
	if !ok {
		return nil, refusal(http.StatusNotFound, "You have no managed service "+id+" on this platform.")
	}
	out := pg.Postgres
	switch {
	case pg.failed:
		out.Status = machines.PostgresFailed
	case pg.notReady > 0:
		pg.notReady--
		out.Status = "provisioning"
	default:
		out.Status = machines.PostgresReady
	}
	return &out, nil
}

func (f *fakeMachines) CreatePostgres(_ context.Context, in machines.CreatePostgres) (*machines.Postgres, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	f.record("postgres create " + in.Name)
	f.nextID++
	id := fmt.Sprintf("pg%04d", f.nextID)
	f.postgres[id] = &fakePostgres{
		Postgres: machines.Postgres{ID: id, Name: in.Name, Status: "provisioning", CreatedAt: f.now().UTC().Format("2006-01-02T15:04:05.000000000Z")},
		notReady: f.serviceDelay,
		failed:   f.failService,
	}
	if f.lostCreate() {
		return nil, refusal(http.StatusServiceUnavailable, "machines-api could not read or write the cluster's Kubernetes API.")
	}
	out := f.postgres[id].Postgres
	return &out, nil
}

func (f *fakeMachines) DeletePostgres(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	f.record("postgres destroy " + id)
	if pg, ok := f.postgres[id]; ok && pg.viewOnly {
		return notYours(id)
	}
	delete(f.postgres, id)
	return nil
}

func (f *fakeMachines) ListPostgresUsers(_ context.Context, id string) ([]machines.PostgresUser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	pg, ok := f.postgres[id]
	if !ok {
		return nil, refusal(http.StatusNotFound, "You have no managed service "+id+" on this platform.")
	}
	if pg.viewOnly {
		return nil, notYours(id)
	}
	return append([]machines.PostgresUser{{Username: "fly-user", Role: "schema_admin"}}, pg.users...), nil
}

func (f *fakeMachines) CreatePostgresUser(_ context.Context, id string, u machines.PostgresUser) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	f.record("postgres user " + id + " " + u.Username + " " + u.Role)
	pg, ok := f.postgres[id]
	if !ok {
		return refusal(http.StatusNotFound, "You have no managed service "+id+" on this platform.")
	}
	for _, x := range pg.users {
		if x.Username == u.Username {
			if x.Role != u.Role {
				return refusal(http.StatusConflict, "Managed Postgres "+id+" already has the user "+u.Username+".")
			}
			return nil
		}
	}
	pg.users = append(pg.users, u)
	return nil
}

func (f *fakeMachines) ListValkey(context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	var out []string
	for n := range f.valkey {
		out = append(out, n)
	}
	slices.Sort(out)
	return out, nil
}

func (f *fakeMachines) GetValkey(_ context.Context, name string) (*machines.AddOn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	v, ok := f.valkey[name]
	if !ok {
		return nil, &machines.GraphQLError{Operation: "GetAddOn", Message: "You have no managed service " + name + " on this platform.", Code: "DENIED"}
	}
	out := &machines.AddOn{Name: name, Status: machines.AddOnReady}
	switch {
	case v.failed:
		out.Status, out.ErrorMessage = machines.AddOnError, "Valkey database "+name+" has not become ready."
	case v.notReady > 0:
		v.notReady--
		out.Status = "pending"
	}
	return out, nil
}

func (f *fakeMachines) CreateValkey(_ context.Context, name, plan string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	f.record("valkey create " + name)
	if f.refuseValkey {
		return &machines.GraphQLError{Operation: "CreateAddOn", Message: "The name " + name + " is taken.", Code: "DENIED"}
	}
	if _, ok := f.valkey[name]; !ok {
		f.valkey[name] = &fakeValkey{notReady: f.serviceDelay, failed: f.failService}
	}
	if f.lostCreate() {
		return &machines.GraphQLError{Operation: "CreateAddOn", Message: "Valkey database " + name + " is created, but it is not ready yet.", Code: "DENIED"}
	}
	return nil
}

func (f *fakeMachines) DeleteValkey(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	f.record("valkey destroy " + name)
	if _, ok := f.valkey[name]; !ok || f.valkeyGoneAtDestroy {
		delete(f.valkey, name)
		return &machines.GraphQLError{Operation: "DeleteAddOn", Message: "You have no managed service " + name + " on this platform.", Code: "DENIED"}
	}
	delete(f.valkey, name)
	return nil
}

// addLayerServices adds the layer's ready managed Postgres, with the
// members' user, and Valkey, as a build leaves them, and returns the
// parameters of the layer that names them.
func (f *fakeMachines) addLayerServices(layer string) map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureServices()
	f.nextID++
	id := fmt.Sprintf("pg%04d", f.nextID)
	f.postgres[id] = &fakePostgres{
		Postgres: machines.Postgres{ID: id, Name: PostgresName(layer), Status: machines.PostgresReady},
		users:    []machines.PostgresUser{{Username: MemberUser, Role: MemberRole}},
	}
	f.valkey[ValkeyName(layer)] = &fakeValkey{}
	return map[string]string{"schema": schema, "postgres": id, "valkey": ValkeyName(layer)}
}
