package layer

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/holos-run/previews/internal/fly"
	"github.com/holos-run/previews/internal/images"
	"github.com/holos-run/previews/internal/machines"
)

// fakeApp is an app record on the fake machines-api.
type fakeApp struct {
	kind, root string
	params     map[string]string
	client     bool // made by the creator client
	created    time.Time
	readyAt    *time.Time
	// notReady is how many more GetSet reads answer record_ready false.
	notReady int
	// goneAfter is how many more GetApp reads find a destroyed app.
	destroying bool
	goneAfter  int
}

// fakeMachines is machines-api in memory, with the set extension and the
// destroy refusal of a root with members.
type fakeMachines struct {
	fakeServices
	mu    sync.Mutex
	apps  map[string]*fakeApp
	logs  map[string][]machines.LogLine
	calls []string
	// recordDelay is notReady for each new record.
	recordDelay int
	// refuseCreate refuses every create with a sentence.
	refuseCreate string
	// onSetReady runs after a SetReady, for a race in a test.
	onSetReady func(name string, ready bool)
	// onDestroy runs at a destroy, with the lock held, for a race in a
	// test: it may change apps directly.
	onDestroy func(name string)
	now       func() time.Time
	// destroyedAt is when the first destroy was asked, by now.
	destroyedAt time.Time
	// failDelete fails that many destroys of an app with a 503.
	failDelete map[string]int
	// instance counts each app's boots, its Machine's instance.
	instance map[string]int
	// suspended apps have their Machine suspended: a deploy updates it
	// without a boot, and a start boots it.
	suspended map[string]bool
	// quiet keeps the background from logging the index line at boot.
	quiet bool
	// indexFails makes the background's first boots log an index failure.
	indexFails int
	// later answers that many of the next creates, set reads and app
	// lists with machines-api's refusal for a moment (refusalLater), only
	// those whose call begins with laterOnly when it is set, and only once
	// laterAfter of them have been answered.
	later      int
	laterOnly  string
	laterAfter int
}

func newFakeMachines() *fakeMachines {
	return &fakeMachines{apps: map[string]*fakeApp{}, logs: map[string][]machines.LogLine{}, now: time.Now,
		failDelete: map[string]int{}, instance: map[string]int{}, suspended: map[string]bool{}}
}

func (f *fakeMachines) record(call string) { f.calls = append(f.calls, call) }

func refusal(status int, msg string) error {
	return &machines.Error{Method: "X", Path: "/", Status: status, Message: msg}
}

// refusalLater is machines-api's refusal of a call it could not answer for
// a moment, a 403 with a Retry-After.
func refusalLater() error {
	return &machines.Error{Method: "X", Path: "/", Status: http.StatusForbidden, RetryAfter: time.Minute,
		Message: "machines-api could not read or write the platform's app records in the cluster's Kubernetes API. Try again in a minute."}
}

// temporary reports whether the call is answered with refusalLater.
func (f *fakeMachines) temporary(call string) bool {
	if f.later <= 0 || !strings.HasPrefix(call, f.laterOnly) {
		return false
	}
	if f.laterAfter > 0 {
		f.laterAfter--
		return false
	}
	f.later--
	f.record("later " + call)
	return true
}

func notFound(name string) error { return refusal(http.StatusNotFound, "App "+name+" not found.") }

func (f *fakeMachines) members(root string) []machines.Member {
	var out []machines.Member
	for n, a := range f.apps {
		if a.root == root && !a.destroying {
			out = append(out, machines.Member{Name: n, Kind: a.kind, Serves: a.kind == KindLayerApp, CreatorClient: a.client, RecordReady: a.notReady == 0})
		}
	}
	slices.SortFunc(out, func(a, b machines.Member) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// addPerson adds a preview a person made in root.
func (f *fakeMachines) addPerson(name, root string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.apps[name] = &fakeApp{kind: "onyx-app", root: root, created: f.now()}
}

func (f *fakeMachines) remove(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.apps, name)
}

func (f *fakeMachines) exists(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.apps[name]
	return ok
}

func (f *fakeMachines) callsLike(prefix string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		if strings.HasPrefix(c, prefix) {
			out = append(out, c)
		}
	}
	return out
}

func (f *fakeMachines) CreateApp(_ context.Context, in machines.CreateApp) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("create " + in.Name)
	if f.temporary("create " + in.Name) {
		return refusalLater()
	}
	if f.refuseCreate != "" {
		return refusal(http.StatusUnprocessableEntity, f.refuseCreate)
	}
	if a, ok := f.apps[in.Name]; ok {
		if a.kind != in.Kind || a.root != in.Root || !maps.Equal(a.params, in.Params) {
			return refusal(http.StatusConflict, "App "+in.Name+" exists with another kind, root or parameters.")
		}
		return nil
	}
	if in.Root != "" {
		if _, ok := f.apps[in.Root]; !ok {
			return refusal(http.StatusUnprocessableEntity, "Root "+in.Root+" is not a live root.")
		}
	}
	f.apps[in.Name] = &fakeApp{kind: in.Kind, root: in.Root, params: in.Params, client: true, created: f.now(), notReady: f.recordDelay}
	return nil
}

func (f *fakeMachines) GetApp(_ context.Context, name string) (*machines.App, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.apps[name]
	if !ok {
		return nil, notFound(name)
	}
	if a.destroying {
		if a.goneAfter <= 0 {
			delete(f.apps, name)
			return nil, notFound(name)
		}
		a.goneAfter--
	}
	return &machines.App{Name: name, Status: "deployed"}, nil
}

func (f *fakeMachines) DeleteApp(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("destroy " + name)
	if f.onDestroy != nil {
		f.onDestroy(name)
	}
	if f.failDelete[name] > 0 {
		f.failDelete[name]--
		return refusal(http.StatusServiceUnavailable, "machines-api could not reach the cluster's Kubernetes API.")
	}
	if f.destroyedAt.IsZero() {
		f.destroyedAt = f.now()
	}
	a, ok := f.apps[name]
	if !ok {
		return nil
	}
	if m := f.members(name); len(m) > 0 {
		names := make([]string, len(m))
		for i := range m {
			names[i] = m[i].Name
		}
		return refusal(http.StatusForbidden, fmt.Sprintf("App %s has %d members in its set (%s); destroy them first.", name, len(m), strings.Join(names, ", ")))
	}
	a.destroying, a.goneAfter = true, 1
	return nil
}

func (f *fakeMachines) set(name string, a *fakeApp) *machines.Set {
	s := &machines.Set{Name: name, Kind: a.kind, Root: a.root, CreatedAt: a.created, RecordReady: a.notReady == 0, RecordState: "ACTIVE", Members: []machines.Member{}}
	if a.notReady > 0 {
		s.RecordState = "IN_PROGRESS"
	}
	if a.root == "" {
		s.Members = f.members(name)
		s.ReadyAt = a.readyAt
		s.Ready = a.readyAt != nil
	}
	return s
}

func (f *fakeMachines) GetSet(_ context.Context, name string) (*machines.Set, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.temporary("set " + name) {
		return nil, refusalLater()
	}
	a, ok := f.apps[name]
	if !ok || a.destroying {
		// As machines-api answers the set of an app that is gone: the
		// refusal of an app the caller did not create.
		return nil, refusal(http.StatusForbidden, "A person's token reaches only the apps the person created with the Machines service, and app "+name+" is not one of them.")
	}
	s := f.set(name, a)
	if a.notReady > 0 {
		a.notReady--
	}
	return s, nil
}

func (f *fakeMachines) SetReady(_ context.Context, name string, ready bool) (*machines.Set, error) {
	f.mu.Lock()
	f.record(fmt.Sprintf("ready %s %v", name, ready))
	a, ok := f.apps[name]
	if !ok {
		f.mu.Unlock()
		return nil, notFound(name)
	}
	if !a.client || a.root != "" {
		f.mu.Unlock()
		return nil, refusal(http.StatusForbidden, name+" is not a root the client made.")
	}
	switch {
	case ready && a.readyAt == nil:
		t := f.now()
		a.readyAt = &t
	case !ready:
		a.readyAt = nil
	}
	s := f.set(name, a)
	hook := f.onSetReady
	f.mu.Unlock()
	if hook != nil {
		hook(name, ready)
	}
	return s, nil
}

func (f *fakeMachines) ListApps(context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.temporary("list") {
		return nil, refusalLater()
	}
	var out []string
	for n, a := range f.apps {
		if a.client {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (f *fakeMachines) ListMachines(_ context.Context, app string) ([]machines.Machine, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.instance[app]
	if n == 0 {
		return nil, nil
	}
	state := "started"
	if f.suspended[app] {
		state = "suspended"
	}
	return []machines.Machine{{ID: "m1", State: state, InstanceID: fmt.Sprint("i", n), Version: "v1"}}, nil
}

// boot is a boot of the app's Machine: the background logs its setup and,
// unless quiet, the index watch's line.
func (f *fakeMachines) boot(app string) {
	f.instance[app]++
	if !strings.HasSuffix(app, "-"+Background) {
		return
	}
	now := time.Now()
	add := func(msg string) { f.logs[app] = append(f.logs[app], machines.LogLine{Time: now, Message: msg}) }
	add("INFO alembic upgrade head")
	add("NOTICE:  12/05/2026 02:00:23 PM  holos_layer_setup.py  80: " + LineProviderSet + " anthropic claude-haiku-5-5.")
	add("NOTICE:  12/05/2026 02:00:23 PM  holos_layer_setup.py  90: " + LineConnector + " https://holos.run/docs/.")
	add("NOTICE:  12/05/2026 02:00:23 PM  holos_layer_setup.py  95: " + LineSetupDone)
	switch {
	case f.indexFails > 0:
		f.indexFails--
		add("NOTICE:  12/05/2026 02:01:00 PM  holos_layer_watch.py  40: " + LineIndexFailed + " connection refused.")
	case !f.quiet:
		add(LineIndexed + " 42 documents.")
	}
}

func (f *fakeMachines) StartMachine(_ context.Context, app, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("start " + app)
	delete(f.suspended, app)
	f.boot(app)
	return nil
}

func (f *fakeMachines) StopMachine(_ context.Context, app, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("stop " + app)
	return nil
}

func (f *fakeMachines) appendLog(app string, at time.Time, msg string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logs[app] = append(f.logs[app], machines.LogLine{Time: at, Message: msg})
}

// Logs pages by index: the token is the count already read.
func (f *fakeMachines) Logs(_ context.Context, app, token string) ([]machines.LogLine, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.apps[app]; !ok {
		return nil, token, notFound(app)
	}
	var from int
	fmt.Sscan(token, &from)
	lines := f.logs[app]
	if from > len(lines) {
		from = len(lines)
	}
	return slices.Clone(lines[from:]), fmt.Sprint(len(lines)), nil
}

// fakeImages builds every image after notBuilt resolves.
type fakeImages struct {
	mu       sync.Mutex
	notBuilt int
	resolves int
}

func (f *fakeImages) Resolve(_ context.Context, name, tag string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resolves++
	if f.notBuilt > 0 {
		f.notBuilt--
		return "", fmt.Errorf("ghcr.io/holos-run/%s:%s: %w", name, tag, images.ErrNotBuilt)
	}
	return "sha256:" + strings.Repeat("0", 60) + fmt.Sprintf("%04d", len(name)), nil
}

func (f *fakeImages) Ref(name, tag, digest string) string {
	return "ghcr.io/holos-run/" + name + ":" + tag + "@" + digest
}

type fakeSource struct{}

// offBranch is a commit on no protected branch.
const offBranch = "dddddddddddddddddddddddddddddddddddddddd"

func (fakeSource) Verify(_ context.Context, commit string) (string, error) {
	if commit == offBranch {
		return "", fmt.Errorf("commit %s: %w", commit, fly.ErrNotOnBranch)
	}
	return "holos-2026-12-04", nil
}

func (fakeSource) Fetch(_ context.Context, commit string) (string, error) {
	return "/src/" + commit, nil
}

type fakeTokens struct{}

func (fakeTokens) Fresh(context.Context) (string, error) { return "tok", nil }

// fakeFly deploys onto the fake machines-api. A deploy boots the app's
// Machine, unless it deploys the image the app already runs and
// rebootOnSame is false, as fly may leave an unchanged Machine alone.
type fakeFly struct {
	mu           sync.Mutex
	m            *fakeMachines
	failures     map[string]int // app -> failures before a success
	deploys      []string
	images       map[string]string
	rebootOnSame bool
}

func (f *fakeFly) Run(_ context.Context, root string, d fly.Deploy, token string, beat func(), _ time.Duration) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if beat != nil {
		beat()
	}
	f.deploys = append(f.deploys, d.App)
	if f.failures[d.App] > 0 {
		f.failures[d.App]--
		return "", fmt.Errorf("fly deploy of %s failed: exit status 1: Error: the image is still being copied into the app's repository; deploy again in a minute", d.App)
	}
	if !strings.HasPrefix(d.Image, "machines-api.test/"+d.App+":sha-") {
		return "", fmt.Errorf("image %q is not from the app's own repository", d.Image)
	}
	if f.images == nil {
		f.images = map[string]string{}
	}
	same := f.images[d.App] == d.Image
	f.images[d.App] = d.Image
	if same && !f.rebootOnSame {
		return "deployed, nothing changed", nil
	}
	f.m.mu.Lock()
	defer f.m.mu.Unlock()
	if f.m.suspended[d.App] {
		// fly deploy updates a suspended Machine and leaves it suspended:
		// a new instance that does not boot.
		f.m.instance[d.App]++
		return "deployed", nil
	}
	f.m.boot(d.App)
	return "deployed", nil
}

func (f *fakeFly) count(app string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, d := range f.deploys {
		if d == app {
			n++
		}
	}
	return n
}

// fakeMirror copies an image into the app's repository on a fake front.
type fakeMirror struct {
	mu     sync.Mutex
	copies []string
}

func (f *fakeMirror) Copy(_ context.Context, app, src, token string, progress func()) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !strings.HasPrefix(src, "ghcr.io/holos-run/") || !strings.Contains(src, "@sha256:") {
		return "", "", fmt.Errorf("unpinned source %q", src)
	}
	if progress != nil {
		progress()
	}
	f.copies = append(f.copies, app)
	tag := strings.SplitN(strings.SplitN(src, "@", 2)[0], ":", 2)[1]
	return "machines-api.test/" + app + ":" + tag, "sha256:" + strings.Repeat("1", 64), nil
}
