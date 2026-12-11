package layer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/holos-run/previews/internal/fly"
	"github.com/holos-run/previews/internal/images"
	"github.com/holos-run/previews/internal/machines"
)

// Error types the workflows tell apart.
const (
	// ErrRefused is machines-api's refusal, which the same call meets again.
	ErrRefused = "Refused"
	// ErrHasMembers is a layer that people's previews still use.
	ErrHasMembers = "LayerHasMembers"
	// ErrNotALayer is an app that is not a persistence layer.
	ErrNotALayer = "NotALayer"
	// ErrNotOnBranch is a commit on none of the fork's holos and holos-*
	// branches.
	ErrNotOnBranch = "CommitNotOnBranch"
	// ErrSetupFailed is a line of the background saying a step failed.
	ErrSetupFailed = "LayerSetupFailed"
	// ErrNotReady is a layer that does not exist or is not marked ready,
	// which no live app joins.
	ErrNotReady = "LayerNotReady"
	// ErrServiceFailed is a layer's data service whose status is failed.
	ErrServiceFailed = "ServiceFailed"
	// ErrServiceGone is a layer of KindLayer whose managed Postgres is gone.
	ErrServiceGone = "LayerServiceGone"
	// ErrBuildRunning is a retire that would destroy the data services a
	// running build of the layer uses.
	ErrBuildRunning = "LayerBuildRunning"
)

// MachinesAPI is what the activities call on machines-api.
type MachinesAPI interface {
	CreateApp(ctx context.Context, in machines.CreateApp) error
	GetApp(ctx context.Context, name string) (*machines.App, error)
	DeleteApp(ctx context.Context, name string) error
	GetSet(ctx context.Context, name string) (*machines.Set, error)
	SetReady(ctx context.Context, name string, ready bool) (*machines.Set, error)
	ListApps(ctx context.Context) ([]string, error)
	ListMachines(ctx context.Context, app string) ([]machines.Machine, error)
	StartMachine(ctx context.Context, app, id string) error
	StopMachine(ctx context.Context, app, id string) error
	Logs(ctx context.Context, app, token string) ([]machines.LogLine, string, error)

	ListPostgres(ctx context.Context) ([]machines.Postgres, error)
	GetPostgres(ctx context.Context, id string) (*machines.Postgres, error)
	CreatePostgres(ctx context.Context, in machines.CreatePostgres) (*machines.Postgres, error)
	DeletePostgres(ctx context.Context, id string) error
	ListPostgresUsers(ctx context.Context, id string) ([]machines.PostgresUser, error)
	CreatePostgresUser(ctx context.Context, id string, u machines.PostgresUser) error
	ListValkey(ctx context.Context) ([]string, error)
	GetValkey(ctx context.Context, name string) (*machines.AddOn, error)
	CreateValkey(ctx context.Context, name, plan string) error
	DeleteValkey(ctx context.Context, name string) error
}

// ImageResolver finds the digest of a fork image.
type ImageResolver interface {
	Resolve(ctx context.Context, name, tag string) (string, error)
	Ref(name, tag, digest string) string
}

// SourceFetcher fetches the fork's deploy files at a commit, and checks
// the commit is on one of the fork's protected branches.
type SourceFetcher interface {
	Verify(ctx context.Context, commit string) (string, error)
	Fetch(ctx context.Context, commit string) (string, error)
}

// FlyRunner runs one fly deploy.
type FlyRunner interface {
	Run(ctx context.Context, root string, d fly.Deploy, token string, beat func(), interval time.Duration) (string, error)
}

// ImageMirror copies a fork image into an app's own repository, the only
// repository machines-api deploys an app's main image from.
type ImageMirror interface {
	Copy(ctx context.Context, app, src, token string, progress func()) (string, string, error)
}

// FreshTokens mints a token for a fly run.
type FreshTokens interface {
	Fresh(ctx context.Context) (string, error)
}

// Activities are the layer workflows' activities. Each is idempotent: run
// again after a failure, it finds what an earlier attempt did and goes on.
type Activities struct {
	Machines MachinesAPI
	Images   ImageResolver
	Source   SourceFetcher
	Fly      FlyRunner
	Tokens   FreshTokens
	// Mirror, when set, copies each deploy's image into the app's own
	// repository first, through machines-api's registry front.
	Mirror ImageMirror
	// Fork finds the fork's default branch head and its alembic files,
	// and Temporal reads earlier builds, for the poll.
	Fork     ForkWatcher
	Temporal WorkflowDescriber
	// Heads, when set, remembers each commit's alembic head.
	Heads *HeadCache
	// Beat is how often a long activity heartbeats.
	Beat time.Duration
	// Now is the clock, time.Now when nil.
	Now func() time.Time
}

func (a *Activities) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *Activities) beat() time.Duration {
	if a.Beat > 0 {
		return a.Beat
	}
	return 15 * time.Second
}

// classify turns machines-api's refusal into a non-retryable error, which
// the same call would meet again, and leaves anything else retryable.
func classify(err error) error {
	if err == nil {
		return nil
	}
	if machines.IsRefused(err) {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrRefused, err)
	}
	return err
}

// CreateApp creates an app of a Holos kind. machines-api answers a repeat
// of the same create with a success.
func (a *Activities) CreateApp(ctx context.Context, in machines.CreateApp) error {
	return classify(a.Machines.CreateApp(ctx, in))
}

// CheckRecordReady succeeds once the app's record is ready: for a layer,
// its set secrets from its data services (or, of KindLayerV1, its own
// CloudNativePG cluster and Valkey); for a layer app, its namespace, actor
// and policies. It fails, to be retried, until then.
func (a *Activities) CheckRecordReady(ctx context.Context, app string) error {
	s, err := a.Machines.GetSet(ctx, app)
	if err != nil {
		return classifyMissing(err)
	}
	if !s.RecordReady {
		return fmt.Errorf("the record of %s is not ready yet (state %q)", app, s.RecordState)
	}
	return nil
}

// classifyMissing is classify, with a missing app retryable: it was just
// created and may not be listed yet.
func classifyMissing(err error) error {
	if machines.IsNotFound(err) {
		return err
	}
	return classify(err)
}

// ResolveImages returns the fork images of commit, pinned by digest, by
// image name. It fails, to be retried, while the fork's workflow has not
// built them yet.
func (a *Activities) ResolveImages(ctx context.Context, commit string) (map[string]string, error) {
	out := map[string]string{}
	for _, la := range LayerApps {
		tag := images.Tag(commit)
		d, err := a.Images.Resolve(ctx, la.Image, tag)
		if err != nil {
			return nil, err
		}
		out[la.Image] = a.Images.Ref(la.Image, tag, d)
	}
	return out, nil
}

// ResolveImageInput is one fork image of a commit.
type ResolveImageInput struct {
	Name   string `json:"name"`
	Commit string `json:"commit"`
}

// ResolveImage returns one fork image of a commit, pinned by digest. It
// fails, to be retried, while the fork's workflow has not built it yet.
func (a *Activities) ResolveImage(ctx context.Context, in ResolveImageInput) (string, error) {
	tag := images.Tag(in.Commit)
	d, err := a.Images.Resolve(ctx, in.Name, tag)
	if err != nil {
		return "", err
	}
	return a.Images.Ref(in.Name, tag, d), nil
}

// VerifyCommit refuses a commit that is on none of the fork's holos and
// holos-* branches, which its ruleset protects and its images workflow builds, and
// returns the branch it is on.
func (a *Activities) VerifyCommit(ctx context.Context, commit string) (string, error) {
	b, err := a.Source.Verify(ctx, commit)
	if errors.Is(err, fly.ErrNotOnBranch) {
		return "", temporal.NewNonRetryableApplicationError(err.Error(), ErrNotOnBranch, err)
	}
	return b, err
}

// DeployInput is one layer app's deploy.
type DeployInput struct {
	Commit string     `json:"commit"`
	Deploy fly.Deploy `json:"deploy"`
}

// DeployResult says when the deploy began, so the build reads only the log
// lines of the boot it started, and whether it changed the app's Machines:
// fly deploy of an image the app already runs may leave them as they were,
// and then nothing boots and logs anew.
type DeployResult struct {
	StartedAt time.Time `json:"started_at"`
	Unchanged bool      `json:"unchanged"`
	// NotStarted is a deploy that left a Machine of the app stopped or
	// suspended: fly deploy updates such a Machine and leaves it so, and
	// machines-api suspends a layer's background while it has no previews.
	NotStarted bool `json:"not_started"`
}

// machineKeys are the app's Machines by ID, with their instance and
// version, and whether any of them is stopped or suspended, which only a
// start brings up.
func (a *Activities) machineKeys(ctx context.Context, app string) (map[string]string, bool, error) {
	ms, err := a.Machines.ListMachines(ctx, app)
	if err != nil {
		return nil, false, err
	}
	out := make(map[string]string, len(ms))
	notStarted := false
	for _, m := range ms {
		out[m.ID] = m.InstanceID + "/" + m.Version
		if m.State == "stopped" || m.State == "suspended" {
			notStarted = true
		}
	}
	return out, notStarted, nil
}

// Deploy runs fly deploy for one layer app with a token minted for it. A
// deploy refused while machines-api copies an image, or that fails for any
// other reason, is retried: fly deploy of the same image again is a no-op
// or a replace.
func (a *Activities) Deploy(ctx context.Context, in DeployInput) (DeployResult, error) {
	started := a.now()
	root, err := a.Source.Fetch(ctx, in.Commit)
	if err != nil {
		return DeployResult{}, err
	}
	before, _, err := a.machineKeys(ctx, in.Deploy.App)
	if err != nil {
		return DeployResult{}, classifyMissing(err)
	}
	tok, err := a.Tokens.Fresh(ctx)
	if err != nil {
		return DeployResult{}, err
	}
	d := in.Deploy
	if a.Mirror != nil {
		dst, digest, err := a.Mirror.Copy(ctx, d.App, d.Image, tok, func() { activity.RecordHeartbeat(ctx) })
		if err != nil {
			return DeployResult{}, err
		}
		activity.GetLogger(ctx).Info("image copied into the app's repository", "app", d.App, "from", d.Image, "to", dst, "digest", digest)
		d.Image = dst
		// The copy may take minutes: fly starts with a token of its own.
		if tok, err = a.Tokens.Fresh(ctx); err != nil {
			return DeployResult{}, err
		}
	}
	activity.GetLogger(ctx).Info("fly deploy", "app", d.App, "image", d.Image)
	_, err = a.Fly.Run(ctx, root, d, tok, func() { activity.RecordHeartbeat(ctx) }, a.beat())
	if err != nil {
		return DeployResult{}, err
	}
	after, notStarted, err := a.machineKeys(ctx, in.Deploy.App)
	if err != nil {
		return DeployResult{}, classifyMissing(err)
	}
	return DeployResult{StartedAt: started, Unchanged: len(before) > 0 && maps.Equal(before, after), NotStarted: notStarted}, nil
}

// WaitLogInput is a log line to wait for.
type WaitLogInput struct {
	App string `json:"app"`
	// Prefix starts the line's message (matchLine).
	Prefix string `json:"prefix"`
	// Fail, when set, starts a message that ends the wait at once with
	// ErrSetupFailed, such as the index watch's failure.
	Fail string `json:"fail,omitempty"`
	// Since skips lines written before it, by an earlier boot. A line with
	// no time is skipped too, since its boot is unknown.
	Since time.Time `json:"since"`
	// After is a logs token to read on from, such as the one a failure
	// carries, so a wait after a restart never reads that failure again.
	After string `json:"after,omitempty"`
}

// matchLine returns the message of msg that starts with prefix: msg itself,
// or what follows a log header that ends in ": ", as Onyx's logger writes
// "NOTICE:  <date> <file> <line>: <message>". A prefix in the middle of a
// sentence does not match.
func matchLine(msg, prefix string) (string, bool) {
	msg = strings.TrimSpace(msg)
	if strings.HasPrefix(msg, prefix) {
		return msg, true
	}
	i := strings.Index(msg, ": "+prefix)
	if i < 0 {
		return "", false
	}
	return msg[i+2:], true
}

// WaitLog reads the app's logs until a line after Since starts with
// Prefix, and returns it. It heartbeats the logs' token, so an attempt
// after a worker restart reads on from where the last stopped. It runs
// until the workflow's timeout.
func (a *Activities) WaitLog(ctx context.Context, in WaitLogInput) (string, error) {
	token := in.After
	if activity.HasHeartbeatDetails(ctx) {
		_ = activity.GetHeartbeatDetails(ctx, &token)
	}
	for {
		lines, next, err := a.Machines.Logs(ctx, in.App, token)
		if err != nil {
			return "", classifyMissing(err)
		}
		for _, l := range lines {
			if l.Time.IsZero() && !in.Since.IsZero() || l.Time.Before(in.Since) {
				continue
			}
			if in.Fail != "" {
				if m, ok := matchLine(l.Message, in.Fail); ok {
					// The details carry the token after this page, from
					// which a later wait reads on.
					return "", temporal.NewNonRetryableApplicationError(fmt.Sprintf("%s logged: %s", in.App, m), ErrSetupFailed, nil, next)
				}
			}
			if m, ok := matchLine(l.Message, in.Prefix); ok {
				return m, nil
			}
		}
		token = next
		activity.RecordHeartbeat(ctx, token)
		if len(lines) == 0 {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(a.idle()):
			}
		}
	}
}

// idle is the pause between empty log reads; machines-api already holds a
// read with nothing new for a while.
func (a *Activities) idle() time.Duration {
	if a.Beat > 0 && a.Beat < time.Second {
		return a.Beat
	}
	return time.Second
}

// RestartApp stops and starts the app's Machines, so the background runs
// its setup and its index watch again and logs their lines anew.
func (a *Activities) RestartApp(ctx context.Context, app string) error {
	ms, err := a.Machines.ListMachines(ctx, app)
	if err != nil {
		return classify(err)
	}
	for _, m := range ms {
		if m.State == "started" {
			if err := a.Machines.StopMachine(ctx, app, m.ID); err != nil {
				return classify(err)
			}
		}
		if err := a.Machines.StartMachine(ctx, app, m.ID); err != nil {
			return classify(err)
		}
	}
	return nil
}

// SetReadyInput marks a layer ready or not.
type SetReadyInput struct {
	Layer string `json:"layer"`
	Ready bool   `json:"ready"`
}

// SetReady marks the layer ready, so that fly kinds show onyx-app
// lists it and people may join it, or not, which closes it to joins.
func (a *Activities) SetReady(ctx context.Context, in SetReadyInput) error {
	_, err := a.Machines.SetReady(ctx, in.Layer, in.Ready)
	return classify(err)
}

// LayerSet is a layer's state as the build, the retire and the watch read
// it.
type LayerSet struct {
	Exists bool `json:"exists"`
	// Kind is the layer's kind, KindLayer or KindLayerV1.
	Kind  string `json:"kind,omitempty"`
	Ready bool   `json:"ready"`
	// LayerApps are the layer's own apps, which the client made.
	LayerApps []string `json:"layer_apps"`
	// Members are the members people made, its previews.
	Members []string `json:"members"`
}

// GetLayer reads the layer's set. A layer that is gone is not an error.
func (a *Activities) GetLayer(ctx context.Context, layer string) (LayerSet, error) {
	s, err := a.Machines.GetSet(ctx, layer)
	switch {
	case machines.IsNotFound(err):
		return LayerSet{}, nil
	case machines.IsRefused(err):
		// machines-api answers the set of an app that no longer exists
		// with the refusal it gives for an app the caller did not create,
		// so as not to say whether it exists. The client created every
		// layer, so one missing from its own apps is gone.
		gone, lerr := a.gone(ctx, layer)
		if lerr != nil {
			return LayerSet{}, lerr
		}
		if gone {
			return LayerSet{}, nil
		}
		return LayerSet{}, classify(err)
	case err != nil:
		return LayerSet{}, classify(err)
	case !IsLayerKind(s.Kind) || s.Root != "":
		return LayerSet{}, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s is an app of kind %s, not a persistence layer", layer, s.Kind), ErrNotALayer, nil)
	}
	return LayerSet{Exists: true, Kind: s.Kind, Ready: s.Ready, LayerApps: s.ClientMembers(), Members: s.PersonMembers()}, nil
}

// gone reports whether app is missing from the client's own apps.
func (a *Activities) gone(ctx context.Context, app string) (bool, error) {
	names, err := a.Machines.ListApps(ctx)
	if err != nil {
		return false, classify(err)
	}
	return !slices.Contains(names, app), nil
}

// DestroyApp asks machines-api to destroy the app. Its refusal of a layer
// with members is retryable here: a layer app being destroyed still counts
// for a moment. The retire bounds the attempts.
func (a *Activities) DestroyApp(ctx context.Context, app string) error {
	err := a.Machines.DeleteApp(ctx, app)
	if machines.IsRefused(err) {
		return temporal.NewApplicationError(err.Error(), ErrRefused, err)
	}
	return err
}

// CheckGone succeeds once the app is gone, and fails, to be retried, until
// then.
func (a *Activities) CheckGone(ctx context.Context, app string) error {
	_, err := a.Machines.GetApp(ctx, app)
	switch {
	case machines.IsNotFound(err):
		return nil
	case err != nil:
		return err
	}
	return fmt.Errorf("%s is still being destroyed", app)
}

// LayerStatus is what the watch decides on.
type LayerStatus struct {
	LayerSet
	// Newest is whether no ready layer was created after this one.
	Newest bool `json:"newest"`
}

// GetLayerStatus reads the layer's set and whether a newer ready layer
// exists among the client's own layers.
func (a *Activities) GetLayerStatus(ctx context.Context, layer string) (LayerStatus, error) {
	ls, err := a.GetLayer(ctx, layer)
	if err != nil || !ls.Exists {
		return LayerStatus{LayerSet: ls}, err
	}
	self, err := a.Machines.GetSet(ctx, layer)
	if machines.IsNotFound(err) || machines.IsRefused(err) {
		// Gone since the read above.
		return LayerStatus{}, nil
	}
	if err != nil {
		return LayerStatus{}, err
	}
	names, err := a.Machines.ListApps(ctx)
	if err != nil {
		return LayerStatus{}, classify(err)
	}
	newest := true
	for _, n := range names {
		if n == layer {
			continue
		}
		s, err := a.Machines.GetSet(ctx, n)
		if machines.IsNotFound(err) || machines.IsRefused(err) {
			// Gone since the list, or being destroyed.
			continue
		}
		if err != nil {
			return LayerStatus{}, classify(err)
		}
		if IsLayerKind(s.Kind) && s.Root == "" && s.Ready && s.CreatedAt.After(self.CreatedAt) {
			newest = false
			break
		}
	}
	return LayerStatus{LayerSet: ls, Newest: newest}, nil
}

// errHasMembers is the retire's refusal of a layer that people use.
func errHasMembers(layer string, members []string) error {
	return temporal.NewNonRetryableApplicationError(
		fmt.Sprintf("Layer %s has %d previews (%s); destroy them first, or wait for the watch to retire it once they are gone.",
			layer, len(members), strings.Join(members, ", ")),
		ErrHasMembers, nil, members)
}

// IsHasMembers reports whether err is the retire's refusal of a layer with
// previews.
func IsHasMembers(err error) bool {
	var ae *temporal.ApplicationError
	return errors.As(err, &ae) && ae.Type() == ErrHasMembers
}
