package layer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/holos-run/previews/internal/alembic"
	"github.com/holos-run/previews/internal/fly"
	"github.com/holos-run/previews/internal/machines"
)

// More error types the poll tells apart.
const (
	// ErrMultipleHeads is a fork commit whose alembic versions have more
	// than one head: the poll builds nothing for it.
	ErrMultipleHeads = "MultipleAlembicHeads"
	// ErrBadHead is a head the build cannot take, such as a revision that
	// is not 12 hex digits, or versions that do not parse.
	ErrBadHead = "BadAlembicHead"
	// ErrRateLimited is GitHub's spent anonymous rate limit; the next poll
	// tries again.
	ErrRateLimited = "GitHubRateLimited"
	// ErrLayerSchema is a layer of the head's name that holds another
	// schema.
	ErrLayerSchema = "LayerOfAnotherSchema"
)

// PollSchemaName is the poll's registered type name, and PollScheduleID
// the ID of the Temporal Schedule that starts it.
const (
	PollSchemaName = "PollSchema"
	PollScheduleID = "poll-schema"
)

// Memo keys a build carries, started by the poll or by the starter, so a
// later poll knows which commit a failed build was for.
const (
	MemoCommit = "commit"
	MemoSchema = "schema"
)

// ForkWatcher finds the fork's default branch head and its alembic files.
type ForkWatcher interface {
	Tip(ctx context.Context) (branch, commit string, err error)
	AlembicVersions(ctx context.Context, commit string) (map[string]string, error)
}

// WorkflowDescriber is the part of the Temporal client the poll reads
// earlier builds and retires with.
type WorkflowDescriber interface {
	DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
}

// HeadCache remembers each commit's alembic head, so a poll of a branch
// that has not moved reads no tarball. It lives as long as the worker
// process; the zero value is ready.
type HeadCache struct {
	mu    sync.Mutex
	heads map[string]string
}

func (c *HeadCache) get(commit string) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	h, ok := c.heads[commit]
	return h, ok
}

func (c *HeadCache) put(commit, head string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.heads == nil || len(c.heads) > 1000 {
		c.heads = map[string]string{}
	}
	c.heads[commit] = head
}

// Head is the fork's default branch head and its alembic head.
type Head struct {
	Branch string `json:"branch"`
	Commit string `json:"commit"`
	Schema string `json:"schema"`
}

// FindHead reads the fork's default branch head commit and the alembic
// head of its backend/alembic/versions/. More than one head is refused,
// non-retryably, as is a spent rate limit, which the next poll meets
// after its reset.
func (a *Activities) FindHead(ctx context.Context) (Head, error) {
	branch, commit, err := a.Fork.Tip(ctx)
	if err != nil {
		return Head{}, classifyGitHub(err)
	}
	h := Head{Branch: branch, Commit: commit}
	if s, ok := a.Heads.get(commit); ok {
		h.Schema = s
		return h, nil
	}
	files, err := a.Fork.AlembicVersions(ctx, commit)
	if err != nil {
		return h, classifyGitHub(err)
	}
	s, err := alembic.Head(files)
	switch {
	case errors.Is(err, alembic.ErrMultipleHeads):
		return h, temporal.NewNonRetryableApplicationError(fmt.Sprintf("%s at %s (%s): %v", fly.VersionsDir, commit, branch, err), ErrMultipleHeads, nil)
	case err != nil:
		return h, temporal.NewNonRetryableApplicationError(fmt.Sprintf("%s at %s (%s): %v", fly.VersionsDir, commit, branch, err), ErrBadHead, nil)
	}
	a.Heads.put(commit, s)
	h.Schema = s
	return h, nil
}

func classifyGitHub(err error) error {
	if errors.Is(err, fly.ErrRateLimited) {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrRateLimited, nil)
	}
	return err
}

// ListReadyLayers returns the client's persistence layers that are marked
// ready, sorted.
func (a *Activities) ListReadyLayers(ctx context.Context) ([]string, error) {
	names, err := a.Machines.ListApps(ctx)
	if err != nil {
		return nil, classify(err)
	}
	var out []string
	for _, n := range names {
		s, err := a.Machines.GetSet(ctx, n)
		if machines.IsNotFound(err) || machines.IsRefused(err) {
			// Gone since the list, or being destroyed.
			continue
		}
		if err != nil {
			return nil, classify(err)
		}
		if IsLayerKind(s.Kind) && s.Root == "" && s.Ready {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out, nil
}

// CheckLayerSchema refuses, with ErrLayerSchema, a layer that exists with
// another schema than the build's. machines-api serves no app's
// parameters, so it asks for the layer's create again: a repeat with the
// same kind and parameters is a success that changes nothing, and one with
// other parameters is refused. The poll calls it only for a layer it just
// found.
func (a *Activities) CheckLayerSchema(ctx context.Context, in BuildInput) error {
	// Read again just before, so a layer retired since the poll's read is
	// not made again here.
	ls, err := a.GetLayer(ctx, in.Layer())
	if err != nil || !ls.Exists {
		return err
	}
	create, err := a.repeatCreate(ctx, ls, in)
	if err != nil {
		return err
	}
	err = a.Machines.CreateApp(ctx, create)
	if machines.IsRefused(err) {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("layer %s is not the layer of schema %s: %v", in.Layer(), in.Schema, err), ErrLayerSchema, err)
	}
	return err
}

// repeatCreate is the create of the layer ls, which exists, for a schema:
// of its own kind, and for a layer of KindLayer with the data services the
// build made for it, as the build created it.
func (a *Activities) repeatCreate(ctx context.Context, ls LayerSet, in BuildInput) (machines.CreateApp, error) {
	create := machines.CreateApp{Name: in.Layer(), Kind: ls.Kind, Params: map[string]string{"schema": in.Schema}}
	if ls.Kind == KindLayerV1 {
		return create, nil
	}
	pg, err := a.findPostgres(ctx, in.Layer())
	if err != nil {
		return create, err
	}
	if pg == nil {
		return create, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("layer %s exists, but its managed Postgres %s is gone; retire the layer and build it again", in.Layer(), PostgresName(in.Layer())),
			ErrServiceGone, nil)
	}
	create.Params["postgres"] = pg.ID
	create.Params["valkey"] = ValkeyName(in.Layer())
	return create, nil
}

// WorkflowState is the latest run of a workflow ID, as the poll reads it.
type WorkflowState struct {
	Exists  bool `json:"exists"`
	Running bool `json:"running"`
	// Failed is a run that failed or timed out.
	Failed bool `json:"failed"`
	// Stopped is a run a person terminated or cancelled.
	Stopped   bool      `json:"stopped"`
	CloseTime time.Time `json:"close_time"`
	// Commit is the commit in the run's memo, which the poll and the
	// starter set; a build started without it has none.
	Commit string `json:"commit,omitempty"`
}

// LayerWorkflows are the latest build, retire and live deploy of a layer.
type LayerWorkflows struct {
	Build  WorkflowState `json:"build"`
	Retire WorkflowState `json:"retire"`
	// Live is the layer's last live deploy, whose memo names the commit
	// it deployed.
	Live WorkflowState `json:"live"`
}

// DescribeLayerWorkflows reads the latest runs of the layer's build,
// retire and live deploy. A run older than the namespace's retention, 3
// days, is not found.
func (a *Activities) DescribeLayerWorkflows(ctx context.Context, layer string) (LayerWorkflows, error) {
	var out LayerWorkflows
	var err error
	if out.Build, err = a.describe(ctx, BuildWorkflowID(layer)); err != nil {
		return out, err
	}
	if out.Retire, err = a.describe(ctx, RetireWorkflowID(layer)); err != nil {
		return out, err
	}
	if out.Live, err = a.describe(ctx, DeployLiveWorkflowID(layer)); err != nil {
		return out, err
	}
	return out, nil
}

func (a *Activities) describe(ctx context.Context, id string) (WorkflowState, error) {
	resp, err := a.Temporal.DescribeWorkflowExecution(ctx, id, "")
	var nf *serviceerror.NotFound
	if errors.As(err, &nf) {
		return WorkflowState{}, nil
	}
	if err != nil {
		return WorkflowState{}, err
	}
	info := resp.GetWorkflowExecutionInfo()
	st := WorkflowState{Exists: true}
	switch info.GetStatus() {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		st.Running = true
	case enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		st.Failed = true
	case enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED:
		st.Stopped = true
	}
	if t := info.GetCloseTime(); t != nil {
		st.CloseTime = t.AsTime()
	}
	if p, ok := info.GetMemo().GetFields()[MemoCommit]; ok {
		_ = converter.GetDefaultDataConverter().FromPayload(p, &st.Commit)
	}
	return st, nil
}

// CheckWorkflowDone succeeds once no run of the workflow ID is running,
// and fails, to be retried, until then.
func (a *Activities) CheckWorkflowDone(ctx context.Context, id string) error {
	st, err := a.describe(ctx, id)
	if err != nil {
		return err
	}
	if st.Running {
		return fmt.Errorf("workflow %s is still running", id)
	}
	return nil
}

// PollInput starts PollSchema. The zero value takes the defaults.
type PollInput struct {
	// RetryFailedAfter is how long a build that failed for the same commit
	// is left before the poll starts it again: 6 hours by default. A new
	// commit on the branch starts it at once.
	RetryFailedAfter time.Duration `json:"retry_failed_after,omitempty"`
	// RetryLiveFailedAfter is how long a live deploy that failed for the
	// same commit is left before the poll starts it again: 20 minutes by
	// default, since a live deploy is one app's deploy, not a layer's
	// build. A new commit starts it at once.
	RetryLiveFailedAfter time.Duration `json:"retry_live_failed_after,omitempty"`
}

// DefaultRetryLiveFailedAfter is PollInput.RetryLiveFailedAfter's default.
const DefaultRetryLiveFailedAfter = 20 * time.Minute

// PollResult is what one poll found and did.
type PollResult struct {
	Head  Head   `json:"head"`
	Layer string `json:"layer"`
	// Started is whether the poll started the layer's build.
	Started bool `json:"started"`
	// Reason says why the poll started the build or left it.
	Reason string `json:"reason"`
	// Watches are the ready layers whose watch the poll started, which
	// had none.
	Watches []string `json:"watches,omitempty"`
	// LiveStarted is whether the poll started the live deploy of the
	// head's ready layer at the head, and LiveReason why or why not.
	LiveStarted bool   `json:"live_started,omitempty"`
	LiveReason  string `json:"live_reason,omitempty"`
}

// decide says whether to start the head's build, and why.
//
//   - A retire or a build of the layer that is running is left alone.
//   - A ready layer needs nothing.
//   - A build a person terminated or cancelled is left stopped, unless the
//     poll started it for an older commit.
//   - A failed build is started again for a new commit, or for a commit
//     its memo does not name, or for the same commit once retryAfter has
//     passed since it closed, so a build that fails is not started again
//     every poll.
//   - A layer whose last build completed but that is not ready is closed to
//     joins by a retire that has not finished; the watch, or a person, sees
//     to it.
//   - Otherwise, no layer, or one retired since its build, it is built.
func decide(ls LayerSet, wf LayerWorkflows, head Head, now time.Time, retryAfter time.Duration) (bool, string) {
	switch {
	case wf.Retire.Running:
		return false, "its retire is running"
	case wf.Build.Running:
		return false, "its build is running"
	case ls.Exists && ls.Ready:
		return false, "it is ready"
	case wf.Build.Stopped:
		if wf.Build.Commit != "" && wf.Build.Commit != head.Commit {
			return true, "its last build was stopped, for commit " + wf.Build.Commit
		}
		return false, "its last build was stopped by a person"
	case wf.Build.Failed:
		if wf.Build.Commit != head.Commit {
			if wf.Build.Commit == "" {
				// A build started without the memo, as by hand before the
				// starter set it, is for no commit the poll knows: it is
				// started again once, now with the memo.
				return true, "its last build failed for a commit not in its memo"
			}
			return true, "its last build failed for commit " + wf.Build.Commit
		}
		if next := wf.Build.CloseTime.Add(retryAfter); now.Before(next) {
			return false, "its last build failed; started again after " + next.UTC().Format(time.RFC3339)
		}
		return true, "its last build failed more than " + retryAfter.String() + " ago"
	case ls.Exists && wf.Build.Exists:
		return false, "it is built but not ready, as a retire left it part way"
	case ls.Exists:
		return true, "it exists but is not ready, with no build on record"
	case wf.Build.Exists:
		return true, "it was retired since its build"
	}
	return true, "it has no layer"
}

// PollSchema is the poll the Schedule poll-schema starts: it builds a
// layer for the alembic head of the fork's default branch when there is
// none, keeps the live app of the head's ready layer at the head
// (decideLive), and makes sure each ready layer has its watch, which
// retires an older layer once it has no members. It never retires
// anything itself.
func PollSchema(ctx workflow.Context, in PollInput) (PollResult, error) {
	retryAfter := in.RetryFailedAfter
	if retryAfter <= 0 {
		retryAfter = 6 * time.Hour
	}
	retryLiveAfter := in.RetryLiveFailedAfter
	if retryLiveAfter <= 0 {
		retryLiveAfter = DefaultRetryLiveFailedAfter
	}
	log := workflow.GetLogger(ctx)
	var out PollResult

	// Each ready layer's watch, started again if it is gone, as for a
	// layer built before the watch existed. A watch that runs is kept.
	var ready []string
	if err := workflow.ExecuteActivity(quick(ctx), a.ListReadyLayers).Get(ctx, &ready); err != nil {
		return out, fmt.Errorf("list the ready layers: %w", err)
	}
	for _, l := range ready {
		started, err := ensureWatch(ctx, l)
		if err != nil {
			return out, err
		}
		if started {
			out.Watches = append(out.Watches, l)
		}
	}

	gctx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: 30 * time.Second, BackoffCoefficient: 2, MaximumAttempts: 3,
			NonRetryableErrorTypes: []string{ErrMultipleHeads, ErrBadHead, ErrRateLimited},
		},
	})
	if err := workflow.ExecuteActivity(gctx, a.FindHead).Get(ctx, &out.Head); err != nil {
		log.Error("no alembic head to build", "error", err)
		return out, fmt.Errorf("find the fork's alembic head: %w", err)
	}
	in2 := BuildInput{Schema: out.Head.Schema, Commit: out.Head.Commit}
	if err := in2.Validate(); err != nil {
		log.Error("the alembic head cannot be built", "head", out.Head, "error", err)
		return out, temporal.NewNonRetryableApplicationError(err.Error(), ErrBadHead, nil)
	}
	out.Layer = in2.Layer()

	var ls LayerSet
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, out.Layer).Get(ctx, &ls); err != nil {
		return out, fmt.Errorf("read the layer %s: %w", out.Layer, err)
	}
	if ls.Exists {
		// The name holds only four hex digits of the revision: a layer of
		// another schema with the same name is refused, loudly.
		if err := workflow.ExecuteActivity(quick(ctx), a.CheckLayerSchema, in2).Get(ctx, nil); err != nil {
			var ae *temporal.ApplicationError
			if errors.As(err, &ae) && ae.Type() == ErrServiceGone {
				log.Error("the head's layer has lost its managed Postgres", "layer", out.Layer, "head", out.Head, "error", err)
			} else {
				log.Error("the head's layer name is taken by another schema", "layer", out.Layer, "head", out.Head, "error", err)
			}
			return out, fmt.Errorf("check the schema of %s: %w", out.Layer, err)
		}
	}
	var wf LayerWorkflows
	if err := workflow.ExecuteActivity(quick(ctx), a.DescribeLayerWorkflows, out.Layer).Get(ctx, &wf); err != nil {
		return out, fmt.Errorf("read the workflows of %s: %w", out.Layer, err)
	}
	start, why := decide(ls, wf, out.Head, workflow.Now(ctx), retryAfter)
	out.Reason = why
	if !start {
		log.Info("no build", "layer", out.Layer, "head", out.Head, "reason", why)
		if ls.Exists && ls.Ready {
			// The head moved and its schema did not, or the layer has no
			// live app yet: the live app is deployed in place of a build.
			if err := pollLive(ctx, &out, ls, wf, retryLiveAfter); err != nil {
				return out, err
			}
		}
		return out, nil
	}
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:            BuildWorkflowID(out.Layer),
		ParentClosePolicy:     enumspb.PARENT_CLOSE_POLICY_ABANDON,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		Memo:                  map[string]any{MemoCommit: in2.Commit, MemoSchema: in2.Schema},
	})
	var started workflow.Execution
	err := workflow.ExecuteChildWorkflow(cctx, BuildLayer, in2).GetChildWorkflowExecution().Get(ctx, &started)
	switch {
	case alreadyStarted(err):
		// Started by hand between the read and the start.
		out.Reason = "its build was started by someone else"
		return out, nil
	case err != nil:
		return out, fmt.Errorf("start the build of %s: %w", out.Layer, err)
	}
	out.Started = true
	log.Info("build started", "layer", out.Layer, "head", out.Head, "reason", why, "run", started.RunID)
	return out, nil
}

// pollLive starts the live deploy of the head's ready layer at the head
// when decideLive says so.
func pollLive(ctx workflow.Context, out *PollResult, ls LayerSet, wf LayerWorkflows, retryAfter time.Duration) error {
	log := workflow.GetLogger(ctx)
	start, why := decideLive(out.Layer, ls, wf, out.Head, workflow.Now(ctx), retryAfter)
	out.LiveReason = why
	if !start {
		log.Info("no live deploy", "layer", out.Layer, "head", out.Head, "reason", why)
		return nil
	}
	in := DeployLiveInput{Layer: out.Layer, Commit: out.Head.Commit}
	var started workflow.Execution
	err := workflow.ExecuteChildWorkflow(liveChild(ctx, out.Layer, in.Commit), DeployLive, in).GetChildWorkflowExecution().Get(ctx, &started)
	switch {
	case alreadyStarted(err):
		out.LiveReason = "its live deploy was started by someone else"
		return nil
	case err != nil:
		return fmt.Errorf("start the live deploy of %s: %w", out.Layer, err)
	}
	out.LiveStarted = true
	log.Info("live deploy started", "layer", out.Layer, "head", out.Head, "reason", why, "run", started.RunID)
	return nil
}

// ensureWatch starts the layer's watch unless one runs, and reports
// whether it started one.
func ensureWatch(ctx workflow.Context, layer string) (bool, error) {
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:            WatchWorkflowID(layer),
		ParentClosePolicy:     enumspb.PARENT_CLOSE_POLICY_ABANDON,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
	})
	var started workflow.Execution
	err := workflow.ExecuteChildWorkflow(cctx, WatchLayer, WatchInput{Layer: layer}).GetChildWorkflowExecution().Get(ctx, &started)
	switch {
	case alreadyStarted(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("start the watch of %s: %w", layer, err)
	}
	workflow.GetLogger(ctx).Info("watch started", "layer", layer)
	return true, nil
}

// alreadyStarted reports whether a child's start met a running workflow of
// its ID: the SDK's error, or the service's, as the test suite gives it.
func alreadyStarted(err error) bool {
	var child *temporal.ChildWorkflowExecutionAlreadyStartedError
	var svc *serviceerror.WorkflowExecutionAlreadyStarted
	return errors.As(err, &child) || errors.As(err, &svc)
}
