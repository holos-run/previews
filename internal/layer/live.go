package layer

import (
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/holos-run/previews/internal/fly"
	"github.com/holos-run/previews/internal/machines"
)

// DeployLiveName is the live deploy's registered type name.
const DeployLiveName = "DeployLive"

// DeployLiveResult is what DeployLive deployed.
type DeployLiveResult struct {
	App    string `json:"app"`
	Commit string `json:"commit"`
	// Branch is the fork's protected branch the commit is on.
	Branch string `json:"branch"`
	// Image is the fork's backend image of the commit, by digest, which
	// the deploy copied into the app's own repository.
	Image string `json:"image"`
	// Unchanged is a deploy that left the app's Machine as it was, as a
	// deploy of the image it already runs may.
	Unchanged bool `json:"unchanged"`
	// NotStarted is a deploy that left the Machine suspended or stopped,
	// as fly deploy leaves a live app asleep: its next request wakes it on
	// the new version.
	NotStarted bool `json:"not_started"`
}

// DeployLive deploys the layer's live app, <layer>-live of kind onyx-live,
// at a commit of the fork: Onyx as a preview runs it, joined to the layer,
// at the head of the fork's default branch, so the demo shows the version
// the previews come from. The build starts it once the layer is ready,
// and the poll starts it again when the head moves and its schema does
// not. Each step is idempotent, so a second run for the same commit
// changes nothing.
//
//  1. Check the commit is on the fork's holos or a holos-* branch.
//  2. Refuse a layer that is not ready: no preview joins one either.
//  3. Create the live app, of kind onyx-live, joined to the layer, and
//     wait for its record.
//  4. Find the fork's onyx-backend image of the commit, waiting while it
//     builds.
//  5. Copy it into the app's own repository and fly deploy it with the
//     fork's fly.preview.toml at the commit.
func DeployLive(ctx workflow.Context, in DeployLiveInput) (DeployLiveResult, error) {
	if err := in.Validate(); err != nil {
		return DeployLiveResult{}, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidInput", nil)
	}
	app := AppName(in.Layer, Live)
	out := DeployLiveResult{App: app, Commit: in.Commit}
	// 1.
	if err := workflow.ExecuteActivity(quick(ctx), a.VerifyCommit, in.Commit).Get(ctx, &out.Branch); err != nil {
		return out, fmt.Errorf("check commit %s: %w", in.Commit, err)
	}
	// 2.
	var ls LayerSet
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, in.Layer).Get(ctx, &ls); err != nil {
		return out, fmt.Errorf("read the layer %s: %w", in.Layer, err)
	}
	if !ls.Exists || !ls.Ready {
		return out, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("layer %s is not ready, so its live app %s is not deployed; the build deploys it once the layer is ready", in.Layer, app),
			ErrNotReady, nil)
	}
	// 3.
	if err := workflow.ExecuteActivity(quick(ctx), a.CreateApp, machines.CreateApp{
		Name: app, Kind: KindLive, Root: in.Layer,
	}).Get(ctx, nil); err != nil {
		return out, fmt.Errorf("create the live app %s: %w", app, err)
	}
	if err := workflow.ExecuteActivity(polling(ctx, 10*time.Second, recordWait), a.CheckRecordReady, app).Get(ctx, nil); err != nil {
		return out, fmt.Errorf("wait for the live app %s: %w", app, err)
	}
	// 4.
	if err := workflow.ExecuteActivity(polling(ctx, time.Minute, imageWait), a.ResolveImage,
		ResolveImageInput{Name: LiveApp.Image, Commit: in.Commit}).Get(ctx, &out.Image); err != nil {
		return out, fmt.Errorf("find the fork's %s image for %s: %w", LiveApp.Image, in.Commit, err)
	}
	// 5.
	d := fly.Deploy{App: app, Dir: LiveApp.Dir, Config: LiveApp.Config, Image: out.Image}
	var res DeployResult
	if err := workflow.ExecuteActivity(deploying(ctx), a.Deploy, DeployInput{Commit: in.Commit, Deploy: d}).Get(ctx, &res); err != nil {
		return out, fmt.Errorf("deploy %s: %w", app, err)
	}
	out.Unchanged, out.NotStarted = res.Unchanged, res.NotStarted
	workflow.GetLogger(ctx).Info("live app deployed", "app", app, "commit", in.Commit, "unchanged", res.Unchanged, "not_started", res.NotStarted)
	return out, nil
}

// liveChild is the options of a live deploy the build or the poll starts:
// under the layer's live deploy ID, so a second start attaches rather than
// deploys twice, left running if the starter closes, and with the commit
// in its memo, which is how the poll knows what the live app runs.
func liveChild(ctx workflow.Context, layer, commit string) workflow.Context {
	return workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:            DeployLiveWorkflowID(layer),
		ParentClosePolicy:     enumspb.PARENT_CLOSE_POLICY_ABANDON,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		Memo:                  map[string]any{MemoCommit: commit},
	})
}

// deployLive runs the layer's live deploy at commit as a child and waits
// for it. A live deploy of the layer already running, started by the poll
// or by hand, is left to finish, and deployLive returns nil for it.
func deployLive(ctx workflow.Context, layer, commit string) (*DeployLiveResult, error) {
	f := workflow.ExecuteChildWorkflow(liveChild(ctx, layer, commit), DeployLive, DeployLiveInput{Layer: layer, Commit: commit})
	if err := f.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
		if alreadyStarted(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("start the live deploy of %s: %w", layer, err)
	}
	var res DeployLiveResult
	if err := f.Get(ctx, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

// decideLive says whether the poll starts the live deploy of a ready layer
// at the head, and why. The commit the live app runs is the one in the
// memo of the layer's last live deploy that completed.
//
//   - A build, a retire or a live deploy of the layer that is running is
//     left alone: a live deploy never runs beside a build of its layer.
//   - A live app whose last deploy completed at the head needs nothing.
//   - A live deploy a person terminated or cancelled is left stopped,
//     unless it was for an older commit.
//   - A failed live deploy is started again for a new commit, or for the
//     same commit once retryAfter (PollInput.RetryLiveFailedAfter, 20
//     minutes by default) has passed since it closed.
//   - Otherwise, no live app, one gone since its deploy, one at another
//     commit, or one whose deploy is no longer on record (the namespace
//     keeps a closed workflow for 3 days), it is deployed. A deploy of the
//     image the app already runs changes nothing.
func decideLive(layer string, ls LayerSet, wf LayerWorkflows, head Head, now time.Time, retryAfter time.Duration) (bool, string) {
	app := AppName(layer, Live)
	exists := false
	for _, n := range ls.LayerApps {
		if n == app {
			exists = true
		}
	}
	live := wf.Live
	switch {
	case !ls.Exists || !ls.Ready:
		return false, "the layer is not ready"
	case wf.Retire.Running:
		return false, "the layer's retire is running"
	case wf.Build.Running:
		return false, "the layer's build is running"
	case live.Running:
		return false, "its live deploy is running"
	case live.Stopped:
		if live.Commit != "" && live.Commit != head.Commit {
			return true, "its last live deploy was stopped, for commit " + live.Commit
		}
		return false, "its last live deploy was stopped by a person"
	case live.Failed:
		if live.Commit != head.Commit {
			if live.Commit == "" {
				return true, "its last live deploy failed for a commit not in its memo"
			}
			return true, "its last live deploy failed for commit " + live.Commit
		}
		if next := live.CloseTime.Add(retryAfter); now.Before(next) {
			return false, "its last live deploy failed; started again after " + next.UTC().Format(time.RFC3339)
		}
		return true, "its last live deploy failed more than " + retryAfter.String() + " ago"
	case live.Exists && exists && live.Commit == head.Commit:
		return false, "its live app runs the head"
	case live.Exists && !exists:
		return true, "its live app is gone since its last deploy"
	case live.Exists && live.Commit == "":
		return true, "its live app's commit is not in its last deploy's memo"
	case live.Exists:
		return true, "its live app runs commit " + live.Commit
	case exists:
		return true, "its live app's last deploy is not on record"
	}
	return true, "it has no live app"
}
