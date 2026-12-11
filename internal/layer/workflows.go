package layer

import (
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/holos-run/previews/internal/fly"
	"github.com/holos-run/previews/internal/machines"
)

// The registered type names, which the starter CLI uses.
const (
	BuildLayerName  = "BuildLayer"
	RetireLayerName = "RetireLayer"
	WatchLayerName  = "WatchLayer"
)

// a is the activities' receiver for ExecuteActivity: the worker registers
// the real struct, and method values on a nil pointer name them.
var a *Activities

// Timeouts of the build's steps, long enough for the live proof's times
// with room: a record ready in under a minute, the OpenSearch image copied
// in 100 s and deployed in 266 s, the background's setup two minutes after
// its deploy.
var (
	recordWait = 20 * time.Minute
	// serviceWait is longer than the 30 minutes after which machines-api
	// reads a data service that is not ready as failed.
	serviceWait = 40 * time.Minute
	imageWait   = 2 * time.Hour
	deployWait  = 90 * time.Minute
	setupWait   = 30 * time.Minute
	indexWait   = 60 * time.Minute
)

func quick(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        5 * time.Second,
			BackoffCoefficient:     2,
			MaximumInterval:        time.Minute,
			MaximumAttempts:        20,
			NonRetryableErrorTypes: []string{ErrRefused, ErrNotALayer, ErrNotOnBranch},
		},
	})
}

// polling retries a check every interval until within.
func polling(ctx workflow.Context, interval, within time.Duration) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    2 * time.Minute,
		ScheduleToCloseTimeout: within,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        interval,
			BackoffCoefficient:     1.5,
			MaximumInterval:        3 * interval,
			NonRetryableErrorTypes: []string{ErrRefused, ErrNotALayer},
		},
	})
}

// servicing is quick for the calls that make a data service: machines-api
// holds a Valkey's create, and a Postgres user's, up to a few minutes while
// it waits for them.
func servicing(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 6 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        5 * time.Second,
			BackoffCoefficient:     2,
			MaximumInterval:        time.Minute,
			MaximumAttempts:        20,
			NonRetryableErrorTypes: []string{ErrRefused},
		},
	})
}

func deploying(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    20 * time.Minute,
		ScheduleToCloseTimeout: deployWait,
		HeartbeatTimeout:       2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    30 * time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    2 * time.Minute,
			MaximumAttempts:    10,
		},
	})
}

func waitingLog(ctx workflow.Context, within time.Duration) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    within,
		ScheduleToCloseTimeout: within,
		HeartbeatTimeout:       2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    10 * time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
		},
	})
}

// BuildResult is what BuildLayer returns.
type BuildResult struct {
	Layer string `json:"layer"`
	// Branch is the fork's protected branch the commit is on.
	Branch string `json:"branch"`
	// Images are the fork images the layer's apps run, by image name.
	Images map[string]string `json:"images"`
	// Lines are the background's lines the build waited for.
	Lines []string `json:"lines"`
	// Live is the layer's live app the build deployed at its commit, and
	// LiveError why its deploy failed, which fails no build: the layer is
	// ready, and the poll starts the live deploy again once
	// PollInput.RetryLiveFailedAfter, 20 minutes by default, has passed.
	Live      string `json:"live,omitempty"`
	LiveError string `json:"live_error,omitempty"`
}

// BuildLayer builds a persistence layer for a schema revision, started by
// hand (interview Q19). Each step is an activity that is retried where it
// failed, and each is idempotent, so the workflow started again for the
// same layer goes through the steps that are done.
//
//  1. Find or create the layer's managed Postgres, with the members' user
//     in its spec, and its Valkey add-on, and wait for both to be ready; a
//     failed one fails the build. Then create the onyx-root-v2 app, the
//     layer, named after the revision, naming both. A rebuild of a layer
//     of the first kind, onyx-root, makes no service and keeps its kind.
//  2. Wait for the layer's record, which moves the services' credentials
//     into its set secrets; create the three layer apps' records and wait
//     for them.
//     A rebuild of a ready layer with no previews closes it to joins
//     until step 6: machines-api keeps the background of a layer the
//     client has not marked ready running, so its setup is not cut by the
//     idle suspend, and no preview joins a layer half rebuilt. A build
//     that fails opens it again.
//  3. Find the fork's images for the commit, waiting while they build.
//  4. fly deploy the three apps from the fork at the commit: RustFS,
//     OpenSearch, then the background.
//  5. Wait for the background's lines: its setup (alembic upgrade head,
//     setup_onyx and the bucket), the Anthropic provider with the
//     placeholder key, the holos.run web connector, then the first index.
//  6. Mark the layer ready, so fly kinds show onyx-app lists it.
//  7. Start the layer's watch, which retires it once a newer layer is
//     ready and its last preview is gone.
//  8. Deploy the layer's live app, <layer>-live, at the commit
//     (DeployLive), as a child under the layer's live deploy ID. Its
//     failure is logged and returned in the result, and fails no build:
//     the poll starts it again 20 minutes later. A cancel of the build
//     during this step cancels the build.
func BuildLayer(ctx workflow.Context, in BuildInput) (out BuildResult, err error) {
	if err := in.Validate(); err != nil {
		return BuildResult{}, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidInput", nil)
	}
	log := workflow.GetLogger(ctx)
	layer := in.Layer()
	out = BuildResult{Layer: layer}

	// The commit must be on a protected holos or holos-* branch of the fork, whose
	// images its workflow builds; checked before anything is made.
	var branch string
	if err := workflow.ExecuteActivity(quick(ctx), a.VerifyCommit, in.Commit).Get(ctx, &branch); err != nil {
		return out, fmt.Errorf("check commit %s: %w", in.Commit, err)
	}
	out.Branch = branch

	// 1.
	var existing LayerSet
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, layer).Get(ctx, &existing); err != nil {
		return out, fmt.Errorf("read the layer %s: %w", layer, err)
	}
	create := machines.CreateApp{Name: layer, Kind: KindLayer, Params: map[string]string{"schema": in.Schema}}
	if existing.Exists && existing.Kind == KindLayerV1 {
		create.Kind = KindLayerV1
	} else {
		pg, vk, err := ensureServices(ctx, layer)
		if err != nil {
			return out, err
		}
		create.Params["postgres"] = pg
		create.Params["valkey"] = vk
	}
	if err := workflow.ExecuteActivity(quick(ctx), a.CreateApp, create).Get(ctx, nil); err != nil {
		return out, fmt.Errorf("create the layer %s: %w", layer, err)
	}
	// 2.
	if err := workflow.ExecuteActivity(polling(ctx, 10*time.Second, recordWait), a.CheckRecordReady, layer).Get(ctx, nil); err != nil {
		return out, fmt.Errorf("wait for the layer %s's record: %w", layer, err)
	}
	for _, la := range LayerApps {
		app := AppName(layer, la.Suffix)
		if err := workflow.ExecuteActivity(quick(ctx), a.CreateApp, machines.CreateApp{
			Name: app, Kind: KindLayerApp, Root: layer,
		}).Get(ctx, nil); err != nil {
			return out, fmt.Errorf("create the layer app %s: %w", app, err)
		}
	}
	for _, la := range LayerApps {
		app := AppName(layer, la.Suffix)
		if err := workflow.ExecuteActivity(polling(ctx, 10*time.Second, recordWait), a.CheckRecordReady, app).Get(ctx, nil); err != nil {
			return out, fmt.Errorf("wait for the layer app %s: %w", app, err)
		}
	}
	// A rebuild of a ready layer with no previews: closed to joins while
	// it builds, and opened again if the build fails.
	var ls LayerSet
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, layer).Get(ctx, &ls); err != nil {
		return out, fmt.Errorf("read the layer %s: %w", layer, err)
	}
	if ls.Ready && len(ls.Members) == 0 {
		if err := workflow.ExecuteActivity(quick(ctx), a.SetReady, SetReadyInput{Layer: layer, Ready: false}).Get(ctx, nil); err != nil {
			return out, fmt.Errorf("close %s to joins for its rebuild: %w", layer, err)
		}
		log.Info("closed the layer to joins for its rebuild", "layer", layer)
		defer func() {
			if err == nil {
				return
			}
			dctx, _ := workflow.NewDisconnectedContext(ctx)
			if rerr := workflow.ExecuteActivity(quick(dctx), a.SetReady, SetReadyInput{Layer: layer, Ready: true}).Get(dctx, nil); rerr != nil {
				log.Error("open the layer to joins again after a failed rebuild", "layer", layer, "error", rerr)
			}
		}()
	}
	// 3.
	if err := workflow.ExecuteActivity(polling(ctx, time.Minute, imageWait), a.ResolveImages, in.Commit).Get(ctx, &out.Images); err != nil {
		return out, fmt.Errorf("find the fork's images for %s: %w", in.Commit, err)
	}
	// 4.
	var since time.Time
	for _, la := range LayerApps {
		d := fly.Deploy{App: AppName(layer, la.Suffix), Dir: la.Dir, Config: la.Config, Image: out.Images[la.Image]}
		var res DeployResult
		if err := workflow.ExecuteActivity(deploying(ctx), a.Deploy, DeployInput{Commit: in.Commit, Deploy: d}).Get(ctx, &res); err != nil {
			return out, fmt.Errorf("deploy %s: %w", d.App, err)
		}
		log.Info("deployed", "app", d.App, "unchanged", res.Unchanged, "not_started", res.NotStarted)
		if la.Suffix == Background {
			// Clocks of two clusters: allow for a little skew.
			since = res.StartedAt.Add(-time.Minute)
			if res.Unchanged || res.NotStarted {
				// The deploy left the Machine as it was, as when a build
				// runs again with the same image, or left it suspended, as
				// a rebuild of a layer with no previews does: nothing
				// booted, so start it for its setup to run and log again.
				since = workflow.Now(ctx).Add(-time.Minute)
				if err := workflow.ExecuteActivity(quick(ctx), a.RestartApp, d.App).Get(ctx, nil); err != nil {
					return out, fmt.Errorf("restart %s: %w", d.App, err)
				}
			}
		}
	}
	// 5.
	bg := AppName(layer, Background)
	for _, w := range []struct {
		prefix string
		within time.Duration
	}{
		{LineSetupDone, setupWait},
		{LineProviderSet, setupWait},
		{LineConnector, setupWait},
	} {
		var line string
		if err := workflow.ExecuteActivity(waitingLog(ctx, w.within), a.WaitLog, WaitLogInput{App: bg, Prefix: w.prefix, Since: since}).Get(ctx, &line); err != nil {
			return out, fmt.Errorf("wait for %s to log %q: %w", bg, w.prefix, err)
		}
		out.Lines = append(out.Lines, line)
	}
	line, err := waitIndexed(ctx, bg, since)
	if err != nil {
		return out, err
	}
	out.Lines = append(out.Lines, line)
	// 6.
	if err := workflow.ExecuteActivity(quick(ctx), a.SetReady, SetReadyInput{Layer: layer, Ready: true}).Get(ctx, nil); err != nil {
		return out, fmt.Errorf("mark the layer %s ready: %w", layer, err)
	}
	log.Info("layer ready", "layer", layer)
	// 7.
	if err := startWatch(ctx, layer); err != nil {
		return out, err
	}
	// 8.
	live, lerr := deployLive(ctx, layer, in.Commit)
	switch {
	case ctx.Err() != nil:
		// The build was cancelled during its live deploy, which the cancel
		// reached too: the build ends cancelled, as a person asked, not
		// with the cancel recorded as the live deploy's failure.
		return out, ctx.Err()
	case lerr != nil && temporal.IsCanceledError(lerr):
		return out, lerr
	case lerr != nil:
		log.Error("the live app was not deployed; the poll starts its deploy again after RetryLiveFailedAfter", "layer", layer, "error", lerr)
		out.LiveError = lerr.Error()
	case live != nil:
		out.Live = live.App
	default:
		log.Info("a live deploy of the layer is already running", "layer", layer)
	}
	return out, nil
}

// ensureServices finds or makes the layer's managed Postgres and Valkey
// add-on and waits for both to be ready, and returns the Postgres's id and
// the add-on's name.
func ensureServices(ctx workflow.Context, layer string) (pg, vk string, err error) {
	if err := workflow.ExecuteActivity(servicing(ctx), a.EnsurePostgres, layer).Get(ctx, &pg); err != nil {
		return "", "", fmt.Errorf("make the layer %s's managed Postgres: %w", layer, err)
	}
	if err := workflow.ExecuteActivity(servicing(ctx), a.EnsureValkey, layer).Get(ctx, &vk); err != nil {
		return "", "", fmt.Errorf("make the layer %s's Valkey: %w", layer, err)
	}
	if err := workflow.ExecuteActivity(polling(ctx, 10*time.Second, serviceWait), a.CheckPostgresReady, pg).Get(ctx, nil); err != nil {
		return "", "", fmt.Errorf("wait for the layer %s's managed Postgres %s: %w", layer, pg, err)
	}
	if err := workflow.ExecuteActivity(polling(ctx, 10*time.Second, serviceWait), a.CheckValkeyReady, vk).Get(ctx, nil); err != nil {
		return "", "", fmt.Errorf("wait for the layer %s's Valkey %s: %w", layer, vk, err)
	}
	return pg, vk, nil
}

// waitIndexed waits for the first index of the docs. The index watch in
// the background logs its line once a boot, or a line saying the index
// failed. On that failure, or if machines-api lost the line, as on a
// restart of machines-api, the background is restarted once, to index and
// log again; a second failure fails the build.
func waitIndexed(ctx workflow.Context, bg string, since time.Time) (string, error) {
	var line string
	in := WaitLogInput{App: bg, Prefix: LineIndexed, Fail: LineIndexFailed, Since: since}
	err := workflow.ExecuteActivity(waitingLog(ctx, indexWait), a.WaitLog, in).Get(ctx, &line)
	if err == nil {
		return line, nil
	}
	var te *temporal.TimeoutError
	var ae *temporal.ApplicationError
	if !errors.As(err, &te) && !(errors.As(err, &ae) && ae.Type() == ErrSetupFailed) {
		return "", fmt.Errorf("wait for %s's first index: %w", bg, err)
	}
	workflow.GetLogger(ctx).Warn("no index; restarting the background once", "app", bg, "error", err)
	in.Since = workflow.Now(ctx).Add(-time.Minute)
	if ae != nil && ae.HasDetails() {
		// Read on after the failure, which is newer than Since may be.
		_ = ae.Details(&in.After)
	}
	if err := workflow.ExecuteActivity(quick(ctx), a.RestartApp, bg).Get(ctx, nil); err != nil {
		return "", fmt.Errorf("restart %s: %w", bg, err)
	}
	if err := workflow.ExecuteActivity(waitingLog(ctx, indexWait), a.WaitLog, in).Get(ctx, &line); err != nil {
		return "", fmt.Errorf("wait for %s's first index: %w", bg, err)
	}
	return line, nil
}

// startWatch starts the layer's watch as a child the build leaves running.
// A watch already running for the layer, from an earlier build, is kept.
func startWatch(ctx workflow.Context, layer string) error {
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        WatchWorkflowID(layer),
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	f := workflow.ExecuteChildWorkflow(cctx, WatchLayer, WatchInput{Layer: layer})
	var started workflow.Execution
	err := f.GetChildWorkflowExecution().Get(ctx, &started)
	var already *temporal.ChildWorkflowExecutionAlreadyStartedError
	if errors.As(err, &already) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("start the watch of %s: %w", layer, err)
	}
	return nil
}

// RetireInput starts RetireLayer.
type RetireInput struct {
	Layer string `json:"layer"`
}

// RetireResult is what RetireLayer destroyed.
type RetireResult struct {
	Destroyed []string `json:"destroyed"`
}

// RetireLayer takes a layer down, started by hand or by the layer's watch.
// It refuses, with ErrHasMembers, a layer that previews still use, and
// destroys nothing then: machines-api would refuse the layer's own destroy
// too (sets-of-related-claims), but the layer's apps, which previews
// reach, would be gone. Otherwise it closes the layer to joins, looks
// again, cancels the layer's live deploy and waits for it to end, so that
// none makes the live app after the retire's read, destroys the layer's
// own apps, its live app first, reads the layer once more for an app made
// meanwhile, destroys the record, and last the layer's data services, its
// managed Postgres and Valkey. A layer that is gone already has its
// services destroyed too, so a retire run again after a failure leaves
// none.
func RetireLayer(ctx workflow.Context, in RetireInput) (RetireResult, error) {
	var out RetireResult
	layer := in.Layer
	var ls LayerSet
	destroyServices := func() error {
		var names []string
		if err := workflow.ExecuteActivity(quick(ctx), a.DestroyServices, layer).Get(ctx, &names); err != nil {
			return fmt.Errorf("destroy the data services of %s: %w", layer, err)
		}
		out.Destroyed = append(out.Destroyed, names...)
		return nil
	}
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, layer).Get(ctx, &ls); err != nil {
		return out, err
	}
	if !ls.Exists {
		return out, destroyServices()
	}
	if len(ls.Members) > 0 {
		return out, errHasMembers(layer, ls.Members)
	}
	wasReady := ls.Ready
	// Closed to joins, then read again: a preview created before the
	// close is a member now, and one after it is refused.
	if err := workflow.ExecuteActivity(quick(ctx), a.SetReady, SetReadyInput{Layer: layer, Ready: false}).Get(ctx, nil); err != nil {
		return out, fmt.Errorf("close %s to joins: %w", layer, err)
	}
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, layer).Get(ctx, &ls); err != nil {
		return out, err
	}
	if len(ls.Members) > 0 {
		if wasReady {
			// Open it again for its previews.
			_ = workflow.ExecuteActivity(quick(ctx), a.SetReady, SetReadyInput{Layer: layer, Ready: true}).Get(ctx, nil)
		}
		return out, errHasMembers(layer, ls.Members)
	}
	// A live deploy that passed its ready check before the close may still
	// create the live app: cancelled, waited for, and the layer read again.
	if err := stopLiveDeploy(ctx, layer); err != nil {
		return out, err
	}
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, layer).Get(ctx, &ls); err != nil {
		return out, err
	}
	destroy := func(app string, attempts int32) error {
		dctx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 2 * time.Minute,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval: 10 * time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute, MaximumAttempts: attempts,
			},
		})
		if err := workflow.ExecuteActivity(dctx, a.DestroyApp, app).Get(ctx, nil); err != nil {
			return fmt.Errorf("destroy %s: %w", app, err)
		}
		if err := workflow.ExecuteActivity(polling(ctx, 10*time.Second, 15*time.Minute), a.CheckGone, app).Get(ctx, nil); err != nil {
			return fmt.Errorf("wait for %s to go: %w", app, err)
		}
		out.Destroyed = append(out.Destroyed, app)
		return nil
	}
	for _, app := range liveFirst(layer, ls.LayerApps) {
		if err := destroy(app, 10); err != nil {
			return out, err
		}
	}
	// Read again just before the record: an app of the client's made
	// since the read above would have machines-api refuse the record's
	// destroy.
	if err := workflow.ExecuteActivity(quick(ctx), a.GetLayer, layer).Get(ctx, &ls); err != nil {
		return out, err
	}
	if !ls.Exists {
		return out, destroyServices()
	}
	for _, app := range liveFirst(layer, ls.LayerApps) {
		if err := destroy(app, 10); err != nil {
			return out, err
		}
	}
	if err := destroy(layer, 10); err != nil {
		return out, err
	}
	// The services last, once nothing reads them: the layer's graph reads
	// their Secrets while the layer exists.
	return out, destroyServices()
}

// liveFirst orders a layer's own apps with its live app first, the one
// app that serves people, then the apps that serve it.
func liveFirst(layer string, apps []string) []string {
	live := AppName(layer, Live)
	out := make([]string, 0, len(apps))
	for _, app := range apps {
		if app == live {
			out = append([]string{app}, out...)
		} else {
			out = append(out, app)
		}
	}
	return out
}

// stopLiveDeploy asks the layer's live deploy, if one runs, to cancel, and
// waits until no run of it is running. A deploy that is not found, or has
// closed, is not an error.
func stopLiveDeploy(ctx workflow.Context, layer string) error {
	id := DeployLiveWorkflowID(layer)
	err := workflow.RequestCancelExternalWorkflow(ctx, id, "").Get(ctx, nil)
	var unknown *temporal.UnknownExternalWorkflowExecutionError
	if err != nil && !errors.As(err, &unknown) {
		return fmt.Errorf("cancel the live deploy %s: %w", id, err)
	}
	if err := workflow.ExecuteActivity(polling(ctx, 10*time.Second, 30*time.Minute), a.CheckWorkflowDone, id).Get(ctx, nil); err != nil {
		return fmt.Errorf("wait for the live deploy %s to end: %w", id, err)
	}
	return nil
}

// WatchInput starts or continues WatchLayer.
type WatchInput struct {
	Layer string `json:"layer"`
	// Poll is how often the watch reads the layer, 2 minutes by default.
	Poll time.Duration `json:"poll,omitempty"`
	// Grace is how long the layer must be unused, and not the newest,
	// before it is retired: 10 minutes by default, so a developer who
	// destroys a preview to make it again does not lose the layer.
	Grace time.Duration `json:"grace,omitempty"`
	// EmptySince and RetirePending carry the watch's state across
	// continue-as-new.
	EmptySince *time.Time `json:"empty_since,omitempty"`
	// RetirePending is a retire of the watch's that failed after it may
	// have closed the layer to joins: the layer is no longer marked ready,
	// and is partly taken down, so the watch retries it each round rather
	// than wait for a ready, unused layer again.
	RetirePending bool `json:"retire_pending,omitempty"`
}

// watchRounds is how many reads a run of the watch makes before it
// continues as new, which keeps its history short.
const watchRounds = 500

// WatchLayer retires the layer once it is not the newest ready layer and
// its last preview has been gone for Grace (the Plan's trigger, "when the
// last member of a layer that is not the newest is destroyed"). It polls
// machines-api's set of the layer rather than having machines-api call it,
// so neither knows the other's address. It ends when the layer is gone,
// retired by it or by hand. A retire of its own that fails is tried again
// every round until it succeeds; if a preview is found on the layer then,
// the layer is marked ready again for it.
func WatchLayer(ctx workflow.Context, in WatchInput) error {
	poll, grace := in.Poll, in.Grace
	if poll <= 0 {
		poll = 2 * time.Minute
	}
	if grace <= 0 {
		grace = 10 * time.Minute
	}
	emptySince, pending := in.EmptySince, in.RetirePending
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: 10 * time.Second, BackoffCoefficient: 2, MaximumInterval: 5 * time.Minute,
			NonRetryableErrorTypes: []string{ErrNotALayer},
		},
	})
	for round := 0; round < watchRounds; round++ {
		if err := workflow.Sleep(ctx, poll); err != nil {
			return err
		}
		var st LayerStatus
		if err := workflow.ExecuteActivity(actx, a.GetLayerStatus, in.Layer).Get(ctx, &st); err != nil {
			return err
		}
		if !st.Exists {
			return nil
		}
		if pending {
			if len(st.Members) > 0 {
				// A preview joined before the failed retire closed the
				// layer: open it again for its previews.
				if err := workflow.ExecuteActivity(actx, a.SetReady, SetReadyInput{Layer: in.Layer, Ready: true}).Get(ctx, nil); err != nil {
					return err
				}
				pending, emptySince = false, nil
				continue
			}
		} else {
			if !st.Ready || st.Newest || len(st.Members) > 0 {
				emptySince = nil
				continue
			}
			now := workflow.Now(ctx)
			if emptySince == nil {
				emptySince = &now
				continue
			}
			if now.Sub(*emptySince) < grace {
				continue
			}
		}
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: RetireWorkflowID(in.Layer)})
		err := workflow.ExecuteChildWorkflow(cctx, RetireLayer, RetireInput{Layer: in.Layer}).Get(ctx, nil)
		var already *temporal.ChildWorkflowExecutionAlreadyStartedError
		switch {
		case err == nil:
			return nil
		case errors.As(err, &already):
			// A retire by hand is running; read again next round.
		case IsHasMembers(err):
			// A preview joined between the reads; the retire opened the
			// layer again for it if it had closed it.
			pending = false
		default:
			workflow.GetLogger(ctx).Error("retire failed; the watch tries it again next round", "layer", in.Layer, "error", err)
			pending = true
		}
		emptySince = nil
	}
	return workflow.NewContinueAsNewError(ctx, WatchLayer, WatchInput{
		Layer: in.Layer, Poll: in.Poll, Grace: in.Grace, EmptySince: emptySince, RetirePending: pending,
	})
}
