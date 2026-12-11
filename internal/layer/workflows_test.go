package layer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

const (
	schema = "6fb778103ec0"
	commit = "072354250d4e3f0a1b2c3d4e5f60718293a4b5c6"
)

type layerSuite struct {
	suite.Suite
	testsuite.WorkflowTestSuite
	env  *testsuite.TestWorkflowEnvironment
	m    *fakeMachines
	img  *fakeImages
	fly  *fakeFly
	tmp  *fakeTemporal
	acts *Activities
	// onCancelLive runs when a retire cancels a running live deploy, as
	// that deploy would act before it ends.
	onCancelLive func()
	cancels      []string
}

func TestLayerWorkflows(t *testing.T) { suite.Run(t, new(layerSuite)) }

func (s *layerSuite) SetupTest() {
	s.env = s.NewTestWorkflowEnvironment()
	s.m = newFakeMachines()
	s.img = &fakeImages{}
	s.fly = &fakeFly{m: s.m, failures: map[string]int{}}
	s.tmp = &fakeTemporal{}
	s.cancels, s.onCancelLive = nil, nil
	s.acts = &Activities{Machines: s.m, Images: s.img, Source: fakeSource{}, Fly: s.fly, Tokens: fakeTokens{}, Mirror: &fakeMirror{}, Temporal: s.tmp, Beat: time.Millisecond}
	Register(s.env, s.acts)
	// A retire cancels the layer's live deploy: Temporal answers that it
	// does not know one that is not running.
	s.env.OnRequestCancelExternalWorkflow(mock.Anything, mock.Anything, mock.Anything).Return(func(_, id, _ string) error {
		s.m.mu.Lock()
		s.cancels = append(s.cancels, id)
		s.m.mu.Unlock()
		if !s.tmp.cancel(id) {
			return &temporal.UnknownExternalWorkflowExecutionError{}
		}
		if s.onCancelLive != nil {
			s.onCancelLive()
		}
		return nil
	}).Maybe()
}

func (s *layerSuite) TearDownTest() { s.env.AssertExpectations(s.T()) }

// expectWatch stands in for the watch the build starts, which would
// otherwise poll forever in the test's clock.
func (s *layerSuite) expectWatch(layer string) {
	s.env.OnWorkflow(WatchLayerName, mock.Anything, WatchInput{Layer: layer}).Return(nil).Once()
}

func (s *layerSuite) TestBuildHappyPath() {
	s.expectWatch("onyx-6fb7")
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())
	var res BuildResult
	s.NoError(s.env.GetWorkflowResult(&res))
	s.Equal("onyx-6fb7", res.Layer)
	s.Len(res.Images, 3)
	s.Equal([]string{
		LineSetupDone,
		LineProviderSet + " anthropic claude-haiku-5-5.",
		LineConnector + " https://holos.run/docs/.",
		LineIndexed + " 42 documents.",
	}, res.Lines)

	// The layer, its three apps in order, then the deploys in order, and
	// the live app last, once the layer is ready.
	s.Equal([]string{"create onyx-6fb7", "create onyx-6fb7-rustfs", "create onyx-6fb7-opensearch", "create onyx-6fb7-background", "create onyx-6fb7-live"}, s.m.callsLike("create "))
	s.Equal([]string{"onyx-6fb7-rustfs", "onyx-6fb7-opensearch", "onyx-6fb7-background", "onyx-6fb7-live"}, s.fly.deploys)
	s.Equal("onyx-6fb7-live", res.Live)
	s.Empty(res.LiveError)
	live := s.m.apps["onyx-6fb7-live"]
	s.Equal(KindLive, live.kind)
	s.Equal("onyx-6fb7", live.root)
	s.True(live.client)
	s.Equal("machines-api.test/onyx-6fb7-live:sha-"+commit, s.fly.images["onyx-6fb7-live"])
	// The layer names its services, made first, with the members' user.
	s.Equal(map[string]string{"schema": schema, "postgres": "pg0001", "valkey": "onyx-6fb7-valkey"}, s.m.apps["onyx-6fb7"].params)
	s.Equal(KindLayer, s.m.apps["onyx-6fb7"].kind)
	s.Equal([]string{"postgres create onyx-6fb7-postgres"}, s.m.callsLike("postgres create "))
	s.Equal([]string{"postgres user pg0001 member writer"}, s.m.callsLike("postgres user "))
	s.Equal([]string{"valkey create onyx-6fb7-valkey"}, s.m.callsLike("valkey create "))
	for _, la := range LayerApps {
		a := s.m.apps["onyx-6fb7-"+la.Suffix]
		s.Equal(KindLayerApp, a.kind)
		s.Equal("onyx-6fb7", a.root)
	}
	// Marked ready last, once.
	s.Equal([]string{"ready onyx-6fb7 true"}, s.m.callsLike("ready "))
	s.NotNil(s.m.apps["onyx-6fb7"].readyAt)
}

func (s *layerSuite) TestBuildRetriesWhereItFailed() {
	s.expectWatch("onyx-6fb7")
	s.m.recordDelay = 3                        // each record answers not ready three times
	s.img.notBuilt = 2                         // the fork's workflow is still building
	s.fly.failures["onyx-6fb7-opensearch"] = 2 // refused twice while its image copies
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())
	// Only the step that failed ran again.
	s.Equal(1, s.fly.count("onyx-6fb7-rustfs"))
	s.Equal(3, s.fly.count("onyx-6fb7-opensearch"))
	s.Equal(1, s.fly.count("onyx-6fb7-background"))
	s.Len(s.m.callsLike("create onyx-6fb7-rustfs"), 1)
	s.GreaterOrEqual(s.img.resolves, 5)
}

func (s *layerSuite) TestBuildAgainIsIdempotent() {
	s.expectWatch("onyx-6fb7")
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())

	// A second build of the same layer, as after a failure, against the
	// same machines-api.
	env := s.NewTestWorkflowEnvironment()
	Register(env, s.acts)
	env.OnWorkflow(WatchLayerName, mock.Anything, WatchInput{Layer: "onyx-6fb7"}).Return(nil)
	env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(env.GetWorkflowError())
	s.Len(s.m.apps, 5)
	s.Equal(2, s.fly.count("onyx-6fb7-background"))
	s.Len(s.m.callsLike("create onyx-6fb7-live"), 2)
	// The second deploy of the same image left the Machine as it was, so
	// the build restarted it to read its lines from a new boot.
	s.Equal([]string{"start onyx-6fb7-background"}, s.m.callsLike("start "))
}

func (s *layerSuite) TestBuildRefusesACommitOffTheBranches() {
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: offBranch})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "not on a protected branch")
	s.Empty(s.m.calls)
}

func (s *layerSuite) TestBuildRestartsOnceWhenTheIndexFails() {
	s.expectWatch("onyx-6fb7")
	s.m.indexFails = 1
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	s.Equal([]string{"stop onyx-6fb7-background"}, s.m.callsLike("stop "))
	s.Equal([]string{"ready onyx-6fb7 true"}, s.m.callsLike("ready "))
}

func (s *layerSuite) TestBuildFailsWhenTheIndexFailsTwice() {
	s.m.indexFails = 2
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), LineIndexFailed)
	s.Empty(s.m.callsLike("ready "))
}

func (s *layerSuite) TestBuildRestartsTheBackgroundForALostIndexLine() {
	s.expectWatch("onyx-6fb7")
	s.m.quiet = true
	isIndex := func(in WaitLogInput) bool { return in.Prefix == LineIndexed }
	// The first wait for the index line times out, as when machines-api
	// lost the line; the rest are the real activity.
	s.env.OnActivity(s.acts.WaitLog, mock.Anything, mock.MatchedBy(isIndex)).
		Return("", temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, nil)).Once()
	s.env.OnActivity(s.acts.WaitLog, mock.Anything, mock.Anything).Return(s.acts.WaitLog)
	// Restarted, the background's watch logs the line again.
	s.env.OnActivity(s.acts.RestartApp, mock.Anything, "onyx-6fb7-background").Return(func(_ context.Context, app string) error {
		s.m.appendLog(app, time.Now(), LineIndexed+" 42 documents.")
		return nil
	}).Once()
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	var res BuildResult
	s.NoError(s.env.GetWorkflowResult(&res))
	s.Equal(LineIndexed+" 42 documents.", res.Lines[3])
	s.Equal([]string{"ready onyx-6fb7 true"}, s.m.callsLike("ready "))
}

func (s *layerSuite) TestBuildStartsASuspendedBackground() {
	s.expectWatch("onyx-6fb7")
	// A rebuild of a ready layer with no previews: machines-api has
	// suspended its background, and the deploy of a new image leaves it so.
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	bg := AppName("onyx-6fb7", Background)
	s.m.instance[bg] = 1
	s.m.suspended[bg] = true
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	// The suspended Machine is started, not stopped first, and boots.
	s.Equal([]string{"start " + bg}, s.m.callsLike("start "))
	s.Empty(s.m.callsLike("stop "))
	s.False(s.m.suspended[bg])
	// Closed to joins while it rebuilt, so machines-api kept the
	// background running, then opened again.
	s.Equal([]string{"ready onyx-6fb7 false", "ready onyx-6fb7 true"}, s.m.callsLike("ready "))
}

func (s *layerSuite) TestFailedRebuildOpensTheLayerAgain() {
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	s.m.indexFails = 2
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.Error(s.env.GetWorkflowError())
	s.Equal([]string{"ready onyx-6fb7 false", "ready onyx-6fb7 true"}, s.m.callsLike("ready "))
	s.NotNil(s.m.apps["onyx-6fb7"].readyAt)
}

func (s *layerSuite) TestRebuildWithPreviewsLeavesTheLayerOpen() {
	s.expectWatch("onyx-6fb7")
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	s.m.addPerson("pe-one", "onyx-6fb7")
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	// Its previews keep the background running: the layer stays open.
	s.Equal([]string{"ready onyx-6fb7 true"}, s.m.callsLike("ready "))
}

func (s *layerSuite) TestBuildRefusesBadInput() {
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: "head", Commit: commit})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "alembic revision")
	s.Empty(s.m.calls)
}

func (s *layerSuite) TestBuildStopsOnARefusal() {
	s.m.refuseCreate = "Kind onyx-root is not created by the client previews-worker."
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "not created by the client")
	// A refusal is not retried.
	s.Len(s.m.callsLike("create "), 1)
}

// builtLayer is a ready layer with its services and three apps, as a
// build leaves it.
func (s *layerSuite) builtLayer(name string, created time.Time) {
	s.m.apps[name] = &fakeApp{kind: KindLayer, client: true, created: created, params: s.m.addLayerServices(name)}
	t := created.Add(10 * time.Minute)
	s.m.apps[name].readyAt = &t
	for _, la := range LayerApps {
		s.m.apps[AppName(name, la.Suffix)] = &fakeApp{kind: KindLayerApp, root: name, client: true, created: created}
	}
}

func (s *layerSuite) TestRetireRefusedWhileMembersExist() {
	s.builtLayer("onyx-6fb7", time.Now())
	s.m.addPerson("pe-one", "onyx-6fb7")
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.True(IsHasMembers(err), "%v", err)
	s.Contains(err.Error(), "pe-one")
	// Nothing destroyed, and the layer stays open to its previews.
	s.Empty(s.m.callsLike("destroy "))
	s.Empty(s.m.callsLike("ready "))
	s.Len(s.m.apps, 5)
}

func (s *layerSuite) TestRetireDestroysAppsThenTheLayer() {
	s.builtLayer("onyx-6fb7", time.Now())
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(s.env.GetWorkflowError())
	var res RetireResult
	s.NoError(s.env.GetWorkflowResult(&res))
	// The apps, the layer, then its services.
	s.Equal([]string{"onyx-6fb7", "pg0001", "onyx-6fb7-valkey"}, res.Destroyed[3:])
	s.Len(res.Destroyed, 6)
	s.Equal([]string{"ready onyx-6fb7 false"}, s.m.callsLike("ready "))
	s.Empty(s.m.apps)
	s.Empty(s.m.postgres)
	s.Empty(s.m.valkey)
	destroys := s.m.callsLike("destroy ")
	s.Equal("destroy onyx-6fb7", destroys[len(destroys)-1])
	s.Equal([]string{"postgres destroy pg0001"}, s.m.callsLike("postgres destroy "))
	s.Equal([]string{"valkey destroy onyx-6fb7-valkey"}, s.m.callsLike("valkey destroy "))
}

func (s *layerSuite) TestRetireBacksOffWhenAPreviewJoinsBeforeTheClose() {
	s.builtLayer("onyx-6fb7", time.Now())
	s.m.onSetReady = func(name string, ready bool) {
		if !ready {
			s.m.addPerson("pe-late", name)
		}
	}
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	err := s.env.GetWorkflowError()
	s.True(IsHasMembers(err), "%v", err)
	s.Contains(err.Error(), "pe-late")
	s.Equal([]string{"ready onyx-6fb7 false", "ready onyx-6fb7 true"}, s.m.callsLike("ready "))
	s.Empty(s.m.callsLike("destroy "))
}

func (s *layerSuite) TestRetireOfAGoneLayerIsDone() {
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-0000"})
	s.NoError(s.env.GetWorkflowError())
	s.Empty(s.m.callsLike("destroy "))
}

func (s *layerSuite) TestRetireRefusesAnAppThatIsNoLayer() {
	s.m.apps["hello"] = &fakeApp{kind: "app", client: true, created: time.Now()}
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "hello"})
	err := s.env.GetWorkflowError()
	var ae *temporal.ApplicationError
	s.True(errors.As(err, &ae) && ae.Type() == ErrNotALayer, "%v", err)
	s.True(s.m.exists("hello"))
}

func (s *layerSuite) TestWatchRetiresAnOldLayerOnceItsLastPreviewIsGone() {
	old := time.Now().Add(-48 * time.Hour)
	s.builtLayer("onyx-1111", old)
	s.builtLayer("onyx-2222", old.Add(24*time.Hour))
	s.m.addPerson("pe-old", "onyx-1111")
	start := s.env.Now()
	s.m.now = s.env.Now
	// The preview is destroyed 30 minutes in.
	s.env.RegisterDelayedCallback(func() { s.m.remove("pe-old") }, 30*time.Minute)
	s.env.ExecuteWorkflow(WatchLayerName, WatchInput{Layer: "onyx-1111", Poll: time.Minute, Grace: 5 * time.Minute})
	s.NoError(s.env.GetWorkflowError())
	s.False(s.m.exists("onyx-1111"))
	s.False(s.m.exists("onyx-1111-background"))
	s.True(s.m.exists("onyx-2222"))
	// Not before the preview was gone and the grace had passed.
	s.GreaterOrEqual(s.m.destroyedAt.Sub(start), 35*time.Minute)
	s.Less(s.m.destroyedAt.Sub(start), 40*time.Minute)
}

// TestWatchSurvivesARefusalForAMoment: machines-api answers the watch's
// reads for a while with its refusal for a moment, a 403 with Retry-After,
// as on 2026-12-07 when it could not read its app records; the watch
// retries them and goes on to retire the layer, rather than end. The first
// refused read is the status read's second read of the layer's own set,
// which a lasting refusal answers for a layer that is gone.
func (s *layerSuite) TestWatchSurvivesARefusalForAMoment() {
	old := time.Now().Add(-48 * time.Hour)
	s.builtLayer("onyx-1111", old)
	s.builtLayer("onyx-2222", old.Add(24*time.Hour))
	s.env.RegisterDelayedCallback(func() {
		s.m.mu.Lock()
		defer s.m.mu.Unlock()
		s.m.later, s.m.laterAfter = 6, 1
	}, 90*time.Second)
	s.env.ExecuteWorkflow(WatchLayerName, WatchInput{Layer: "onyx-1111", Poll: time.Minute, Grace: 5 * time.Minute})
	s.NoError(s.env.GetWorkflowError())
	later := s.m.callsLike("later ")
	s.Len(later, 6)
	s.Equal("later set onyx-1111", later[0])
	s.False(s.m.exists("onyx-1111"))
	s.True(s.m.exists("onyx-2222"))
}

// TestBuildSurvivesARefusalForAMoment: the build's create of the layer,
// refused for a moment, is retried rather than end the build.
func (s *layerSuite) TestBuildSurvivesARefusalForAMoment() {
	s.expectWatch(BuildInput{Schema: schema}.Layer())
	s.m.later, s.m.laterOnly = 3, "create "
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	s.Len(s.m.callsLike("later create "), 3)
}

// TestBuildGivesUpOnALongRefusalForAMoment: the retries of a refusal for a
// moment stay within the activity's attempts.
func (s *layerSuite) TestBuildGivesUpOnALongRefusalForAMoment() {
	s.m.later, s.m.laterOnly = 1000, "create "
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.Error(s.env.GetWorkflowError())
	s.Len(s.m.callsLike("later create "), 20)
}

func (s *layerSuite) TestWatchRetriesARetireThatFailedPartWay() {
	old := time.Now().Add(-48 * time.Hour)
	s.builtLayer("onyx-1111", old)
	s.builtLayer("onyx-2222", old.Add(24*time.Hour))
	// The OpenSearch app's destroy fails past the retire's attempts, after
	// the retire closed the layer and destroyed RustFS... in name order:
	// background first, then opensearch.
	s.m.failDelete["onyx-1111-opensearch"] = 11
	s.env.ExecuteWorkflow(WatchLayerName, WatchInput{Layer: "onyx-1111", Poll: time.Minute, Grace: 2 * time.Minute})
	s.NoError(s.env.GetWorkflowError())
	s.False(s.m.exists("onyx-1111"))
	s.False(s.m.exists("onyx-1111-opensearch"))
	s.True(s.m.exists("onyx-2222"))
	s.GreaterOrEqual(len(s.m.callsLike("destroy onyx-1111-opensearch")), 12)
}

func (s *layerSuite) TestWatchReopensAPartlyRetiredLayerAPreviewJoined() {
	old := time.Now().Add(-48 * time.Hour)
	s.builtLayer("onyx-1111", old)
	s.builtLayer("onyx-2222", old.Add(24*time.Hour))
	s.m.failDelete["onyx-1111-background"] = 10
	// After the failed retire closed the layer, a preview turns out to be
	// on it (it joined before the close).
	s.m.onSetReady = func(name string, ready bool) {
		if !ready && name == "onyx-1111" {
			s.env.RegisterDelayedCallback(func() { s.m.addPerson("pe-early", name) }, 30*time.Second)
		}
	}
	s.env.RegisterDelayedCallback(func() { s.env.CancelWorkflow() }, 3*time.Hour)
	s.env.ExecuteWorkflow(WatchLayerName, WatchInput{Layer: "onyx-1111", Poll: time.Minute, Grace: 2 * time.Minute})
	s.True(s.m.exists("onyx-1111"))
	s.NotNil(s.m.apps["onyx-1111"].readyAt, "the layer is open to its preview again")
	s.Contains(s.m.callsLike("ready onyx-1111"), "ready onyx-1111 true")
}

func (s *layerSuite) TestWatchKeepsTheNewestLayer() {
	s.builtLayer("onyx-2222", time.Now())
	s.env.ExecuteWorkflow(WatchLayerName, WatchInput{Layer: "onyx-2222", Poll: time.Minute, Grace: time.Minute})
	err := s.env.GetWorkflowError()
	// It reads watchRounds times and continues as new, the layer kept.
	var can *workflow.ContinueAsNewError
	s.True(errors.As(err, &can), "%v", err)
	s.True(s.m.exists("onyx-2222"))
	s.Empty(s.m.callsLike("destroy "))
}

func (s *layerSuite) TestWatchEndsWhenTheLayerIsRetiredByHand() {
	s.builtLayer("onyx-1111", time.Now())
	s.env.RegisterDelayedCallback(func() {
		for n := range s.m.apps {
			delete(s.m.apps, n)
		}
	}, 5*time.Minute)
	s.env.ExecuteWorkflow(WatchLayerName, WatchInput{Layer: "onyx-1111", Poll: time.Minute})
	s.NoError(s.env.GetWorkflowError())
	s.Empty(s.m.callsLike("destroy "))
}

func (s *layerSuite) TestALiveDeployThatFailsFailsNoBuild() {
	s.expectWatch("onyx-6fb7")
	s.fly.failures["onyx-6fb7-live"] = 1000
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	var res BuildResult
	s.NoError(s.env.GetWorkflowResult(&res))
	s.Empty(res.Live)
	s.Contains(res.LiveError, "deploy onyx-6fb7-live")
	// The layer is ready all the same, for the poll to deploy it again.
	s.Equal([]string{"ready onyx-6fb7 true"}, s.m.callsLike("ready "))
}

func (s *layerSuite) TestDeployLiveMovesTheLiveAppToANewCommit() {
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	s.env.ExecuteWorkflow(DeployLiveName, DeployLiveInput{Layer: "onyx-6fb7", Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	var res DeployLiveResult
	s.NoError(s.env.GetWorkflowResult(&res))
	s.Equal(DeployLiveResult{App: "onyx-6fb7-live", Commit: commit, Branch: "holos-2026-12-04",
		Image: res.Image}, res)
	s.Contains(res.Image, "ghcr.io/holos-run/onyx-backend:sha-"+commit+"@sha256:")
	// Only the backend image, not the layer's.
	s.Equal(1, s.img.resolves)

	next := "1111111111111111111111111111111111111111"
	env := s.NewTestWorkflowEnvironment()
	Register(env, s.acts)
	env.ExecuteWorkflow(DeployLiveName, DeployLiveInput{Layer: "onyx-6fb7", Commit: next})
	s.NoError(env.GetWorkflowError())
	// The same app, made once and deployed twice, now at the new commit.
	s.Len(s.m.callsLike("create onyx-6fb7-live"), 2)
	s.Equal(2, s.fly.count("onyx-6fb7-live"))
	s.Equal("machines-api.test/onyx-6fb7-live:sha-"+next, s.fly.images["onyx-6fb7-live"])
	// Nothing of the layer's own was deployed.
	s.Equal(0, s.fly.count("onyx-6fb7-background"))
}

func (s *layerSuite) TestDeployLiveRefusesALayerThatIsNotReady() {
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	s.m.apps["onyx-6fb7"].readyAt = nil
	s.env.ExecuteWorkflow(DeployLiveName, DeployLiveInput{Layer: "onyx-6fb7", Commit: commit})
	err := s.env.GetWorkflowError()
	var ae *temporal.ApplicationError
	s.True(errors.As(err, &ae) && ae.Type() == ErrNotReady, "%v", err)
	s.Empty(s.m.callsLike("create "))
	s.Empty(s.fly.deploys)
}

func (s *layerSuite) TestDeployLiveRefusesAnOffBranchCommit() {
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	s.env.ExecuteWorkflow(DeployLiveName, DeployLiveInput{Layer: "onyx-6fb7", Commit: offBranch})
	s.Error(s.env.GetWorkflowError())
	s.Empty(s.m.callsLike("create "))
}

func (s *layerSuite) TestRetireDestroysTheLiveAppFirst() {
	s.builtLayer("onyx-6fb7", time.Now())
	s.m.apps["onyx-6fb7-live"] = &fakeApp{kind: KindLive, root: "onyx-6fb7", client: true, created: time.Now()}
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(s.env.GetWorkflowError())
	destroys := s.m.callsLike("destroy ")
	s.Equal("destroy onyx-6fb7-live", destroys[0])
	s.Equal("destroy onyx-6fb7", destroys[len(destroys)-1])
	s.Empty(s.m.apps)
}

func (s *layerSuite) TestWatchRetiresAnOldLayerWithItsLiveApp() {
	old := time.Now().Add(-48 * time.Hour)
	s.builtLayer("onyx-1111", old)
	s.builtLayer("onyx-2222", old.Add(24*time.Hour))
	// The live apps are the client's: they keep no layer in use.
	s.m.apps["onyx-1111-live"] = &fakeApp{kind: KindLive, root: "onyx-1111", client: true, created: old}
	s.m.apps["onyx-2222-live"] = &fakeApp{kind: KindLive, root: "onyx-2222", client: true, created: old}
	s.env.ExecuteWorkflow(WatchLayerName, WatchInput{Layer: "onyx-1111", Poll: time.Minute, Grace: 2 * time.Minute})
	s.NoError(s.env.GetWorkflowError())
	s.False(s.m.exists("onyx-1111"))
	s.False(s.m.exists("onyx-1111-live"))
	s.True(s.m.exists("onyx-2222-live"))
}

func (s *layerSuite) TestBuildCancelledDuringItsLiveDeployIsCancelled() {
	s.expectWatch("onyx-6fb7")
	// The live deploy runs long, and the build is cancelled meanwhile.
	s.env.OnWorkflow(DeployLiveName, mock.Anything, DeployLiveInput{Layer: "onyx-6fb7", Commit: commit}).Return(
		func(ctx workflow.Context, _ DeployLiveInput) (DeployLiveResult, error) {
			err := workflow.Sleep(ctx, 2*time.Hour)
			return DeployLiveResult{}, err
		}).Once()
	s.env.RegisterDelayedCallback(func() { s.env.CancelWorkflow() }, time.Hour)
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.True(s.env.IsWorkflowCompleted())
	err := s.env.GetWorkflowError()
	s.True(temporal.IsCanceledError(err), "%v", err)
}

func (s *layerSuite) TestRetireCancelsARunningLiveDeploy() {
	s.builtLayer("onyx-6fb7", time.Now())
	s.tmp.put(DeployLiveWorkflowID("onyx-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, time.Time{}, commit)
	// The deploy, past its ready check, made the live app before it
	// ended, after the retire's first reads.
	s.onCancelLive = func() {
		s.m.mu.Lock()
		defer s.m.mu.Unlock()
		s.m.apps["onyx-6fb7-live"] = &fakeApp{kind: KindLive, root: "onyx-6fb7", client: true, created: time.Now()}
	}
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(s.env.GetWorkflowError())
	s.Equal([]string{DeployLiveWorkflowID("onyx-6fb7")}, s.cancels)
	destroys := s.m.callsLike("destroy ")
	s.Equal("destroy onyx-6fb7-live", destroys[0])
	s.Equal("destroy onyx-6fb7", destroys[len(destroys)-1])
	s.Empty(s.m.apps)
}

func (s *layerSuite) TestRetireDestroysAnAppMadeWhileItDestroys() {
	s.builtLayer("onyx-6fb7", time.Now())
	// The live app appears while the retire destroys the layer's apps, as
	// by a deploy the cancel did not reach in time.
	s.m.onDestroy = func(name string) {
		if name == "onyx-6fb7-background" {
			s.m.apps["onyx-6fb7-live"] = &fakeApp{kind: KindLive, root: "onyx-6fb7", client: true, created: time.Now()}
		}
	}
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(s.env.GetWorkflowError())
	destroys := s.m.callsLike("destroy ")
	s.Equal([]string{"destroy onyx-6fb7-live", "destroy onyx-6fb7"}, destroys[len(destroys)-2:])
	s.Empty(s.m.apps)
	// No live deploy ran, so none was cancelled; the request was answered
	// with Temporal's not-found.
	s.Equal([]string{DeployLiveWorkflowID("onyx-6fb7")}, s.cancels)
}
