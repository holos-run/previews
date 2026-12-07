package layer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/holos-run/previews/internal/fly"
)

// fakeFork is the fork on GitHub: its default branch's head commit and the
// alembic files at each commit.
type fakeFork struct {
	mu      sync.Mutex
	branch  string
	commit  string
	files   map[string]map[string]string
	limited bool
	tips    int
	fetches int
}

func (f *fakeFork) Tip(context.Context) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tips++
	if f.limited {
		return "", "", fmt.Errorf("GET /repos/holos-run/onyx-foss: %w", fly.ErrRateLimited)
	}
	return f.branch, f.commit, nil
}

func (f *fakeFork) AlembicVersions(_ context.Context, commit string) (map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetches++
	files, ok := f.files[commit]
	if !ok {
		return nil, fmt.Errorf("fetching %s: GitHub answered 404", commit)
	}
	return files, nil
}

func migration(rev, down string) string {
	return "revision = \"" + rev + "\"\ndown_revision = " + down + "\n"
}

// versions are the fork's migrations with schema at the head.
var versions = map[string]string{
	"__init__.py":            "",
	"aaaaaaaaaaaa_first.py":  migration("aaaaaaaaaaaa", "None"),
	"bbbbbbbbbbbb_one.py":    migration("bbbbbbbbbbbb", `"aaaaaaaaaaaa"`),
	"cccccccccccc_two.py":    migration("cccccccccccc", `"aaaaaaaaaaaa"`),
	"6fb778103ec0_merge.py":  migration(schema, `("bbbbbbbbbbbb", "cccccccccccc")`),
	"9drpiiw74ljy_odd_id.py": migration("9drpiiw74ljy", `"aaaaaaaaaaaa"`),
	"dddddddddddd_join.py":   migration("dddddddddddd", `"9drpiiw74ljy"`),
}

func init() {
	// The odd branch joins the head through a merge of its own.
	versions["6fb778103ec0_merge.py"] = migration(schema, `(
    "bbbbbbbbbbbb",
    "cccccccccccc",
    "dddddddddddd",
)`)
}

// fakeTemporal is the latest run of each workflow ID.
type fakeTemporal struct {
	mu   sync.Mutex
	runs map[string]*workflowservice.DescribeWorkflowExecutionResponse
}

func (f *fakeTemporal) DescribeWorkflowExecution(_ context.Context, id, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[id]
	if !ok {
		return nil, serviceerror.NewNotFound("workflow not found for ID: " + id)
	}
	return r, nil
}

// put records a run of id, closed at closed unless it runs, started by
// the poll for commit when commit is set.
func (f *fakeTemporal) put(id string, status enumspb.WorkflowExecutionStatus, closed time.Time, commit string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info := &workflowpb.WorkflowExecutionInfo{Status: status}
	if status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		info.CloseTime = timestamppb.New(closed)
	}
	if commit != "" {
		p, _ := converter.GetDefaultDataConverter().ToPayload(commit)
		info.Memo = &commonpb.Memo{Fields: map[string]*commonpb.Payload{MemoCommit: p}}
	}
	if f.runs == nil {
		f.runs = map[string]*workflowservice.DescribeWorkflowExecutionResponse{}
	}
	f.runs[id] = &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: info}
}

type pollSuite struct {
	suite.Suite
	testsuite.WorkflowTestSuite
	env  *testsuite.TestWorkflowEnvironment
	m    *fakeMachines
	fork *fakeFork
	tmp  *fakeTemporal
	acts *Activities
	now  time.Time
}

func TestPollSchema(t *testing.T) { suite.Run(t, new(pollSuite)) }

func (s *pollSuite) SetupTest() {
	s.env = s.NewTestWorkflowEnvironment()
	s.now = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	s.env.SetStartTime(s.now)
	s.m = newFakeMachines()
	s.fork = &fakeFork{branch: "holos-2026-12-04", commit: commit, files: map[string]map[string]string{commit: versions}}
	s.tmp = &fakeTemporal{}
	s.acts = &Activities{Machines: s.m, Fork: s.fork, Temporal: s.tmp, Heads: &HeadCache{}}
	Register(s.env, s.acts)
}

func (s *pollSuite) TearDownTest() { s.env.AssertExpectations(s.T()) }

// expectBuild expects the poll to start the head's build.
func (s *pollSuite) expectBuild() {
	s.env.OnWorkflow(BuildLayerName, mock.Anything, BuildInput{Schema: schema, Commit: commit}).Return(BuildResult{}, nil).Once()
}

func (s *pollSuite) poll() PollResult {
	s.env.ExecuteWorkflow(PollSchemaName, PollInput{})
	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())
	var res PollResult
	s.NoError(s.env.GetWorkflowResult(&res))
	return res
}

// readyLayer is a layer a build left ready.
func (s *pollSuite) readyLayer(name string) {
	t := s.now.Add(-time.Hour)
	s.m.apps[name] = &fakeApp{kind: KindLayer, client: true, created: t, readyAt: &t, params: map[string]string{"schema": schema}}
}

func (s *pollSuite) TestNewHeadWithNoLayerStartsABuild() {
	s.expectBuild()
	res := s.poll()
	s.True(res.Started)
	s.Equal("onyx-layer-6fb7", res.Layer)
	s.Equal(Head{Branch: "holos-2026-12-04", Commit: commit, Schema: schema}, res.Head)
	s.Equal("it has no layer", res.Reason)
}

func (s *pollSuite) TestReadyLayerNeedsNothing() {
	s.readyLayer("onyx-layer-6fb7")
	// No watch runs for it in the test's Temporal, so the poll starts one.
	s.env.OnWorkflow(WatchLayerName, mock.Anything, WatchInput{Layer: "onyx-layer-6fb7"}).Return(nil).Once()
	res := s.poll()
	s.False(res.Started)
	s.Equal("it is ready", res.Reason)
}

func (s *pollSuite) TestRunningBuildIsLeftAlone() {
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, time.Time{}, commit)
	res := s.poll()
	s.False(res.Started)
	s.Equal("its build is running", res.Reason)
}

func (s *pollSuite) TestRunningRetireIsLeftAlone() {
	s.readyLayer("onyx-layer-6fb7")
	s.m.apps["onyx-layer-6fb7"].readyAt = nil
	s.tmp.put(RetireWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, time.Time{}, "")
	res := s.poll()
	s.False(res.Started)
	s.Equal("its retire is running", res.Reason)
}

func (s *pollSuite) TestStoppedBuildIsLeftStopped() {
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.now.Add(-48*time.Hour), commit)
	res := s.poll()
	s.False(res.Started)
	s.Equal("its last build was stopped by a person", res.Reason)
}

func (s *pollSuite) TestStoppedBuildOfAnOlderCommitIsStartedForTheNewOne() {
	s.expectBuild()
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, s.now.Add(-time.Minute), offBranch)
	res := s.poll()
	s.True(res.Started)
}

func (s *pollSuite) TestALayerOfAnotherSchemaIsRefused() {
	s.readyLayer("onyx-layer-6fb7")
	s.m.apps["onyx-layer-6fb7"].params = map[string]string{"schema": "6fb7aaaaaaaa"}
	s.env.OnWorkflow(WatchLayerName, mock.Anything, WatchInput{Layer: "onyx-layer-6fb7"}).Return(nil).Once()
	s.env.ExecuteWorkflow(PollSchemaName, PollInput{})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "is not the layer of schema "+schema)
	s.Contains(err.Error(), ErrLayerSchema)
	// The repeat create changed nothing.
	s.Equal(map[string]string{"schema": "6fb7aaaaaaaa"}, s.m.apps["onyx-layer-6fb7"].params)
}

func (s *pollSuite) TestABuildStartedByHandMeanwhileIsKept() {
	// The poll itself runs under the build's ID here, so its start of the
	// build meets a running workflow, as it would a build started by hand
	// between its read and its start.
	s.env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: BuildWorkflowID("onyx-layer-6fb7")})
	res := s.poll()
	s.False(res.Started)
	s.Equal("its build was started by someone else", res.Reason)
}

func (s *pollSuite) TestFailedBuildIsNotHammered() {
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, s.now.Add(-time.Hour), commit)
	res := s.poll()
	s.False(res.Started)
	s.Contains(res.Reason, "its last build failed; started again after 2026-12-06T17:00:00Z")
}

func (s *pollSuite) TestFailedBuildIsStartedAgainAfterTheBackoff() {
	s.expectBuild()
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, s.now.Add(-7*time.Hour), commit)
	res := s.poll()
	s.True(res.Started)
	s.Equal("its last build failed more than 6h0m0s ago", res.Reason)
}

func (s *pollSuite) TestFailedBuildWithNoCommitInItsMemoIsStartedAgain() {
	// A build started by hand without the memo failed a minute ago: the
	// poll cannot tell it was for the head, so it starts the head's build.
	s.expectBuild()
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, s.now.Add(-time.Minute), "")
	res := s.poll()
	s.True(res.Started)
	s.Equal("its last build failed for a commit not in its memo", res.Reason)
}

func (s *pollSuite) TestFailedBuildIsStartedAgainForANewCommit() {
	s.expectBuild()
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, s.now.Add(-time.Minute), offBranch)
	res := s.poll()
	s.True(res.Started)
}

func (s *pollSuite) TestRetiredLayerThatIsTheHeadAgainIsRebuilt() {
	s.expectBuild()
	s.tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.now.Add(-48*time.Hour), commit)
	res := s.poll()
	s.True(res.Started)
	s.Equal("it was retired since its build", res.Reason)
}

func (s *pollSuite) TestMultipleHeadsAreRefused() {
	files := map[string]string{
		"a.py": migration("aaaaaaaaaaaa", "None"),
		"b.py": migration("bbbbbbbbbbbb", `"aaaaaaaaaaaa"`),
		"c.py": migration("cccccccccccc", `"aaaaaaaaaaaa"`),
	}
	s.fork.files[commit] = files
	s.env.ExecuteWorkflow(PollSchemaName, PollInput{})
	err := s.env.GetWorkflowError()
	s.Error(err)
	var ae *temporal.ActivityError
	s.True(errors.As(err, &ae))
	var app *temporal.ApplicationError
	s.True(errors.As(ae.Unwrap(), &app))
	s.Equal(ErrMultipleHeads, app.Type())
	s.Contains(err.Error(), "more than one alembic head: bbbbbbbbbbbb, cccccccccccc")
	// Not retried within the poll.
	s.Equal(1, s.fork.fetches)
}

func (s *pollSuite) TestAHeadTheBuildCannotTakeIsRefused() {
	s.fork.files[commit] = map[string]string{"x.py": migration("9drpiiw74ljy", "None")}
	s.env.ExecuteWorkflow(PollSchemaName, PollInput{})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "12 hex digits")
}

func (s *pollSuite) TestRateLimitEndsThePoll() {
	s.fork.limited = true
	s.env.ExecuteWorkflow(PollSchemaName, PollInput{})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "rate limit")
	s.Equal(1, s.fork.tips)
}

func (s *pollSuite) TestEachReadyLayerGetsItsWatch() {
	s.readyLayer("onyx-layer-1111")
	s.readyLayer("onyx-layer-6fb7")
	s.m.apps["onyx-layer-2222"] = &fakeApp{kind: KindLayer, client: true, created: s.now} // being built
	s.m.apps["onyx-layer-1111-rustfs"] = &fakeApp{kind: KindLayerApp, root: "onyx-layer-1111", client: true}
	s.env.OnWorkflow(WatchLayerName, mock.Anything, WatchInput{Layer: "onyx-layer-1111"}).Return(nil).Once()
	s.env.OnWorkflow(WatchLayerName, mock.Anything, WatchInput{Layer: "onyx-layer-6fb7"}).Return(nil).Once()
	res := s.poll()
	s.Equal([]string{"onyx-layer-1111", "onyx-layer-6fb7"}, res.Watches)
	s.False(res.Started)
}

func TestFindHeadReadsATarballOncePerCommit(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	fork := &fakeFork{branch: "holos-2026-12-04", commit: commit, files: map[string]map[string]string{commit: versions}}
	acts := &Activities{Fork: fork, Heads: &HeadCache{}}
	env.RegisterActivity(acts)
	for range 3 {
		v, err := env.ExecuteActivity(acts.FindHead)
		if err != nil {
			t.Fatal(err)
		}
		var h Head
		if err := v.Get(&h); err != nil || h.Schema != schema {
			t.Fatalf("head %+v %v", h, err)
		}
	}
	if fork.tips != 3 || fork.fetches != 1 {
		t.Fatalf("tips %d fetches %d", fork.tips, fork.fetches)
	}
}

func TestDecide(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	head := Head{Commit: commit, Schema: schema}
	built := LayerWorkflows{Build: WorkflowState{Exists: true, CloseTime: now.Add(-time.Hour)}}
	failed := func(c string) LayerWorkflows {
		return LayerWorkflows{Build: WorkflowState{Exists: true, Failed: true, CloseTime: now.Add(-time.Hour), Commit: c}}
	}
	for _, tc := range []struct {
		name  string
		ls    LayerSet
		wf    LayerWorkflows
		start bool
	}{
		{"nothing", LayerSet{}, LayerWorkflows{}, true},
		{"ready", LayerSet{Exists: true, Ready: true}, built, false},
		{"ready by hand, no record", LayerSet{Exists: true, Ready: true}, LayerWorkflows{}, false},
		{"closed by a retire part way", LayerSet{Exists: true}, built, false},
		{"not ready, no record", LayerSet{Exists: true}, LayerWorkflows{}, true},
		{"retired", LayerSet{}, built, true},
		{"failed for the head, an hour ago", LayerSet{Exists: true}, failed(commit), false},
		{"failed for another commit", LayerSet{Exists: true}, failed(strings.Repeat("b", 40)), true},
		{"failed with no commit in its memo", LayerSet{Exists: true}, failed(""), true},
		{"stopped by a person, no commit in its memo", LayerSet{Exists: true}, LayerWorkflows{Build: WorkflowState{Exists: true, Stopped: true}}, false},
	} {
		if start, why := decide(tc.ls, tc.wf, head, now, 6*time.Hour); start != tc.start {
			t.Errorf("%s: start %v (%s)", tc.name, start, why)
		}
	}
}

// fakeSchedules is a ScheduleClient with one schedule.
type fakeSchedules struct {
	client.ScheduleClient
	opts    *client.ScheduleOptions
	sched   *client.Schedule
	creates int
	updates int
	pauses  []string
	unpause int
}

type fakeHandle struct {
	client.ScheduleHandle
	f *fakeSchedules
}

func (f *fakeSchedules) Create(_ context.Context, o client.ScheduleOptions) (client.ScheduleHandle, error) {
	f.creates++
	if f.sched != nil {
		return nil, temporal.ErrScheduleAlreadyRunning
	}
	f.opts = &o
	f.sched = &client.Schedule{Action: o.Action, Spec: &o.Spec, State: &client.ScheduleState{}}
	return fakeHandle{f: f}, nil
}

func (f *fakeSchedules) GetHandle(context.Context, string) client.ScheduleHandle {
	return fakeHandle{f: f}
}

func (h fakeHandle) Describe(context.Context) (*client.ScheduleDescription, error) {
	if h.f.sched == nil {
		return nil, serviceerror.NewNotFound("schedule not found")
	}
	return &client.ScheduleDescription{Schedule: *h.f.sched}, nil
}

func (h fakeHandle) Update(_ context.Context, o client.ScheduleUpdateOptions) error {
	h.f.updates++
	u, err := o.DoUpdate(client.ScheduleUpdateInput{Description: client.ScheduleDescription{Schedule: *h.f.sched}})
	if err != nil {
		return err
	}
	h.f.sched = u.Schedule
	return nil
}

func (h fakeHandle) Pause(_ context.Context, o client.SchedulePauseOptions) error {
	h.f.pauses = append(h.f.pauses, o.Note)
	h.f.sched.State = &client.ScheduleState{Paused: true, Note: o.Note}
	return nil
}

func (h fakeHandle) Unpause(context.Context, client.ScheduleUnpauseOptions) error {
	h.f.unpause++
	h.f.sched.State = &client.ScheduleState{}
	return nil
}

func TestEnsureSchedule(t *testing.T) {
	ctx := context.Background()
	f := &fakeSchedules{}
	if what, err := EnsureSchedule(ctx, f, 0); err != nil || what != "off; no schedule" {
		t.Fatalf("off with none: %q %v", what, err)
	}
	if what, err := EnsureSchedule(ctx, f, 10*time.Minute); err != nil || what != "created" {
		t.Fatalf("create: %q %v", what, err)
	}
	if f.opts.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_SKIP || f.opts.Spec.Intervals[0].Every != 10*time.Minute {
		t.Fatalf("options %+v", f.opts)
	}
	act := f.opts.Action.(*client.ScheduleWorkflowAction)
	if act.Workflow != PollSchemaName || act.TaskQueue != TaskQueue {
		t.Fatalf("action %+v", act)
	}
	// A new interval updates the schedule in place.
	if what, err := EnsureSchedule(ctx, f, 15*time.Minute); err != nil || what != "updated" {
		t.Fatalf("update: %q %v", what, err)
	}
	if f.sched.Spec.Intervals[0].Every != 15*time.Minute || f.sched.Policy.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_SKIP {
		t.Fatalf("schedule %+v", f.sched)
	}
	// Off pauses it; on again unpauses the worker's own pause.
	if what, err := EnsureSchedule(ctx, f, 0); err != nil || what != "off; paused" {
		t.Fatalf("off: %q %v", what, err)
	}
	if what, err := EnsureSchedule(ctx, f, 10*time.Minute); err != nil || what != "updated; unpaused" {
		t.Fatalf("on again: %q %v", what, err)
	}
	// A pause a person made is kept.
	f.sched.State = &client.ScheduleState{Paused: true, Note: "investigating"}
	if what, err := EnsureSchedule(ctx, f, 10*time.Minute); err != nil || what != "updated" || !f.sched.State.Paused {
		t.Fatalf("person's pause: %q %v %+v", what, err, f.sched.State)
	}
}

func TestDescribeLayerWorkflowsReadsTheMemo(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	tmp := &fakeTemporal{}
	closed := time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
	tmp.put(BuildWorkflowID("onyx-layer-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, closed, commit)
	acts := &Activities{Temporal: tmp}
	env.RegisterActivity(acts)
	v, err := env.ExecuteActivity(acts.DescribeLayerWorkflows, "onyx-layer-6fb7")
	if err != nil {
		t.Fatal(err)
	}
	var wf LayerWorkflows
	if err := v.Get(&wf); err != nil {
		t.Fatal(err)
	}
	want := LayerWorkflows{Build: WorkflowState{Exists: true, Failed: true, CloseTime: closed, Commit: commit}}
	if !wf.Build.CloseTime.Equal(closed) || wf.Build.Commit != commit || !wf.Build.Failed || wf.Retire.Exists {
		t.Fatalf("got %+v, want %+v", wf, want)
	}
}
