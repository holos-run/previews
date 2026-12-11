package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/holos-run/previews/internal/layer"
)

type fakeRun struct{ id string }

func (r fakeRun) GetID() string                  { return r.id }
func (r fakeRun) GetRunID() string               { return "run-1" }
func (r fakeRun) GetFirstExecutionRunID() string { return "run-1" }
func (r fakeRun) Get(context.Context, any) error { return nil }
func (r fakeRun) GetWithOptions(context.Context, any, client.WorkflowRunGetOptions) error {
	return nil
}

type fakeStarter struct {
	opts client.StartWorkflowOptions
	wf   any
	args []any
	// running is the memo commit of a running run of every ID, "" for
	// none.
	running string
}

func (f *fakeStarter) DescribeWorkflowExecution(_ context.Context, id, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if f.running == "" {
		return nil, serviceerror.NewNotFound("workflow not found for ID: " + id)
	}
	p, _ := converter.GetDefaultDataConverter().ToPayload(f.running)
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		Memo:   &commonpb.Memo{Fields: map[string]*commonpb.Payload{layer.MemoCommit: p}},
	}}, nil
}

func (f *fakeStarter) ExecuteWorkflow(_ context.Context, opts client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	f.opts, f.wf, f.args = opts, wf, args
	return fakeRun{id: opts.ID}, nil
}

func withFake(t *testing.T) *fakeStarter {
	f := &fakeStarter{}
	old := dial
	dial = func() (starter, func(), error) { return f, func() {}, nil }
	t.Cleanup(func() { dial = old })
	return f
}

func TestBuildLayer(t *testing.T) {
	f := withFake(t)
	var out bytes.Buffer
	err := run(context.Background(), []string{"build-layer", "--schema", "6fb778103ec0", "--commit", strings.Repeat("a", 40)}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if f.opts.ID != "build-onyx-6fb7" || f.opts.TaskQueue != layer.TaskQueue || f.wf != layer.BuildLayerName {
		t.Fatalf("started %+v %v", f.opts, f.wf)
	}
	if f.opts.WorkflowIDConflictPolicy != enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING {
		t.Fatal("a second start must attach to the running build")
	}
	in := f.args[0].(layer.BuildInput)
	if in.Schema != "6fb778103ec0" || in.Layer() != "onyx-6fb7" {
		t.Fatalf("input %+v", in)
	}
	// The poll reads the commit of a failed build from its memo.
	if f.opts.Memo[layer.MemoCommit] != strings.Repeat("a", 40) || f.opts.Memo[layer.MemoSchema] != "6fb778103ec0" {
		t.Fatalf("memo %v", f.opts.Memo)
	}
	if !strings.Contains(out.String(), "build-onyx-6fb7 run run-1") {
		t.Fatalf("output %q", out.String())
	}
}

func TestBuildLayerRefusesBadInput(t *testing.T) {
	f := withFake(t)
	err := run(context.Background(), []string{"build-layer", "--schema", "head", "--commit", "main"}, &bytes.Buffer{})
	if err == nil || f.wf != nil {
		t.Fatalf("want a refusal before any start, got %v", err)
	}
}

func TestRetireLayer(t *testing.T) {
	for _, args := range [][]string{
		{"retire-layer", "onyx-6fb7"},
		{"retire-layer", "onyx-6fb7", "--wait"},
		{"retire-layer", "--wait", "onyx-6fb7"},
	} {
		f := withFake(t)
		if err := run(context.Background(), args, &bytes.Buffer{}); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		if f.opts.ID != "retire-onyx-6fb7" || f.wf != layer.RetireLayerName || f.args[0].(layer.RetireInput).Layer != "onyx-6fb7" {
			t.Fatalf("%v: started %+v %v %v", args, f.opts, f.wf, f.args)
		}
	}
	if err := run(context.Background(), []string{"retire-layer"}, &bytes.Buffer{}); err == nil {
		t.Fatal("a retire with no layer must be refused")
	}
}

func TestPollSchema(t *testing.T) {
	f := withFake(t)
	var out bytes.Buffer
	if err := run(context.Background(), []string{"poll-schema"}, &out); err != nil {
		t.Fatal(err)
	}
	if f.opts.ID != "poll-schema-now" || f.opts.TaskQueue != layer.TaskQueue || f.wf != layer.PollSchemaName {
		t.Fatalf("started %+v %v", f.opts, f.wf)
	}
	if _, ok := f.args[0].(layer.PollInput); !ok {
		t.Fatalf("input %#v", f.args[0])
	}
}

func TestDeployLive(t *testing.T) {
	f := withFake(t)
	sha := strings.Repeat("b", 40)
	if err := run(context.Background(), []string{"deploy-live", "--layer", "onyx-6fb7", "--commit", sha}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if f.opts.ID != "deploy-live-onyx-6fb7" || f.wf != layer.DeployLiveName {
		t.Fatalf("started %+v %v", f.opts, f.wf)
	}
	if f.opts.WorkflowIDConflictPolicy != enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING {
		t.Fatal("a second start must attach to the running deploy")
	}
	if in := f.args[0].(layer.DeployLiveInput); in.Layer != "onyx-6fb7" || in.Commit != sha {
		t.Fatalf("input %+v", in)
	}
	// The poll reads the live app's commit from the memo.
	if f.opts.Memo[layer.MemoCommit] != sha {
		t.Fatalf("memo %v", f.opts.Memo)
	}
	f = withFake(t)
	if err := run(context.Background(), []string{"deploy-live", "--layer", "onyx-6fb7", "--commit", "main"}, &bytes.Buffer{}); err == nil || f.wf != nil {
		t.Fatalf("want a refusal before any start, got %v", err)
	}
}

func TestDeployLiveRefusesARunningDeployOfAnotherCommit(t *testing.T) {
	sha := strings.Repeat("b", 40)
	f := withFake(t)
	f.running = strings.Repeat("c", 40)
	err := run(context.Background(), []string{"deploy-live", "--layer", "onyx-6fb7", "--commit", sha}, &bytes.Buffer{})
	if err == nil || f.wf != nil || !strings.Contains(err.Error(), "deploy-live-onyx-6fb7 is running for "+f.running+", not "+sha) {
		t.Fatalf("want a refusal before any start, got %v", err)
	}
	// One for the same commit is attached to.
	f = withFake(t)
	f.running = sha
	if err := run(context.Background(), []string{"deploy-live", "--layer", "onyx-6fb7", "--commit", sha}, &bytes.Buffer{}); err != nil || f.wf != layer.DeployLiveName {
		t.Fatalf("want a start that attaches, got %v %v", err, f.wf)
	}
}
