package layer

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/holos-run/previews/internal/machines"
)

func (s *layerSuite) TestBuildRetriesMakeNoSecondService() {
	s.expectWatch("onyx-6fb7")
	// Both creates succeed but answer an error, as when the Postgres's
	// answer is lost and machines-api's wait for the Valkey ends first,
	// and both services take a while to be ready.
	s.m.loseCreate = 2
	s.m.serviceDelay = 3
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	s.Len(s.m.postgres, 1)
	s.Len(s.m.valkey, 1)
	s.Len(s.m.callsLike("postgres create "), 1)
	s.Len(s.m.callsLike("valkey create "), 1)
	s.Equal([]string{"postgres user pg0001 member writer"}, s.m.callsLike("postgres user "))
	s.Equal("pg0001", s.m.apps["onyx-6fb7"].params["postgres"])
	s.Equal("onyx-6fb7-valkey", s.m.apps["onyx-6fb7"].params["valkey"])
}

func (s *layerSuite) TestBuildAgainFindsItsServices() {
	s.expectWatch("onyx-6fb7")
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	// The layer's services are found by name, and its member user in the
	// spec already.
	s.Empty(s.m.callsLike("postgres create "))
	s.Empty(s.m.callsLike("valkey create "))
	s.Empty(s.m.callsLike("postgres user "))
	s.Equal("pg0001", s.m.apps["onyx-6fb7"].params["postgres"])
}

func (s *layerSuite) TestBuildStopsOnAFailedService() {
	s.m.failService = true
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "type: "+ErrServiceFailed)
	// No layer is made on a failed service.
	s.Empty(s.m.callsLike("create "))
}

func (s *layerSuite) TestRebuildOfAFirstKindLayerKeepsItsKind() {
	s.expectWatch("onyx-6fb7")
	s.builtLayer("onyx-6fb7", time.Now().Add(-time.Hour))
	s.m.apps["onyx-6fb7"].kind = KindLayerV1
	s.m.apps["onyx-6fb7"].params = map[string]string{"schema": schema}
	s.m.postgres, s.m.valkey = nil, nil
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	s.Equal(KindLayerV1, s.m.apps["onyx-6fb7"].kind)
	s.Empty(s.m.callsLike("postgres "))
	s.Empty(s.m.callsLike("valkey "))
}

func (s *layerSuite) TestRetireOfAFirstKindLayerDestroysNoService() {
	s.builtLayer("onyx-6fb7", time.Now())
	s.m.apps["onyx-6fb7"].kind = KindLayerV1
	s.m.postgres, s.m.valkey = nil, nil
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(s.env.GetWorkflowError())
	s.Empty(s.m.apps)
	s.Empty(s.m.callsLike("postgres destroy "))
	s.Empty(s.m.callsLike("valkey destroy "))
}

func (s *layerSuite) TestRetireAgainDestroysTheServicesOfALayerGone() {
	// A retire that failed after it destroyed the layer, run again: the
	// layer is gone, its services are not.
	s.m.addLayerServices("onyx-6fb7")
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(s.env.GetWorkflowError())
	var res RetireResult
	s.NoError(s.env.GetWorkflowResult(&res))
	s.Equal([]string{"pg0001", "onyx-6fb7-valkey"}, res.Destroyed)
	s.Empty(s.m.postgres)
	s.Empty(s.m.valkey)
}

func (s *layerSuite) TestRetireCountsAServiceGoneAsDestroyed() {
	s.builtLayer("onyx-6fb7", time.Now())
	s.m.valkeyGoneAtDestroy = true
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(s.env.GetWorkflowError())
	s.Empty(s.m.valkey)
	s.Len(s.m.callsLike("valkey destroy "), 1)
}

func TestEnsurePostgresRefusesAMemberOfAnotherRole(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	params := m.addLayerServices("onyx-6fb7")
	m.postgres[params["postgres"]].users = []machines.PostgresUser{{Username: MemberUser, Role: "reader"}}
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.EnsurePostgres, "onyx-6fb7")
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || ae.Type() != ErrRefused || !ae.NonRetryable() {
		t.Fatalf("want a non-retryable refusal, got %v", err)
	}
}

func TestCheckServicesReadyWaitsThenSucceeds(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	params := m.addLayerServices("onyx-6fb7")
	m.postgres[params["postgres"]].notReady = 1
	m.valkey["onyx-6fb7-valkey"].notReady = 1
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	for _, run := range []func() error{
		func() error { _, err := env.ExecuteActivity(acts.CheckPostgresReady, params["postgres"]); return err },
		func() error { _, err := env.ExecuteActivity(acts.CheckValkeyReady, "onyx-6fb7-valkey"); return err },
	} {
		err := run()
		var ae *temporal.ApplicationError
		if err == nil || (errors.As(err, &ae) && ae.NonRetryable()) {
			t.Fatalf("want a retryable not ready, got %v", err)
		}
		if err := run(); err != nil {
			t.Fatalf("want ready, got %v", err)
		}
	}
}

func TestCheckLayerSchemaRepeatsTheCreateOfEitherKind(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	m.apps["onyx-6fb7"] = &fakeApp{kind: KindLayer, client: true, params: m.addLayerServices("onyx-6fb7")}
	m.apps["onyx-1111"] = &fakeApp{kind: KindLayerV1, client: true, params: map[string]string{"schema": "111111111111"}}
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	for _, in := range []BuildInput{
		{Schema: schema, Commit: commit},
		{Schema: "111111111111", Commit: commit, Name: "onyx-1111"},
	} {
		if _, err := env.ExecuteActivity(acts.CheckLayerSchema, in); err != nil {
			t.Fatalf("%s: %v", in.Layer(), err)
		}
	}
	_, err := env.ExecuteActivity(acts.CheckLayerSchema, BuildInput{Schema: "222222222222", Commit: commit, Name: "onyx-1111"})
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || ae.Type() != ErrLayerSchema {
		t.Fatalf("want ErrLayerSchema, got %v", err)
	}
}

func (s *layerSuite) TestBuildAgainAfterAFailedServiceSucceeds() {
	s.m.failService = true
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.Error(s.env.GetWorkflowError())
	s.Contains(s.env.GetWorkflowError().Error(), "type: "+ErrServiceFailed)

	// The platform is well again: the next build destroys the failed
	// services, which no layer names yet, and makes them again.
	s.m.failService = false
	env := s.NewTestWorkflowEnvironment()
	Register(env, s.acts)
	env.OnWorkflow(WatchLayerName, mock.Anything, WatchInput{Layer: "onyx-6fb7"}).Return(nil)
	env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(env.GetWorkflowError())
	s.Equal([]string{"postgres destroy pg0001"}, s.m.callsLike("postgres destroy "))
	s.Equal([]string{"valkey destroy onyx-6fb7-valkey"}, s.m.callsLike("valkey destroy "))
	s.Len(s.m.postgres, 1)
	s.Equal("pg0002", s.m.apps["onyx-6fb7"].params["postgres"])
}

func (s *layerSuite) TestRetireLeavesTheServicesOfARunningBuild() {
	// A build made the services and has not made the layer's record yet.
	s.m.addLayerServices("onyx-6fb7")
	s.tmp.put(BuildWorkflowID("onyx-6fb7"), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, time.Time{}, "")
	s.env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	err := s.env.GetWorkflowError()
	s.Error(err)
	s.Contains(err.Error(), "type: "+ErrBuildRunning)
	s.Empty(s.m.callsLike("postgres destroy "))
	s.Empty(s.m.callsLike("valkey destroy "))
	s.Len(s.m.postgres, 1)
	s.Len(s.m.valkey, 1)
}

func (s *layerSuite) TestServicesOfAnotherCreatorAreNeitherTakenNorDestroyed() {
	s.expectWatch("onyx-6fb7")
	// A person of the client's project made a Postgres of the same name,
	// which the client sees and may not act on.
	s.m.addLayerServices("other")
	s.m.postgres["pg0001"].Name = PostgresName("onyx-6fb7")
	s.m.postgres["pg0001"].viewOnly = true
	delete(s.m.valkey, ValkeyName("other"))
	s.env.ExecuteWorkflow(BuildLayerName, BuildInput{Schema: schema, Commit: commit})
	s.NoError(s.env.GetWorkflowError())
	s.Equal("pg0002", s.m.apps["onyx-6fb7"].params["postgres"])

	env := s.NewTestWorkflowEnvironment()
	Register(env, s.acts)
	env.OnRequestCancelExternalWorkflow(mock.Anything, mock.Anything, mock.Anything).Return(&temporal.UnknownExternalWorkflowExecutionError{}).Maybe()
	env.ExecuteWorkflow(RetireLayerName, RetireInput{Layer: "onyx-6fb7"})
	s.NoError(env.GetWorkflowError())
	s.Equal([]string{"postgres destroy pg0002"}, s.m.callsLike("postgres destroy "))
	s.Contains(s.m.postgres, "pg0001")
}

func TestEnsureStopsOnAFailedServiceUnderALayer(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	params := m.addLayerServices("onyx-6fb7")
	m.apps["onyx-6fb7"] = &fakeApp{kind: KindLayer, client: true, params: params}
	m.postgres[params["postgres"]].failed = true
	m.valkey["onyx-6fb7-valkey"].failed = true
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	for _, act := range []any{acts.EnsurePostgres, acts.EnsureValkey} {
		_, err := env.ExecuteActivity(act, "onyx-6fb7")
		var ae *temporal.ApplicationError
		if !errors.As(err, &ae) || ae.Type() != ErrServiceFailed || !ae.NonRetryable() {
			t.Fatalf("want ErrServiceFailed, got %v", err)
		}
	}
	if got := m.callsLike("postgres destroy "); len(got) != 0 {
		t.Fatalf("a layer's Postgres was destroyed: %v", got)
	}
	if got := m.callsLike("valkey destroy "); len(got) != 0 {
		t.Fatalf("a layer's Valkey was destroyed: %v", got)
	}
}

func TestEnsureValkeyRetriesACreateThatMadeNothing(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	m.refuseValkey = true
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.EnsureValkey, "onyx-6fb7")
	var ae *temporal.ApplicationError
	if err == nil || (errors.As(err, &ae) && ae.NonRetryable()) {
		t.Fatalf("want a retryable error, got %v", err)
	}
	if len(m.valkey) != 0 {
		t.Fatalf("valkey %v", m.valkey)
	}
}

func TestCheckPostgresReadyRetriesANotFound(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	acts := &Activities{Machines: newFakeMachines()}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.CheckPostgresReady, "pg9999")
	var ae *temporal.ApplicationError
	if err == nil || (errors.As(err, &ae) && ae.NonRetryable()) {
		t.Fatalf("want a retryable error, got %v", err)
	}
}

func TestCheckLayerSchemaOfALayerWithoutItsPostgres(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	m.apps["onyx-6fb7"] = &fakeApp{kind: KindLayer, client: true, params: map[string]string{"schema": schema, "postgres": "pg0001", "valkey": "onyx-6fb7-valkey"}}
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.CheckLayerSchema, BuildInput{Schema: schema, Commit: commit})
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || ae.Type() != ErrServiceGone || !ae.NonRetryable() {
		t.Fatalf("want ErrServiceGone, got %v", err)
	}
}
