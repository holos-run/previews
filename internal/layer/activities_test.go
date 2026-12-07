package layer

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/holos-run/previews/internal/machines"
)

func TestWaitLogSkipsEarlierBoots(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	m.apps["bg"] = &fakeApp{kind: KindLayerApp, root: "l", client: true}
	since := time.Now()
	m.appendLog("bg", since.Add(-time.Hour), LineSetupDone+" (an earlier boot)")
	m.appendLog("bg", since.Add(time.Second), "INFO starting")
	m.appendLog("bg", since.Add(2*time.Second), "NOTICE:  12/05/2026 holos_layer_setup.py  95: "+LineSetupDone)
	acts := &Activities{Machines: m, Beat: time.Millisecond}
	env.RegisterActivity(acts)
	v, err := env.ExecuteActivity(acts.WaitLog, WaitLogInput{App: "bg", Prefix: LineSetupDone, Since: since})
	if err != nil {
		t.Fatal(err)
	}
	var line string
	if err := v.Get(&line); err != nil || line != LineSetupDone {
		t.Fatalf("got %q %v", line, err)
	}
}

func TestWaitLogResumesFromItsHeartbeat(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	m.apps["bg"] = &fakeApp{kind: KindLayerApp, root: "l", client: true}
	m.appendLog("bg", time.Now(), LineIndexed+" 1 documents. (read by the last attempt)")
	m.appendLog("bg", time.Now(), LineIndexed+" 2 documents.")
	acts := &Activities{Machines: m, Beat: time.Millisecond}
	env.RegisterActivity(acts)
	env.SetHeartbeatDetails("1")
	v, err := env.ExecuteActivity(acts.WaitLog, WaitLogInput{App: "bg", Prefix: LineIndexed})
	if err != nil {
		t.Fatal(err)
	}
	var line string
	_ = v.Get(&line)
	if line != LineIndexed+" 2 documents." {
		t.Fatalf("got %q", line)
	}
}

func TestDestroyRefusalIsRetryableAndCreateRefusalIsNot(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	m.apps["l"] = &fakeApp{kind: KindLayer, client: true}
	m.apps["pe"] = &fakeApp{kind: "onyx-preview", root: "l"}
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.DestroyApp, "l")
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || ae.Type() != ErrRefused || ae.NonRetryable() {
		t.Fatalf("destroy refusal: %v", err)
	}
	m.refuseCreate = "Kind layer-app is not created by the client previews-worker."
	_, err = env.ExecuteActivity(acts.CreateApp, machines.CreateApp{Name: "x"})
	if !errors.As(err, &ae) || !ae.NonRetryable() {
		t.Fatalf("create refusal: %v", err)
	}
}

func TestGetLayerStatusNewest(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	t0 := time.Now().Add(-time.Hour)
	ready := t0.Add(time.Minute)
	m.apps["old"] = &fakeApp{kind: KindLayer, client: true, created: t0, readyAt: &ready}
	m.apps["new"] = &fakeApp{kind: KindLayer, client: true, created: t0.Add(30 * time.Minute)} // not ready yet
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	get := func(layer string) LayerStatus {
		v, err := env.ExecuteActivity(acts.GetLayerStatus, layer)
		if err != nil {
			t.Fatal(err)
		}
		var st LayerStatus
		_ = v.Get(&st)
		return st
	}
	if st := get("old"); !st.Exists || !st.Newest {
		t.Fatalf("a newer layer that is not ready does not count: %+v", st)
	}
	r2 := t0.Add(40 * time.Minute)
	m.apps["new"].readyAt = &r2
	if st := get("old"); st.Newest {
		t.Fatalf("old is not the newest once new is ready: %+v", st)
	}
	if st := get("gone"); st.Exists {
		t.Fatalf("gone: %+v", st)
	}
}

func TestMatchLine(t *testing.T) {
	for _, tc := range []struct {
		msg, prefix, want string
		ok                bool
	}{
		{LineSetupDone, LineSetupDone, LineSetupDone, true},
		{"NOTICE:  12/05/2026 02:00:23 PM  holos_layer_setup.py  95: " + LineSetupDone, LineSetupDone, LineSetupDone, true},
		{"  " + LineIndexed + " 3 documents.", LineIndexed, LineIndexed + " 3 documents.", true},
		{"INFO: we wait until " + LineSetupDone, LineSetupDone, "", false},
		{"echo '" + LineSetupDone + "'", LineSetupDone, "", false},
	} {
		got, ok := matchLine(tc.msg, tc.prefix)
		if ok != tc.ok || got != tc.want {
			t.Errorf("matchLine(%q) = %q %v, want %q %v", tc.msg, got, ok, tc.want, tc.ok)
		}
	}
}

func TestWaitLogSkipsUntimedLinesAndFailsFast(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	m.apps["bg"] = &fakeApp{kind: KindLayerApp, root: "l", client: true}
	since := time.Now()
	m.appendLog("bg", time.Time{}, LineIndexed+" 9 documents. (no time, an unknown boot)")
	m.appendLog("bg", since.Add(time.Second), LineIndexFailed+" timeout.")
	acts := &Activities{Machines: m, Beat: time.Millisecond}
	env.RegisterActivity(acts)
	_, err := env.ExecuteActivity(acts.WaitLog, WaitLogInput{App: "bg", Prefix: LineIndexed, Fail: LineIndexFailed, Since: since})
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || ae.Type() != ErrSetupFailed || !ae.NonRetryable() {
		t.Fatalf("want a non-retryable ErrSetupFailed, got %v", err)
	}
}

// TestTemporaryRefusalIsRetryable: machines-api's refusal for a moment (a
// 403 with Retry-After) is retried by every activity that reads the layer,
// never taken for a lasting refusal, a gone layer or another schema's; a
// lasting refusal still fails at once.
func TestTemporaryRefusalIsRetryable(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	m := newFakeMachines()
	in := BuildInput{Schema: schema, Commit: commit}
	layer := in.Layer()
	t0 := time.Now().Add(-time.Hour)
	ready := t0.Add(time.Minute)
	m.apps[layer] = &fakeApp{kind: KindLayer, client: true, created: t0, readyAt: &ready, params: map[string]string{"schema": schema}}
	acts := &Activities{Machines: m}
	env.RegisterActivity(acts)
	retryable := func(what string, err error) {
		t.Helper()
		var ae *temporal.ApplicationError
		if err == nil || (errors.As(err, &ae) && ae.NonRetryable()) {
			t.Errorf("%s with a refusal for a moment = %v, want a retryable error", what, err)
		}
	}
	// A newer layer, not ready, so the newest check reads it too.
	m.apps["onyx-layer-0000"] = &fakeApp{kind: KindLayer, client: true, created: t0.Add(time.Minute)}
	// GetLayerStatus reads the layer's set, then its own set again (once
	// taken for a layer gone, which ended the watch), then the client's
	// apps, then each other app's set. Each refused in turn.
	for skip, call := range []string{"set " + layer, "set " + layer, "list", "set onyx-layer-0000"} {
		m.later, m.laterAfter, m.calls = 1, skip, nil
		v, err := env.ExecuteActivity(acts.GetLayerStatus, layer)
		what := fmt.Sprintf("GetLayerStatus with call %d (%s) refused", skip+1, call)
		if got := m.callsLike("later "); len(got) != 1 || got[0] != "later "+call {
			t.Fatalf("%s: refused %v", what, got)
		}
		if err == nil {
			var st LayerStatus
			_ = v.Get(&st)
			t.Errorf("%s = %+v, want a retryable error", what, st)
			continue
		}
		retryable(what, err)
	}
	m.laterAfter = 0
	m.later = 1
	_, err := env.ExecuteActivity(acts.ListReadyLayers)
	retryable("ListReadyLayers", err)
	m.later = 1
	_, err = env.ExecuteActivity(acts.CheckLayerSchema, in)
	retryable("CheckLayerSchema's read", err)
	// The schema check's create again refused for a moment is not
	// another schema's layer.
	m.later, m.laterOnly = 1, "create "
	_, err = env.ExecuteActivity(acts.CheckLayerSchema, in)
	retryable("CheckLayerSchema's create", err)
	m.later, m.laterOnly = 1, ""
	_, err = env.ExecuteActivity(acts.CreateApp, machines.CreateApp{Name: "x"})
	retryable("CreateApp", err)

	// Once machines-api answers, the read succeeds.
	m.later = 0
	v, err := env.ExecuteActivity(acts.GetLayerStatus, layer)
	if err != nil {
		t.Fatal(err)
	}
	var st LayerStatus
	_ = v.Get(&st)
	if !st.Exists || !st.Ready || !st.Newest {
		t.Fatalf("status %+v", st)
	}
	// A lasting refusal still fails at once.
	m.refuseCreate = "Kind persistence-layer is not created by the client previews-worker."
	_, err = env.ExecuteActivity(acts.CreateApp, machines.CreateApp{Name: "x"})
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || ae.Type() != ErrRefused || !ae.NonRetryable() {
		t.Fatalf("a lasting refusal = %v, want non-retryable %s", err, ErrRefused)
	}
}
