package layer

import (
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Register registers the workflows and acts on w. Under worker versioning
// (temporal-worker-controller), a build and a retire stay pinned to the
// version they started on, which the controller keeps until they close. The
// watch runs for the layer's life, so it moves to the current version at its
// next task (auto-upgrade): its code must stay replay-compatible, and it
// continues as new every watchRounds reads. The poll, which the Schedule
// poll-schema starts, and the live deploy, which the build and the poll
// start, are short and pinned.
func Register(w worker.Registry, acts *Activities) {
	w.RegisterWorkflowWithOptions(BuildLayer, workflow.RegisterOptions{
		Name: BuildLayerName, VersioningBehavior: workflow.VersioningBehaviorPinned,
	})
	w.RegisterWorkflowWithOptions(RetireLayer, workflow.RegisterOptions{
		Name: RetireLayerName, VersioningBehavior: workflow.VersioningBehaviorPinned,
	})
	w.RegisterWorkflowWithOptions(WatchLayer, workflow.RegisterOptions{
		Name: WatchLayerName, VersioningBehavior: workflow.VersioningBehaviorAutoUpgrade,
	})
	w.RegisterWorkflowWithOptions(DeployLive, workflow.RegisterOptions{
		Name: DeployLiveName, VersioningBehavior: workflow.VersioningBehaviorPinned,
	})
	w.RegisterWorkflowWithOptions(PollSchema, workflow.RegisterOptions{
		Name: PollSchemaName, VersioningBehavior: workflow.VersioningBehaviorPinned,
	})
	w.RegisterActivity(acts)
}
