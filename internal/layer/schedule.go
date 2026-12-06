package layer

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

// PausedNote is the note the worker pauses the Schedule with when the poll
// is turned off, so it unpauses only a pause of its own, never one a
// person made.
const PausedNote = "Paused by the previews worker: PREVIEWS_POLL_INTERVAL is off."

// scheduleOptions are the Schedule's spec, action and policies.
func scheduleOptions(every time.Duration) client.ScheduleOptions {
	return client.ScheduleOptions{
		ID:   PollScheduleID,
		Spec: client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: every}}},
		Action: &client.ScheduleWorkflowAction{
			ID:        PollScheduleID,
			Workflow:  PollSchemaName,
			Args:      []any{PollInput{}},
			TaskQueue: TaskQueue,
			// A poll takes seconds, or minutes to read a new commit's
			// tarball; one stuck is cut off before the next is due.
			WorkflowExecutionTimeout: max(every, 15*time.Minute),
		},
		// A poll still running when the next is due is not doubled, and
		// polls missed while Temporal was down are not run in a burst.
		Overlap:       enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		CatchupWindow: every,
	}
}

func isNotFound(err error) bool {
	var nf *serviceerror.NotFound
	return errors.As(err, &nf)
}

// EnsureSchedule makes the Schedule poll-schema start PollSchema every
// interval, creating it or updating the one there, so deploying the
// worker is all it takes. An interval of 0 turns the poll off: the
// Schedule, if there is one, is paused. A pause a person made is kept.
func EnsureSchedule(ctx context.Context, sc client.ScheduleClient, every time.Duration) (string, error) {
	h := sc.GetHandle(ctx, PollScheduleID)
	if every <= 0 {
		d, err := h.Describe(ctx)
		if err != nil {
			if isNotFound(err) {
				return "off; no schedule", nil
			}
			return "", fmt.Errorf("describe the schedule %s: %w", PollScheduleID, err)
		}
		if d.Schedule.State != nil && d.Schedule.State.Paused {
			return "off; already paused", nil
		}
		if err := h.Pause(ctx, client.SchedulePauseOptions{Note: PausedNote}); err != nil {
			return "", fmt.Errorf("pause the schedule %s: %w", PollScheduleID, err)
		}
		return "off; paused", nil
	}
	opts := scheduleOptions(every)
	_, err := sc.Create(ctx, opts)
	if err == nil {
		return "created", nil
	}
	if !errors.Is(err, temporal.ErrScheduleAlreadyRunning) {
		return "", fmt.Errorf("create the schedule %s: %w", PollScheduleID, err)
	}
	var unpause bool
	err = h.Update(ctx, client.ScheduleUpdateOptions{DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
		s := in.Description.Schedule
		s.Spec = &opts.Spec
		s.Action = opts.Action
		s.Policy = &client.SchedulePolicies{Overlap: opts.Overlap, CatchupWindow: opts.CatchupWindow}
		unpause = s.State != nil && s.State.Paused && s.State.Note == PausedNote
		return &client.ScheduleUpdate{Schedule: &s}, nil
	}})
	if err != nil {
		return "", fmt.Errorf("update the schedule %s: %w", PollScheduleID, err)
	}
	if unpause {
		if err := h.Unpause(ctx, client.ScheduleUnpauseOptions{Note: "Unpaused by the previews worker."}); err != nil {
			return "", fmt.Errorf("unpause the schedule %s: %w", PollScheduleID, err)
		}
		return "updated; unpaused", nil
	}
	return "updated", nil
}
