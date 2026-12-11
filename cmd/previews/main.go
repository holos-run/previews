// Command previews starts the layer workflows by hand (interview Q19):
//
//	previews build-layer --schema <revision> --commit <sha> [--name <layer>] [--wait]
//	previews retire-layer <layer> [--wait]
//	previews deploy-live --layer <layer> --commit <sha> [--wait]
//	previews poll-schema [--wait]
//
// deploy-live deploys the layer's live app, <layer>-live, at a commit; the
// build and the poll do it themselves. poll-schema runs the Schedule
// poll-schema's poll once, now: it builds a layer for the alembic head of
// the fork's default branch if there is none, and deploys the head's ready
// layer's live app at the head if it runs another commit.
//
// It dials Temporal as the person running it, with a token from a command,
// such as the docs' tok function (holos-run/distro docs/temporal.md):
//
//	export TEMPORAL_ADDRESS=temporal-grpc.shipyard.bank.internal:443
//	export TEMPORAL_NAMESPACE=previews
//	export TEMPORAL_TLS_SERVER_CA_CERT_PATH=$HOME/shipyard-root-ca.pem
//	export PREVIEWS_TOKEN_COMMAND='kubectl oidc-login get-token ... | jq -r .status.token'
//
// The caller needs write on the namespace previews: an owner or editor of
// the claim. It prints the workflow's ID and run, and with --wait its
// result.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"github.com/holos-run/previews/internal/layer"
	"github.com/holos-run/previews/internal/temporalx"
)

const usage = `usage:
  previews build-layer --schema <revision> --commit <sha> [--name <layer>] [--wait]
  previews retire-layer <layer> [--wait]
  previews deploy-live --layer <layer> --commit <sha> [--wait]
  previews poll-schema [--wait]
`

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "previews:", err)
		os.Exit(1)
	}
}

// starter is the part of the Temporal client the commands use.
type starter interface {
	ExecuteWorkflow(ctx context.Context, opts client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
}

var dial = func() (starter, func(), error) {
	c, err := temporalx.Dial(temporalx.Options{
		Address:   cmp.Or(os.Getenv("TEMPORAL_ADDRESS"), "temporal-grpc.shipyard.bank.internal:443"),
		Namespace: cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "previews"),
		CAFile:    os.Getenv("TEMPORAL_TLS_SERVER_CA_CERT_PATH"),
		Token:     tokenCommand(os.Getenv("PREVIEWS_TOKEN_COMMAND")),
	})
	if err != nil {
		return nil, nil, err
	}
	return c, c.Close, nil
}

// tokenCommand runs cmd through sh for every call and returns its output,
// or no credentials when cmd is empty.
func tokenCommand(cmd string) func(context.Context) (string, error) {
	if cmd == "" {
		return nil
	}
	return func(ctx context.Context) (string, error) {
		out, err := exec.CommandContext(ctx, "sh", "-c", cmd).Output()
		if err != nil {
			return "", fmt.Errorf("PREVIEWS_TOKEN_COMMAND: %w", err)
		}
		return strings.TrimSpace(string(out)), nil
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "build-layer":
		fs := flag.NewFlagSet("build-layer", flag.ContinueOnError)
		var in layer.BuildInput
		fs.StringVar(&in.Schema, "schema", "", "the alembic revision the layer holds, 12 hex digits")
		fs.StringVar(&in.Commit, "commit", "", "the fork's full commit SHA to deploy")
		fs.StringVar(&in.Name, "name", "", "the layer's name (default onyx-<first 4 of the revision>)")
		wait := fs.Bool("wait", false, "wait for the build and print its result")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if err := in.Validate(); err != nil {
			return err
		}
		// The memo the poll's builds carry, so a later poll knows the commit
		// a failed build was for.
		memo := map[string]any{layer.MemoCommit: in.Commit, layer.MemoSchema: in.Schema}
		return start(ctx, out, layer.BuildWorkflowID(in.Layer()), layer.BuildLayerName, in, memo, *wait, &layer.BuildResult{})
	case "retire-layer":
		fs := flag.NewFlagSet("retire-layer", flag.ContinueOnError)
		wait := fs.Bool("wait", false, "wait for the retire and print its result")
		// The layer may come before or after the flags.
		rest := args[1:]
		var name string
		if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
			name, rest = rest[0], rest[1:]
		}
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if name == "" && fs.NArg() == 1 {
			name = fs.Arg(0)
		}
		if name == "" {
			return errors.New(usage)
		}
		return start(ctx, out, layer.RetireWorkflowID(name), layer.RetireLayerName, layer.RetireInput{Layer: name}, nil, *wait, &layer.RetireResult{})
	case "deploy-live":
		fs := flag.NewFlagSet("deploy-live", flag.ContinueOnError)
		var in layer.DeployLiveInput
		fs.StringVar(&in.Layer, "layer", "", "the ready layer the live app joins, such as onyx-6fb7")
		fs.StringVar(&in.Commit, "commit", "", "the fork's full commit SHA to deploy")
		wait := fs.Bool("wait", false, "wait for the deploy and print its result")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if err := in.Validate(); err != nil {
			return err
		}
		// A start attaches to a running deploy of the layer, which must be
		// for the same commit: one for another commit is refused, not
		// joined.
		id := layer.DeployLiveWorkflowID(in.Layer)
		if err := refuseOtherCommit(ctx, id, in.Commit); err != nil {
			return err
		}
		// The memo the poll reads the live app's commit from.
		memo := map[string]any{layer.MemoCommit: in.Commit}
		return start(ctx, out, id, layer.DeployLiveName, in, memo, *wait, &layer.DeployLiveResult{})
	case "poll-schema":
		fs := flag.NewFlagSet("poll-schema", flag.ContinueOnError)
		wait := fs.Bool("wait", false, "wait for the poll and print its result")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 {
			return errors.New(usage)
		}
		return start(ctx, out, layer.PollScheduleID+"-now", layer.PollSchemaName, layer.PollInput{}, nil, *wait, &layer.PollResult{})
	default:
		return errors.New(usage)
	}
}

// refuseOtherCommit refuses a start of id for commit while a run of id
// runs for another commit, which the start would attach to.
func refuseOtherCommit(ctx context.Context, id, commit string) error {
	c, closeFn, err := dial()
	if err != nil {
		return err
	}
	defer closeFn()
	resp, err := c.DescribeWorkflowExecution(ctx, id, "")
	var nf *serviceerror.NotFound
	if errors.As(err, &nf) {
		return nil
	}
	if err != nil {
		return err
	}
	info := resp.GetWorkflowExecutionInfo()
	if info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return nil
	}
	var running string
	if p, ok := info.GetMemo().GetFields()[layer.MemoCommit]; ok {
		_ = converter.GetDefaultDataConverter().FromPayload(p, &running)
	}
	if running != commit {
		if running == "" {
			running = "a commit not in its memo"
		}
		return fmt.Errorf("%s is running for %s, not %s: wait for it to finish, or cancel it, then deploy %s", id, running, commit, commit)
	}
	return nil
}

func start(ctx context.Context, out io.Writer, id, wf string, in any, memo map[string]any, wait bool, result any) error {
	c, closeFn, err := dial()
	if err != nil {
		return err
	}
	defer closeFn()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        id,
		TaskQueue: layer.TaskQueue,
		// A second start of a running build or retire attaches to it; a
		// finished one may run again.
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		Memo:                     memo,
	}, wf, in)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s %s run %s\n", wf, run.GetID(), run.GetRunID())
	if !wait {
		return nil
	}
	if err := run.Get(ctx, result); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(result, "", "  ")
	fmt.Fprintln(out, string(b))
	return nil
}
