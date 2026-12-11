// Package layer holds the workflows that build and retire a persistence
// layer (Preview_Environments, workflows-build-and-retire-a-persistence-
// layer) and their activities.
//
// A persistence layer is one Onyx schema revision's shared data: an app of
// kind onyx-root on marina (CloudNativePG and Valkey), and three apps of
// kind onyx-data that join it, <layer>-rustfs, <layer>-opensearch and
// <layer>-background. Previews (kind onyx-app) join a layer with fly
// itself. The workflows also keep one live Onyx app on each layer,
// <layer>-live (kind onyx-live), at the head of the fork's default branch.
// Every call is made as the creator client previews-worker.
package layer

import (
	"fmt"
	"regexp"
)

// TaskQueue is the queue the worker polls.
const TaskQueue = "previews"

// The kinds the workflows create, by the AppKind names holos-run/distro
// gives them, which machines-api takes at a create and answers in an app's
// set. A layer whose kind has another name is not a layer to the workflows,
// so a rename there and here goes out together.
const (
	KindLayer    = "onyx-root"
	KindLayerApp = "onyx-data"
	// KindLive is the live app's kind: an onyx-app the client creates,
	// since machines-api lets a kind be created by people or by the
	// clients its AppKind names, never both, and people make onyx-app.
	KindLive = "onyx-live"
)

// LayerApp is one of a layer's own apps: its name's suffix, and how fly
// deploys it from the fork.
type LayerApp struct {
	Suffix string
	// Image is the fork image that takes the place of the compose service
	// that builds (package images).
	Image string
	// Dir and Config are where fly runs and with which toml, as the fork's
	// deployment/fly/README.md deploys them by hand.
	Dir    string
	Config string
}

// LayerApps are the layer's apps in the order they are deployed: RustFS
// and OpenSearch first, since the background's setup uses both.
var LayerApps = []LayerApp{
	{Suffix: "rustfs", Image: "onyx-layer-rustfs-nginx", Dir: "deployment/fly/layer-rustfs"},
	{Suffix: "opensearch", Image: "onyx-layer-opensearch-nginx", Dir: "deployment/fly/layer-opensearch"},
	{Suffix: "background", Image: "onyx-backend", Dir: "backend", Config: "../deployment/fly/fly.layer-background.toml"},
}

// Background is the suffix of the app that runs the layer's setup.
const Background = "background"

// Live is the suffix of the layer's live app, <layer>-live: Onyx at the
// head of the fork's default branch, deployed as a preview is, from the
// fork's fly.preview.toml with the backend image of its commit.
const Live = "live"

// LiveApp is how fly deploys the live app from the fork.
var LiveApp = LayerApp{Suffix: Live, Image: "onyx-backend", Dir: "backend", Config: "../deployment/fly/fly.preview.toml"}

// The background's log lines the build waits for, written by the fork's
// backend/onyx/holos_layer_setup.py and holos_layer_watch.py. Each is
// matched as a prefix of a line.
const (
	LineSetupDone   = "The persistence layer's setup is done."
	LineProviderSet = "The layer's LLM provider is set:"
	LineConnector   = "The layer's web connector is set:"
	LineIndexed     = "The layer's docs are indexed:"
	LineIndexFailed = "The layer's docs failed to index:"
)

var (
	revisionRE = regexp.MustCompile(`^[0-9a-f]{12}$`)
	commitRE   = regexp.MustCompile(`^[0-9a-f]{40}$`)
	nameRE     = regexp.MustCompile(`^[a-z][a-z0-9-]{2,28}[a-z0-9]$`)
)

// Name is the layer's name for an alembic revision, onyx-<first four hex
// digits>, such as onyx-6fb7 for 6fb778103ec0. It is also the prefix of the
// names of the layer's apps, which fly apps list shows.
func Name(schema string) string { return "onyx-" + schema[:4] }

// AppName is the name of the layer's app with suffix.
func AppName(layer, suffix string) string { return layer + "-" + suffix }

// BuildInput starts BuildLayer.
type BuildInput struct {
	// Schema is the alembic revision the layer holds, the head of the
	// fork's backend/alembic/versions/ at Commit.
	Schema string `json:"schema"`
	// Commit is the fork's full commit SHA whose images and deploy files
	// the layer's apps run.
	Commit string `json:"commit"`
	// Name overrides Name(Schema).
	Name string `json:"name,omitempty"`
}

// Layer is the layer's name.
func (in BuildInput) Layer() string {
	if in.Name != "" {
		return in.Name
	}
	return Name(in.Schema)
}

// Validate refuses an input the workflow cannot build.
func (in BuildInput) Validate() error {
	if !revisionRE.MatchString(in.Schema) {
		return fmt.Errorf("schema %q is not an alembic revision of 12 hex digits", in.Schema)
	}
	if !commitRE.MatchString(in.Commit) {
		return fmt.Errorf("commit %q is not a full commit SHA of 40 hex digits", in.Commit)
	}
	if in.Name != "" && !nameRE.MatchString(in.Name) {
		return fmt.Errorf("layer name %q must be 4 to 30 lowercase letters, digits and dashes", in.Name)
	}
	return nil
}

// BuildWorkflowID is the ID a layer's build runs under, so a second start
// for the same layer finds the first.
func BuildWorkflowID(layer string) string { return "build-" + layer }

// RetireWorkflowID is the ID a layer's retire runs under.
func RetireWorkflowID(layer string) string { return "retire-" + layer }

// DeployLiveWorkflowID is the ID a layer's live deploy runs under, so a
// second start for the same layer attaches to the first, and the poll
// finds the commit the last one deployed in its memo.
func DeployLiveWorkflowID(layer string) string { return "deploy-live-" + layer }

// DeployLiveInput starts DeployLive.
type DeployLiveInput struct {
	// Layer is the ready layer the live app joins.
	Layer string `json:"layer"`
	// Commit is the fork's full commit SHA whose backend image and deploy
	// files the live app runs.
	Commit string `json:"commit"`
}

// Validate refuses an input the workflow cannot deploy.
func (in DeployLiveInput) Validate() error {
	if !nameRE.MatchString(in.Layer) {
		return fmt.Errorf("layer name %q must be 4 to 30 lowercase letters, digits and dashes", in.Layer)
	}
	if !commitRE.MatchString(in.Commit) {
		return fmt.Errorf("commit %q is not a full commit SHA of 40 hex digits", in.Commit)
	}
	return nil
}

// WatchWorkflowID is the ID of the layer's watch, which retires it once
// it is not the newest and its last preview is gone.
func WatchWorkflowID(layer string) string { return "watch-" + layer }
