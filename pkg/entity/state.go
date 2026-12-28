package entity

// Phase is the lifecycle phase of an entity, per the Entity Lifecycle
// Pattern: creation -> ready -> (deleting -> deleted | delete_failed).
type Phase string

// Lifecycle phases.
const (
	PhaseCreating     Phase = "creating"
	PhaseReady        Phase = "ready"
	PhaseDeleting     Phase = "deleting"
	PhaseDeleted      Phase = "deleted"
	PhaseDeleteFailed Phase = "delete_failed"
	PhaseCreateFailed Phase = "create_failed"
)

// Snapshot is a read-only, by-value view of the entity handed to query
// handlers and command validators. Both MUST be pure: a query or validator
// that mutates state is a replay-determinism bug, so they never see the
// live state — only this copy.
type Snapshot[Spec, State any] struct {
	Phase             Phase
	Spec              Spec
	State             State
	Labels            map[string]string
	PendingCommands   int
	MarkedForDeletion bool
}

// DescribeOut is the answer to the built-in "describe" query: current
// status plus pending work, queryable at any time without blocking.
type DescribeOut[Spec, State any] struct {
	Phase             Phase             `json:"phase"`
	Spec              Spec              `json:"spec"`
	State             State             `json:"state"`
	Labels            map[string]string `json:"labels,omitempty"`
	PendingCommands   int               `json:"pendingCommands"`
	MarkedForDeletion bool              `json:"markedForDeletion"`
	RunID             string            `json:"runId"`
	// Note is what the kind last said about a creation under way
	// (entdefine.Say): what it waits for. Empty once the entity is ready.
	Note string `json:"note,omitempty"`
}

// maxProgress bounds a progress line: a cloud's refusal may run to pages,
// and its beginning tells what it is.
const maxProgress = 1000

// Progress is one line for whoever waits for the entity: which one, its
// phase, and what it said last.
func (d DescribeOut[Spec, State]) Progress(ref string) string {
	line := ref + ": " + string(d.Phase)
	if d.Note != "" {
		line += ", " + d.Note
	}
	if runes := []rune(line); len(runes) > maxProgress {
		line = string(runes[:maxProgress]) + "…"
	}
	return line
}

// Wire names of the entity protocol: the lifecycle signal and the
// describe query every entity serves. Exported so that OPERATORS — a
// control plane driving entities it did not define in Go — can address
// any entity generically; typed access still goes through entclient.
const (
	// DeleteSignalName marks an entity for deletion: drain, finalize,
	// complete.
	DeleteSignalName = "entity-delete"
	// DescribeQueryName answers DescribeOut at any time, even after the
	// workflow closed.
	DescribeQueryName = "describe"
	// SetLabelsCommandName is the built-in label-patch command every
	// entity serves: payload is map[string]string, empty values delete.
	SetLabelsCommandName = "entity-set-labels"
	// NoteSignalName carries a domain event into the entity's history —
	// a MILESTONE, not a log line: every note is a history event and
	// costs Continue-as-New budget. Streams belong in telemetry.
	NoteSignalName = "entity-note"
)
