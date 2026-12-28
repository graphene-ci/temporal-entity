package entdefine

import "go.temporal.io/sdk/workflow"

type noteKey struct{}

// Say tells whoever waits for the entity what its creation waits for: the
// describe answers it until the entity is ready. Called from the init
// handler; the last word stands, an empty one takes it back. It lives in
// memory alone and issues no command, so saying more or less changes no
// history.
func Say(ctx workflow.Context, note string) {
	if said, ok := ctx.Value(noteKey{}).(*string); ok {
		*said = note
	}
}
