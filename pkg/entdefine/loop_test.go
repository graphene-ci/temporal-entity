package entdefine

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/temporal-entity/internal/wire"
	"github.com/graphene-ci/temporal-entity/pkg/entity"
)

// The tick waits as long as the entity says, never less than the interval.
func TestReconcileIn(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		in    time.Duration
		ticks int
	}{{"the entity's own wait", 3 * time.Hour, 3}, {"never under the interval", time.Second, 10}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ticks := 0
			def := New[tSpec, tState]("sleeper",
				WithReconcileEvery[tSpec, tState](time.Hour, func(workflow.Context, *Ctx[tSpec, tState]) error { ticks++; return nil }),
				WithReconcileIn[tSpec, tState](func(workflow.Context, *Ctx[tSpec, tState]) time.Duration { return c.in }))
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			if err := def.Register(env); err != nil {
				t.Fatal(err)
			}
			env.RegisterDelayedCallback(env.CancelWorkflow, 10*time.Hour+30*time.Minute)
			env.ExecuteWorkflow("sleeper", map[string]any{"spec": tSpec{}})
			if ticks != c.ticks {
				t.Fatalf("%d ticks in ten hours and a half, want %d", ticks, c.ticks)
			}
		})
	}
}

type (
	cmdA struct{}
	cmdB struct{}
	cmdC struct{}
)

func (cmdA) Name() entity.CommandName { return "a" }
func (cmdA) Result() tRes             { return tRes{} }
func (cmdB) Name() entity.CommandName { return "b" }
func (cmdB) Result() tRes             { return tRes{} }
func (cmdC) Name() entity.CommandName { return "c" }
func (cmdC) Result() tRes             { return tRes{} }

// Commands that arrive before the handlers do run in one order every time:
// a replay goes through the same registration again.
func TestCommandsBeforeTheHandlersKeepTheirOrder(t *testing.T) {
	t.Parallel()
	run := func() []string {
		var order []string
		def := New[tSpec, tState]("early")
		Handle(def, func(workflow.Context, *Ctx[tSpec, tState], cmdA) (tRes, error) {
			order = append(order, "a")
			return tRes{}, nil
		})
		Handle(def, func(workflow.Context, *Ctx[tSpec, tState], cmdB) (tRes, error) {
			order = append(order, "b")
			return tRes{}, nil
		})
		Handle(def, func(workflow.Context, *Ctx[tSpec, tState], cmdC) (tRes, error) {
			order = append(order, "c")
			return tRes{}, nil
		})
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		if err := def.Register(env); err != nil {
			t.Fatal(err)
		}
		env.RegisterDelayedCallback(func() {
			for _, name := range []string{"c", "a", "b"} {
				env.UpdateWorkflow(name, name, &testsuite.TestUpdateCallback{OnReject: func(err error) { t.Error(err) }},
					wire.UpdateArgs{RequestID: entity.RequestID(name), Payload: json.RawMessage(`{}`)})
			}
		}, 0)
		env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
		env.ExecuteWorkflow("early", map[string]any{"spec": tSpec{}})
		return order
	}
	first := run()
	if len(first) != 3 {
		t.Fatalf("ran %v", first)
	}
	for range 30 {
		if again := run(); !slices.Equal(first, again) {
			t.Fatalf("one run went %v, another %v", first, again)
		}
	}
}

// What the creation says is in the describe while it goes on, and gone
// once the entity is ready.
func TestSayIsHeardWhileCreating(t *testing.T) {
	t.Parallel()
	def := New[tSpec, tState]("talker", WithInit[tSpec, tState](func(ctx workflow.Context, _ tSpec) (tState, error) {
		Say(ctx, "waiting for the cloud")
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return tState{}, err
		}
		Say(ctx, "no capacity")
		return tState{}, workflow.Sleep(ctx, time.Hour)
	}))
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	if err := def.Register(env); err != nil {
		t.Fatal(err)
	}
	for at, want := range map[time.Duration]string{30 * time.Minute: "waiting for the cloud", 90 * time.Minute: "no capacity", 3 * time.Hour: ""} {
		env.RegisterDelayedCallback(func() {
			val, err := env.QueryWorkflow(wire.DescribeQueryName)
			if err != nil {
				t.Error(err)
				return
			}
			var out entity.DescribeOut[tSpec, tState]
			if err := val.Get(&out); err != nil || out.Note != want {
				t.Errorf("after %s: note %q (%v), want %q", at, out.Note, err, want)
			}
		}, at)
	}
	env.RegisterDelayedCallback(env.CancelWorkflow, 4*time.Hour)
	env.ExecuteWorkflow("talker", map[string]any{"spec": tSpec{}})
}
