package wire

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
)

func TestCheckLabels(t *testing.T) {
	t.Parallel()
	// ["k=<v>"] is the value and six bytes around it.
	for _, c := range []struct {
		name  string
		size  int
		fails bool
	}{{"at the limit", MaxSearchAttributeBytes - 6, false}, {"one over", MaxSearchAttributeBytes - 5, true}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			err := CheckLabels(map[string]string{"k": strings.Repeat("v", c.size)})
			var app *temporal.ApplicationError
			if (err != nil) != c.fails || c.fails && (!errors.As(err, &app) || !app.NonRetryable() || app.Type() != CodeLabelsTooLarge) {
				t.Fatalf("err = %v, want fails=%v", err, c.fails)
			}
		})
	}
	if err := CheckLabels(nil); err != nil {
		t.Fatal(err)
	}
}

func TestPatchedLabels(t *testing.T) {
	t.Parallel()
	was := map[string]string{"a": "1", "b": "2"}
	if got := PatchedLabels(was, map[string]string{"a": "", "c": "3"}); !reflect.DeepEqual(got, map[string]string{"b": "2", "c": "3"}) {
		t.Fatalf("got %v", got)
	}
	if len(was) != 2 {
		t.Fatal("the labels themselves were changed")
	}
	if got := PatchedLabels(nil, map[string]string{"a": "1"}); got["a"] != "1" {
		t.Fatalf("got %v", got)
	}
}
