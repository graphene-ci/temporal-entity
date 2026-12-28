package entity

import (
	"strings"
	"testing"
)

func TestProgress(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		out  DescribeOut[struct{}, struct{}]
		want string
	}{
		{"nothing said", DescribeOut[struct{}, struct{}]{Phase: PhaseCreating}, "vm/x: creating"},
		{"what it waits for", DescribeOut[struct{}, struct{}]{Phase: PhaseCreating, Note: "Synced=False (no capacity)"}, "vm/x: creating, Synced=False (no capacity)"},
	} {
		if got := c.out.Progress("vm/x"); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	long := DescribeOut[struct{}, struct{}]{Phase: PhaseCreating, Note: strings.Repeat("я", 5000)}.Progress("vm/x")
	if n := len([]rune(long)); n != maxProgress+1 || !strings.HasSuffix(long, "я…") {
		t.Fatalf("a line of %d runes ending in %q", n, long[len(long)-6:])
	}
}
