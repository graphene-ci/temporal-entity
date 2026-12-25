package wire

import (
	"encoding/json"
	"fmt"
	"maps"
	"sort"

	"go.temporal.io/sdk/temporal"
)

// MaxSearchAttributeBytes is Temporal's default limit on one search
// attribute's value (limit SearchAttributesSizeOfValueLimit), counted over
// its JSON. A workflow that upserts a larger one is not refused, it is
// TERMINATED by the server.
const MaxSearchAttributeBytes = 2048

// CodeLabelsTooLarge is the stable error type of labels an entity cannot
// carry.
const CodeLabelsTooLarge = "labels_too_large"

// LabelValues renders labels as sorted "k=v" keywords — the visibility
// form: EntityLabels IN ("env=prod").
func LabelValues(labels map[string]string) []string {
	out := make([]string, 0, len(labels))
	for k, v := range labels {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}

// CheckLabels refuses labels whose visibility form Temporal would not
// take. They are what a record is selected by, so they are refused as a
// whole and never cut. The error is final: the same labels are as large on
// the next attempt.
func CheckLabels(labels map[string]string) error {
	raw, err := json.Marshal(LabelValues(labels))
	if err != nil {
		return err
	}
	if len(raw) <= MaxSearchAttributeBytes {
		return nil
	}
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(
		"labels take %d bytes, the limit is %d: shorten or drop some", len(raw), MaxSearchAttributeBytes), CodeLabelsTooLarge, nil)
}

// PatchedLabels is what a label patch would make of labels: empty values
// delete keys.
func PatchedLabels(labels, patch map[string]string) map[string]string {
	out := maps.Clone(labels)
	if out == nil {
		out = map[string]string{}
	}
	for k, v := range patch {
		if v == "" {
			delete(out, k)
			continue
		}
		out[k] = v
	}
	return out
}
