package entclient

import (
	"context"
	"errors"
	"fmt"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/graphene-ci/temporal-entity/internal/wire"
)

// CodeEndedUnread is the stable error type of an entity whose workflow was
// ended before it completed a single task: it never came to be, and no
// query will ever answer for it.
const CodeEndedUnread = "entity_ended"

// CodeLabelsTooLarge is the stable error type of labels refused because
// Temporal would terminate the entity over their size.
const CodeLabelsTooLarge = wire.CodeLabelsTooLarge

// endedUnread turns the query's failure on such an entity into WHY it
// ended. Temporal says only "closed before WorkflowTaskStarted" there, and
// a caller that retries starts the same doomed entity again and again
// while the reason sits in the last event of a history nobody opens. The
// error is final. Any other failure is returned as it is.
func endedUnread(ctx context.Context, c client.Client, workflowID string, cause error) error {
	var notReady *serviceerror.WorkflowNotReady
	if !errors.As(cause, &notReady) {
		return cause
	}
	it := c.GetWorkflowHistory(ctx, workflowID, "", false, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !it.HasNext() {
		return cause
	}
	last, err := it.Next()
	if err != nil {
		return cause
	}
	var how string
	switch {
	case last.GetWorkflowExecutionTerminatedEventAttributes() != nil:
		how = "terminated: " + last.GetWorkflowExecutionTerminatedEventAttributes().GetReason()
	case last.GetWorkflowExecutionTimedOutEventAttributes() != nil:
		how = "timed out"
	default:
		return cause // still to take its first task
	}
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf("%s ended before it began, %s", workflowID, how), CodeEndedUnread, cause)
}
