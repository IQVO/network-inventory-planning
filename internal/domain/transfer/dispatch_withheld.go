package transfer

import (
	"errors"
	"fmt"
	"time"
)

// EventDispatchDemandReleased is the audit event recorded when a dispatch
// demand that was withheld at pick time is released later (ADR 0026).
const EventDispatchDemandReleased = "DispatchDemandReleased"

// ErrDispatchNotWithheld refuses a release for a transfer whose dispatch
// demand was never withheld (or has already been released).
var ErrDispatchNotWithheld = errors.New("dispatch demand is not withheld")

// DispatchWithheld reports whether the transfer reached PICKED while the
// dispatch leg was not configured, so its dispatch demand is still owed
// (ADR 0026). Always false outside PICKED.
func (t *InterWarehouseTransfer) DispatchWithheld() bool { return t.dispatchWithheld }

// WithholdDispatch records that the dispatch demand of a PICKED transfer
// could not be released. It appends no audit entry: it is called in the
// same write as MarkPicked, whose entry already records the pick.
func (t *InterWarehouseTransfer) WithholdDispatch() error {
	if t.state != StatePicked {
		return &IllegalTransitionError{ID: t.id, From: t.state, Action: "withhold dispatch"}
	}
	t.dispatchWithheld = true
	return nil
}

// ReleaseWithheldDispatch clears the withheld flag once the dispatch
// demand is released, and records it in the audit trail (a PICKED to
// PICKED entry: no state changes, the owed demand is now out).
func (t *InterWarehouseTransfer) ReleaseWithheldDispatch(now time.Time) error {
	if t.state != StatePicked {
		return &IllegalTransitionError{ID: t.id, From: t.state, Action: "release withheld dispatch"}
	}
	if !t.dispatchWithheld {
		return fmt.Errorf("%w: transfer %s", ErrDispatchNotWithheld, t.id)
	}
	t.transition(StatePicked, EventDispatchDemandReleased, "dispatch demand released after the dispatch leg was configured", now.UTC())
	t.dispatchWithheld = false
	return nil
}
