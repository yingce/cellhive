package recovery

import (
	"context"
	"errors"
	"fmt"

	"cellhive/internal/nodelog"
)

// CheckFreshSession gates lease publication on an authoritative point read.
// Pending discovery would miss sealed records. Runner archives old sessions.
func CheckFreshSession(ctx context.Context, nl *nodelog.Manager, node, current string) error {
	_, _, err := nl.Get(ctx, node, current)
	if errors.Is(err, nodelog.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check session %s: %w", current, err)
	}
	return fmt.Errorf("session id %s was already used; restart with a fresh session", current)
}
