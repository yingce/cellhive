package cellcapture

import (
	"context"
	"errors"
	"fmt"
	"os"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/replica"
)

// ImageRecovery runs under the Store opening gate, before SQLite or capture is
// admitted. Replay MUST recover accepted upload-spool and predecessor follower
// evidence using the existing startup/takeover protocol. Verify checks the
// already-acquired owner/resource fence; neither callback may open this Cell.
type ImageRecovery struct {
	Replica  *replica.Manager
	Replay   func(context.Context, cell.Scope) error
	Verify   func(context.Context, cell.Scope) error
	Finalize func(context.Context, string, uint64) error
}

// Recover reconstructs a verified chain instead of trusting a local SQL txid or
// a watermark derived from bucket filenames. Proof failure preserves local
// files. Successful Replay must cover every previously accepted write before
// any local evidence is replaced. No local staged LTX is a substitute.
func (r ImageRecovery) Recover(ctx context.Context, sc cell.Scope, path string) (cell.LTXPosition, error) {
	if r.Replica == nil || r.Replay == nil || r.Verify == nil {
		return cell.LTXPosition{}, errors.New("cellcapture: recovery requires replay and fencing")
	}
	if _, err := os.Lstat(path + "-journal"); !os.IsNotExist(err) {
		return cell.LTXPosition{}, fmt.Errorf("cellcapture: preserve unknown rollback journal before verified recovery: %w", errors.Join(err, os.ErrExist))
	}
	if err := r.Verify(ctx, sc); err != nil {
		return cell.LTXPosition{}, err
	}
	if err := r.Replay(ctx, sc); err != nil {
		return cell.LTXPosition{}, fmt.Errorf("cellcapture: recover accepted evidence: %w", err)
	}
	epoch, exists, err := r.Replica.LatestEpoch(ctx, sc, 0)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	if !exists {
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			if _, err := os.Lstat(path + suffix); !os.IsNotExist(err) {
				if err != nil {
					return cell.LTXPosition{}, err
				}
				if err := r.Verify(ctx, sc); err != nil {
					return cell.LTXPosition{}, err
				}
				return cell.LTXPosition{}, fmt.Errorf("%w: %s", cellstore.ErrLocalWithoutChain, path+suffix)
			}
		}
		return cell.LTXPosition{}, r.Verify(ctx, sc)
	}
	cut, err := r.Replica.RestoreFile(ctx, sc, epoch, path, func(stage string, watermark uint64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if r.Finalize != nil {
			if err := r.Finalize(ctx, stage, watermark); err != nil {
				return err
			}
		}
		return r.Verify(ctx, sc)
	})
	if err != nil {
		return cell.LTXPosition{}, err
	}
	return cell.LTXPosition{Epoch: epoch, TXID: cut}, nil
}
