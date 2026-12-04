package pitr

import (
	"context"
	"errors"
	"strings"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/objectstore"
	"cellhive/internal/owner"
)

// Authority binds the expected online owner to the archive operation. For DO
// it is the shard owner even though the archive contains only one instance.
type Authority struct {
	Manager *owner.Manager
	Scope   cell.Scope
	Owner   cell.Owner
}

func (f Authority) writer() Writer {
	session := f.Owner.Node + "/" + f.Owner.Session
	if f.Scope.Class == "__do__" {
		session = f.Scope.String() + "\x00" + f.Owner.Node + "\x00" + f.Owner.Session
	}
	return Writer{Epoch: f.Owner.Epoch, Session: session}
}

func (f Authority) validate(scope cell.Scope) error {
	if f.Manager == nil || f.Owner.Node == "" || f.Owner.Session == "" || f.Owner.Epoch == 0 {
		return errors.New("pitr: invalid writer authority")
	}
	if scope.Class == "__d1__" && scope == f.Scope ||
		scope.Class != "__d1__" && f.Scope.Class == "__do__" && scope.Namespace == f.Scope.Namespace {
		return f.Scope.Validate()
	}
	return errors.New("pitr: invalid owner scope for archive")
}

func (f Authority) Verify(ctx context.Context, scope cell.Scope) error {
	if err := f.validate(scope); err != nil {
		return err
	}
	return f.Manager.AuthorizePITR(ctx, f.Scope, f.Owner, nil)
}

func (a *Archive) project(ctx context.Context, receipt cell.PITRPublication) error {
	if receipt.Archive == "" {
		return nil
	}
	if !validDigest(receipt.Archive) || !validDigest(receipt.Bookmark) || receipt.Epoch == 0 || receipt.Session == "" {
		return errors.New("pitr: invalid owner publication")
	}
	dir := objectstore.PrefixPITR + receipt.Archive + "/"
	next := head{Writer: Writer{Epoch: receipt.Epoch, Session: receipt.Session}, Latest: receipt.Bookmark}
	current, version, err := a.readHead(ctx, dir)
	if err != nil || current == next {
		return err
	}
	if version != receipt.Expected {
		return bucket.ErrPrecondition
	}
	_, err = a.writeHead(ctx, dir, next, version)
	if errors.Is(err, bucket.ErrPrecondition) {
		current, _, rerr := a.readHead(ctx, dir)
		if rerr == nil && current == next {
			return nil
		}
	}
	return err
}

func (a *Archive) replay(ctx context.Context, f Authority) error {
	return f.Manager.AuthorizePITR(ctx, f.Scope, f.Owner, func(receipt cell.PITRPublication) (cell.PITRPublication, error) {
		return cell.PITRPublication{}, a.project(ctx, receipt)
	})
}

// PublishOwned authorizes a staged cut with the online owner's CAS before
// projecting the new archive head. A successor can replay a committed cut
// using the receipt preserved by handoff.
func (a *Archive) PublishOwned(ctx context.Context, scope cell.Scope, f Authority, raws [][]byte, cutTime time.Time) (Point, error) {
	if err := f.validate(scope); err != nil {
		return Point{}, err
	}
	if err := a.replay(ctx, f); err != nil {
		return Point{}, err
	}
	return a.publishCut(ctx, scope, f, raws, cutTime)
}

func (a *Archive) publishCut(ctx context.Context, scope cell.Scope, f Authority, raws [][]byte, cutTime time.Time) (Point, error) {
	return a.publish(ctx, scope, f.writer(), raws, cutTime, func(ctx context.Context, dir, expected string, next head) error {
		var receipt cell.PITRPublication
		err := f.Manager.AuthorizePITR(ctx, f.Scope, f.Owner, func(previous cell.PITRPublication) (cell.PITRPublication, error) {
			if err := a.project(ctx, previous); err != nil {
				return receipt, err
			}
			current, version, err := a.readHead(ctx, dir)
			if err != nil {
				return receipt, err
			}
			if version != expected {
				return receipt, bucket.ErrPrecondition
			}
			if current != next {
				receipt = cell.PITRPublication{
					Archive:  strings.TrimSuffix(strings.TrimPrefix(dir, objectstore.PrefixPITR), "/"),
					Expected: expected, Bookmark: next.Latest, Epoch: next.Epoch, Session: next.Session,
				}
			}
			return receipt, nil
		})
		if err != nil {
			return err
		}
		return a.project(ctx, receipt)
	})
}
