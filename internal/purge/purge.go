// Package purge performs the data-side cleanup of a deleted namespace/worker:
// the local cell handles on this node plus the bucket prefixes that hold them.
// It is idempotent and resumable so the control-plane purge loop can retry it
// across nodes and across process restarts (ADR-142).
package purge

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/objectstore"
)

// LocalCells is the subset of cellstore.Store the purger needs.
type LocalCells interface {
	// DeleteNamespace drains and drops every local cell of a namespace.
	DeleteNamespace(ctx context.Context, ns string) error
	// ForgetPrefix drains and drops every local cell whose scope has the prefix.
	ForgetPrefix(ctx context.Context, prefix string) (int, error)
}

// Purger cleans the data side of one purge job.
type Purger struct {
	Bucket bucket.Bucket
	Cells  LocalCells
	// MaxDeletes bounds deletions per pass across all targets, so a huge
	// namespace cannot block a single tick; Run returns done=false and the loop
	// retries until it drains.
	MaxDeletes int
	// BeforeDeleteAssets persists exact token tombstones for this already-listed
	// page. Returning an error prevents any asset deletion in that page.
	BeforeDeleteAssets func(context.Context, []string) error
	RetireCron         func(context.Context, cell.Scope, uint64) error
}

func (p *Purger) budget() int {
	if p.MaxDeletes <= 0 {
		return 500
	}
	return p.MaxDeletes
}

// target is one bucket directory plus an optional key filter. Filters exist
// because a DO scope is "<ns>/__do__/<worker>~<class>~shard<N>" (ADR-083/135):
// the worker boundary is inside a path segment, and not every bucket backend can
// list by a partial segment (the filesystem bucket needs a real directory).
type target struct {
	dir           string
	match         func(string) bool
	cronNamespace string
}

// Run cleans the data for (ns, worker). worker=="" is an app-level delete (every
// resource plus DO storage); otherwise only the worker's DO storage and its
// assets are removed — KV/D1/R2/Queue resources outlive a worker, like CF.
//
// done=false means at least one target still has objects; the caller keeps the
// purge job pending and retries. Errors are returned for the caller to record.
func (p *Purger) Run(ctx context.Context, ns, worker string) (bool, error) {
	if ns == "" || strings.ContainsAny(ns, "/\\") {
		return false, fmt.Errorf("purge: invalid namespace %q", ns)
	}
	if worker == "" {
		if p.Cells != nil {
			if err := p.Cells.DeleteNamespace(ctx, ns); err != nil {
				return false, err
			}
		}
		return p.delete(ctx, []target{
			{dir: "cells/" + ns + "/", cronNamespace: ns, match: func(key string) bool {
				// Small resource fences and monotonic owner generations must
				// outlive app metadata: offline writers/recovery can finish after
				// this payload purge, and the durable retirement sweeper still
				// needs these guards to reject/remove their old epochs.
				return !strings.HasSuffix(key, "/owner-gen") && !strings.HasSuffix(key, "/own.json")
			}},
			{dir: "assets/" + ns + "/"},
		})
	}
	if strings.ContainsAny(worker, "/\\") {
		return false, fmt.Errorf("purge: invalid worker %q", worker)
	}
	if p.Cells != nil {
		if _, err := p.Cells.ForgetPrefix(ctx, ns+"/__do__/"+worker+"~"); err != nil {
			return false, err
		}
	}
	return p.delete(ctx, []target{
		{
			dir: "cells/" + ns + "/__do__/",
			match: func(key string) bool {
				rel := strings.TrimPrefix(key, "cells/"+ns+"/__do__/")
				return strings.HasPrefix(rel, worker+"~") && !strings.HasSuffix(key, "/owner-gen") && !strings.HasSuffix(key, "/own.json")
			},
		},
		{dir: "assets/" + ns + "/" + worker + "/"},
	})
}

// delete removes matching objects from the targets, at most budget() per call.
// done=false means work remains.
func (p *Purger) delete(ctx context.Context, targets []target) (bool, error) {
	if p.Bucket == nil {
		return true, nil
	}
	budget := p.budget()
	for _, tg := range targets {
		st := p.store(tg.dir)
		if st == nil {
			return false, fmt.Errorf("purge: no owner for prefix %q", tg.dir)
		}
		// Walk the prefix in cursor pages so a huge namespace is not materialised
		// (ADR-169). Deletes are monotonic, so the next page's exclusive cursor
		// stays valid even as earlier keys disappear.
		after := ""
		retired := make(map[cell.Scope]uint64)
		for {
			items, next, err := st.ListPage(ctx, tg.dir, after, 1000)
			if err != nil {
				return false, err
			}
			if tg.cronNamespace != "" && p.RetireCron != nil {
				if err := p.retireCronPage(ctx, tg.cronNamespace, items, retired); err != nil {
					return false, err
				}
			}
			if strings.HasPrefix(tg.dir, "assets/") && len(items) > 0 && p.BeforeDeleteAssets != nil {
				keys := make([]string, 0, len(items))
				for _, it := range items {
					keys = append(keys, it.Key)
				}
				if err := p.BeforeDeleteAssets(ctx, keys); err != nil {
					return false, err
				}
			}
			for _, it := range items {
				if tg.match != nil && !tg.match(it.Key) {
					continue
				}
				if budget <= 0 {
					return false, nil
				}
				if err := st.Delete(ctx, it.Key); err != nil {
					return false, err
				}
				budget--
			}
			if next == "" {
				break
			}
			if next == after {
				return false, fmt.Errorf("purge: cursor did not advance at %q", after)
			}
			// A provider authority page can collapse to zero logical items
			// (tombstoned/duplicate windows) while a physical cursor remains.
			// Only next=="" means the prefix is exhausted.
			after = next
		}
	}
	// Every target was walked to the end within budget.
	return true, nil
}

// Bind each listed Cron scope to a durable epoch floor before deleting any
// payload in the page. Owner records also identify scopes whose ACKed writes
// were never uploaded to the bucket.
func (p *Purger) retireCronPage(ctx context.Context, ns string, items []bucket.ObjectInfo, retired map[cell.Scope]uint64) error {
	prefix := "cells/" + ns + "/" + cell.CronClass + "/"
	page := make(map[cell.Scope]uint64)
	for _, item := range items {
		if !strings.HasPrefix(item.Key, prefix) {
			continue
		}
		id, tail, ok := strings.Cut(strings.TrimPrefix(item.Key, prefix), "/")
		if !ok {
			continue
		}
		sc := cell.Scope{Namespace: ns, Class: cell.CronClass, ID: id}
		switch {
		case tail == "own.json" || tail == "owner-gen":
			page[sc] = max(page[sc], retired[sc])
		case strings.HasPrefix(tail, "ltx/e"):
			epoch, _, _ := strings.Cut(strings.TrimPrefix(tail, "ltx/e"), "/")
			n, err := strconv.ParseUint(epoch, 10, 64)
			if err != nil || n == 0 {
				return fmt.Errorf("purge: invalid Cron epoch in %q", item.Key)
			}
			page[sc] = max(page[sc], n)
		}
	}
	for sc, epoch := range page {
		if floor, ok := retired[sc]; ok && floor >= epoch {
			continue
		}
		if err := p.RetireCron(ctx, sc, epoch); err != nil {
			return err
		}
		retired[sc] = epoch
	}
	return nil
}

// store opens the reserved prefix with its owner (objectstore enforces the
// registry, so only the matching owner can write/delete).
func (p *Purger) store(raw string) *objectstore.Objects {
	switch {
	case strings.HasPrefix(raw, objectstore.PrefixCells):
		return objectstore.NewOwned(p.Bucket, objectstore.PrefixCells, objectstore.OwnerReplica)
	case strings.HasPrefix(raw, objectstore.PrefixAssets):
		return objectstore.NewOwned(p.Bucket, objectstore.PrefixAssets, objectstore.OwnerArtifacts)
	default:
		return nil
	}
}
