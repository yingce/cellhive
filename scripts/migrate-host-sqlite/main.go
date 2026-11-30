// Run through scripts/migrate-host-sqlite.sh. No service is started.
package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"syscall"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/config"
	"cellhive/internal/control"
	"cellhive/internal/coordination"
	"cellhive/internal/objectstore"
	"cellhive/internal/replica"
	"cellhive/internal/server"
	"cellhive/internal/vectorize"
)

type entry struct {
	Generation                           string
	Scope                                string
	Epoch, Cut, Floor, RetiredBelow      uint64
	Deleted                              bool
	SourceHash, TargetHash, SnapshotHash string
}
type manifest struct {
	Version   int
	Source    string
	Authority string
	Entries   []entry
}

func digest(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	_, err = io.Copy(h, f)
	return fmt.Sprintf("%x", h.Sum(nil)), err
}

// Replica planners intentionally ignore unknown filenames. During migration, fail
// closed instead of interpreting an unknown historical layout as an empty tail.
var canonicalLTX = regexp.MustCompile(`^e[1-9][0-9]*/000[01239]/[0-9a-f]{16}-[0-9a-f]{16}\.ltx$`)

func inventory(ctx context.Context, b bucket.Bucket) ([]string, error) {
	objs := objectstore.NewOwned(b, objectstore.PrefixCells, objectstore.OwnerReplica)
	keys, err := objs.List(ctx)
	if err != nil {
		return nil, err
	}
	scopes := map[string]bool{}
	for _, key := range keys {
		parts := strings.Split(key, "/")
		if len(parts) < 5 || parts[4] != "ltx" {
			continue
		}
		relative := strings.Join(parts[5:], "/")
		if relative != "retired.json" && !canonicalLTX.MatchString(relative) {
			return nil, fmt.Errorf("unsupported replica object %q", key)
		}
		scope := strings.Join(parts[1:4], "/")
		if _, err := cell.ParseScope(scope); err != nil {
			return nil, err
		}
		scopes[scope] = true
	}
	if !scopes[control.Scope().String()] {
		return nil, errors.New("platform control replica missing")
	}
	var result []string
	for s := range scopes {
		result = append(result, s)
	}
	sort.Strings(result)
	return result, nil
}

// Load only bucket-confirmed data after the old cluster has drained its acknowledged tails.
func image(ctx context.Context, rep *replica.Manager, scope cell.Scope, path string) (entry, error) {
	e := entry{Scope: scope.String()}
	retired, err := rep.RetiredBelow(ctx, scope)
	if err != nil {
		return e, err
	}
	e.RetiredBelow = retired
	generation, deleted, floor, err := rep.ResourceSnapshot(ctx, scope)
	if err != nil {
		return e, err
	}
	epoch, found, err := rep.LatestEpoch(ctx, scope, 0)
	if err != nil {
		return e, err
	}
	if !found {
		return e, fmt.Errorf("no canonical epoch for %s", scope)
	}
	e.Epoch, e.Floor, e.Deleted, e.Generation = epoch, floor, deleted, generation
	if deleted || epoch <= floor {
		return e, nil
	}
	if epoch < e.RetiredBelow {
		return e, fmt.Errorf("latest epoch %d below retirement floor %d", epoch, e.RetiredBelow)
	}
	e.Cut, err = rep.RestoreFile(ctx, scope, epoch, path, nil)
	if err != nil {
		return e, err
	}
	e.SourceHash, err = digest(path)
	return e, err
}

func inspect(ctx context.Context, path string, cut uint64) (cellstore.SchemaFormat, error) {
	u := url.URL{Scheme: "file", Path: path}
	db, err := sql.Open(cellstore.D1DriverName, u.String()+"?mode=ro&immutable=1")
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var check string
	if err = db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&check); err != nil {
		return 0, err
	}
	if check != "ok" {
		return 0, fmt.Errorf("SQLite integrity_check: %s", check)
	}
	format, err := cellstore.DetectSchemaFormat(ctx, db)
	if err != nil {
		return 0, err
	}
	if format == cellstore.SchemaLegacy {
		var persisted uint64
		if err = db.QueryRowContext(ctx, "SELECT v FROM cell_meta WHERE k='txid'").Scan(&persisted); err != nil {
			return 0, err
		}
		if persisted != cut {
			return 0, fmt.Errorf("legacy txid %d differs from durable cut %d", persisted, cut)
		}
	}
	return format, nil
}

func prepareEntry(ctx context.Context, b bucket.Bucket, sc cell.Scope, dir, ltxPath string) (entry, error) {
	path := filepath.Join(dir, "source.sqlite")
	e, err := image(ctx, replica.New(b), sc, path)
	// The default native workerd capture prefix predates user-class scopes.
	// Its database belongs to workerd and has no host migration contract.
	if err != nil || e.Cut == 0 || !sc.IsReservedClass() || (sc.Namespace == "workerd" && sc.Class == "__do__") {
		return e, err
	}
	format, err := inspect(ctx, path, e.Cut)
	if err != nil {
		return e, err
	}
	converted := path
	switch format {
	case cellstore.SchemaNative:
		if sc.Class != "__d1__" {
			return e, nil
		}
		// image restored a private copy. DELETE journal mode leaves a standalone
		// database for snapshot encoding after the single DROP commits.
		u := url.URL{Scheme: "file", Path: path}
		db, err := sql.Open(cellstore.D1DriverName, u.String()+"?mode=rw&_journal_mode=DELETE")
		if err != nil {
			return e, err
		}
		defer db.Close()
		conn, err := db.Conn(ctx)
		if err != nil {
			return e, err
		}
		changed, err := cellstore.RemoveNativeD1MigrationHashes(ctx, conn)
		if err = errors.Join(err, conn.Close(), db.Close()); err != nil || !changed {
			return e, err
		}
	case cellstore.SchemaLegacy:
		var extensions []cellstore.OfflineMigrationExtension
		if sc.Class == "__vectorize__" {
			extensions = append(extensions, cellstore.OfflineMigrationExtension{Validate: vectorize.ValidateOfflineSchema, Migrate: vectorize.MigrateOfflineSchema})
		}
		converted = filepath.Join(dir, "converted.sqlite")
		if err = cellstore.ConvertExport(ctx, path, converted, sc.Class, extensions...); err != nil {
			return e, err
		}
	default:
		return e, errors.New("unsupported host format")
	}
	if e.Cut == ^uint64(0) {
		return e, errors.New("exhausted transaction ID")
	}
	format, err = inspect(ctx, converted, e.Cut+1)
	if err != nil {
		return e, err
	}
	if format != cellstore.SchemaNative {
		return e, errors.New("converted image is not native")
	}
	if _, err = server.EncodeOfflineSnapshot(ctx, converted, ltxPath, e.Cut+1); err != nil {
		return e, err
	}
	e.TargetHash, err = digest(converted)
	if err != nil {
		return e, err
	}
	e.SnapshotHash, err = digest(ltxPath)
	return e, err
}

func prepare(ctx context.Context, b bucket.Bucket, source, authority, plan string) error {
	scopes, err := inventory(ctx, b)
	if err != nil {
		return err
	}
	if err = os.Mkdir(plan, 0700); err != nil {
		return err
	}
	m := manifest{Version: 1, Source: source, Authority: authority}
	var failures []error
	for i, name := range scopes {
		if err := ctx.Err(); err != nil {
			return err
		}
		sc, _ := cell.ParseScope(name)
		dir, err := os.MkdirTemp(plan, "image-")
		if err != nil {
			return err
		}
		e, err := prepareEntry(ctx, b, sc, dir, filepath.Join(plan, fmt.Sprintf("%d.ltx", i)))
		os.RemoveAll(dir)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", sc, err))
			continue
		}
		m.Entries = append(m.Entries, e)
		fmt.Printf("prepared %s epoch=%d cut=%d convert=%t\n", sc, e.Epoch, e.Cut, e.TargetHash != "")
	}
	if len(failures) > 0 {
		return errors.Join(failures...)
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(plan, "manifest.tmp")
	if err = os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(plan, "manifest.json"))
}

func check(ctx context.Context, b bucket.Bucket, sc cell.Scope, e entry) (bool, error) {
	dir, err := os.MkdirTemp("", "migration-check-")
	if err != nil {
		return false, err
	}
	defer os.RemoveAll(dir)
	actual, err := image(ctx, replica.New(b), sc, filepath.Join(dir, "cold.sqlite"))
	if err != nil {
		return false, err
	}
	if actual.Epoch == e.Epoch && actual.RetiredBelow == e.RetiredBelow && actual.Floor == e.Floor && actual.Deleted == e.Deleted && actual.Generation == e.Generation {
		if actual.Cut == e.Cut && actual.SourceHash == e.SourceHash {
			return e.TargetHash == "", nil
		}
		if e.TargetHash != "" && actual.Cut == e.Cut+1 && actual.SourceHash == e.TargetHash {
			return true, nil
		}
	}
	return false, fmt.Errorf("%s: clone differs at epoch %d cut %d", sc, actual.Epoch, actual.Cut)
}

func apply(ctx context.Context, b bucket.Bucket, target, authority, plan string) error {
	data, err := os.ReadFile(filepath.Join(plan, "manifest.json"))
	if err != nil {
		return err
	}
	var m manifest
	if err = json.Unmarshal(data, &m); err != nil {
		return err
	}
	if m.Version != 1 || m.Source == "" || target == m.Source {
		return errors.New("apply requires a separate clone and a v1 plan")
	}
	if authority != m.Authority {
		return errors.New("coordination binding differs from source")
	}
	scopes, err := inventory(ctx, b)
	if err != nil {
		return err
	}
	var planned []string
	for _, e := range m.Entries {
		planned = append(planned, e.Scope)
	}
	if !slices.Equal(scopes, planned) {
		return errors.New("clone inventory differs from source")
	}
	pending := make([]bool, len(scopes))
	for i, e := range m.Entries {
		sc, _ := cell.ParseScope(e.Scope)
		if e.TargetHash != "" {
			hash, err := digest(filepath.Join(plan, fmt.Sprintf("%d.ltx", i)))
			if err != nil {
				return err
			}
			if hash != e.SnapshotHash {
				return fmt.Errorf("%s: prepared LTX digest mismatch", sc)
			}
		}
		done, err := check(ctx, b, sc, e)
		if err != nil {
			return err
		}
		pending[i] = !done
	}
	objects := objectstore.NewOwned(b, objectstore.PrefixCells, objectstore.OwnerReplica)
	for i, e := range m.Entries {
		if !pending[i] {
			continue
		}
		sc, _ := cell.ParseScope(e.Scope)
		key := fmt.Sprintf("%s0009/%016x-%016x.ltx", replica.EpochPrefix(sc, e.Epoch), 1, e.Cut+1)
		f, err := os.Open(filepath.Join(plan, fmt.Sprintf("%d.ltx", i)))
		if err != nil {
			return err
		}
		st, err := f.Stat()
		if err == nil {
			_, err = objects.ConditionalCreateReader(ctx, key, f, st.Size())
		}
		f.Close()
		if err != nil && !errors.Is(err, bucket.ErrPrecondition) {
			return fmt.Errorf("%s: %w", sc, err)
		}
		done, err := check(ctx, b, sc, e)
		if err != nil {
			return err
		}
		if !done {
			return fmt.Errorf("%s: published snapshot was not selected by cold recovery", sc)
		}
		fmt.Printf("verified %s epoch=%d cut=%d sha256=%s\n", sc, e.Epoch, e.Cut+1, e.TargetHash)
	}
	fmt.Printf("verified %d scopes\n", len(scopes))
	return nil
}

func run(ctx context.Context, args []string) error {
	if len(args) != 3 || (args[0] != "prepare" && args[0] != "apply") || args[1] != "--offline" || !filepath.IsAbs(args[2]) {
		return errors.New("usage: migrate-host-sqlite.sh prepare|apply --offline /absolute/plan-directory")
	}
	cfg := config.FromEnv()
	if err := cfg.ValidateStorageAuthority(); err != nil {
		return err
	}
	if cfg.AuthorityMode == "reclaim" {
		return errors.New("offline migration requires authority reclamation disabled")
	}
	id := cfg.BucketURL
	if id == "" {
		if os.Getenv("CELLHIVE_BUCKET_DIR") == "" {
			return errors.New("set CELLHIVE_BUCKET or explicit CELLHIVE_BUCKET_DIR")
		}
		real, err := filepath.EvalSymlinks(cfg.BucketDir)
		if err != nil {
			return err
		}
		id, err = filepath.Abs(real)
		if err != nil {
			return err
		}
		// Creating a plan inside the source bucket would modify the backup.
		parent, err := filepath.EvalSymlinks(filepath.Dir(args[2]))
		if err != nil {
			return err
		}
		plan := filepath.Join(parent, filepath.Base(args[2]))
		rel, err := filepath.Rel(id, plan)
		if err != nil {
			return err
		}
		if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return errors.New("plan directory must be outside the bucket")
		}

	}
	b, err := config.OpenBucket(ctx, cfg)
	if err != nil {
		return err
	}
	authority := "object"
	if cfg.CoordinationBackend == "redis" {
		// A read-only backup can have a different physical bucket name while its
		// Redis snapshot still uses the original generation and region.
		o := objectstore.NewOwned(b, objectstore.PrefixFleet, objectstore.OwnerWaker)
		raw, err := o.Get(ctx, coordination.BindingKey)
		if err != nil {
			return err
		}
		var binding struct{ Region string }
		if err = json.Unmarshal(raw, &binding); err != nil {
			return err
		}
		authority = fmt.Sprintf("redis:%x", sha256.Sum256(raw))
		region := cfg.CoordinationRegion
		if args[0] == "prepare" {
			region = binding.Region
		}

		cb, err := coordination.Open(ctx, b, cfg.CoordinationRedisURL, region)
		if err != nil {
			return err
		}
		defer cb.Close()
		b = cb
	} else if err := coordination.CheckObjectMode(ctx, b); err != nil {
		return err
	}
	if args[0] == "prepare" {
		return prepare(ctx, b, id, authority, args[2])
	}
	return apply(ctx, b, id, authority, args[2])
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
