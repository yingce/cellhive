package control

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"

	"cellhive/internal/cell"
)

var ErrRestoreNameExists = errors.New("control: restore target name already exists")

var ErrInvalidResourceScope = errors.New("control: scope must match an existing cell resource")

func legacyResourceScopeID(ns, kind, ref string) string {
	if scope, err := cell.ParseScope(ref); err == nil && scope.Namespace == ns && scope.Class == "__"+kind+"__" {
		return scope.ID
	}
	return ref
}

type resourceQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func CellResourceKind(kind string) bool {
	switch kind {
	case "d1", "kv", "queue", "r2", "workflow", "vectorize":
		return true
	default:
		return false
	}
}

const resourceSelect = `SELECT kind, name, id, scope, created_ms FROM resources WHERE ns=? AND kind=? AND `

func scanResource(row *sql.Row) (Resource, error) {
	var r Resource
	if err := row.Scan(&r.Kind, &r.Name, &r.ID, &r.Scope, &r.CreatedMs); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Resource{}, ErrNotFound
		}
		return Resource{}, err
	}
	return r, nil
}

func resourceByID(ctx context.Context, q resourceQueryer, ns, kind, id string) (Resource, error) {
	if id == "" {
		return Resource{}, ErrNotFound
	}
	return scanResource(q.QueryRowContext(ctx, resourceSelect+`id<>'' AND id=?`, ns, kind, id))
}

func resourceByName(ctx context.Context, q resourceQueryer, ns, kind, name string) (Resource, error) {
	return scanResource(q.QueryRowContext(ctx, resourceSelect+`name=?`, ns, kind, name))
}

func (s *Store) D1ResourceByID(ctx context.Context, ns, id string) (Resource, error) {
	return s.ResourceByID(ctx, ns, "d1", id)
}

func (s *Store) ResourceByID(ctx context.Context, ns, kind, id string) (Resource, error) {
	c, err := s.cell(ctx)
	if err != nil {
		return Resource{}, err
	}
	return resourceByID(ctx, c.DB, ns, kind, id)
}

func (s *Store) HasResourceScope(ctx context.Context, ns, kind, scope string) (bool, error) {
	c, err := s.cell(ctx)
	if err != nil {
		return false, err
	}
	var exists bool
	err = c.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM resources WHERE ns=? AND kind=? AND scope=?)`, ns, kind, scope).Scan(&exists)
	return exists, err
}

// ResolveResourceRef is a control-plane selector. An explicit display-name
// selector may name a new incarnation; implicit compatibility never rebinds
// a retired ID to a newer resource with the same display name.
func (s *Store) ResolveResourceRef(ctx context.Context, ns, kind, value string, byName bool) (Resource, error) {
	c, err := s.cell(ctx)
	if err != nil {
		return Resource{}, err
	}
	if byName {
		return resourceByName(ctx, c.DB, ns, kind, value)
	}
	if row, err := resourceByID(ctx, c.DB, ns, kind, value); !errors.Is(err, ErrNotFound) {
		return row, err
	}
	if kind == "d1" || kind == "kv" {
		return Resource{}, ErrNotFound
	}
	var retired bool
	err = c.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM revoked_resources WHERE ns=? AND kind=? AND name=?)`, ns, kind, value).Scan(&retired)
	if err != nil {
		return Resource{}, err
	}
	if retired {
		return Resource{}, ErrNotFound
	}
	return resourceByName(ctx, c.DB, ns, kind, value)
}

// CreateD1Resource allocates the physical ID in the same transaction as the
// registry entry. Existing registrations retain their exact scope and ID.
func (s *Store) CreateD1Resource(ctx context.Context, ns, name, actor string) (Resource, error) {
	return s.CreateCellResource(ctx, ns, "d1", name, nil, actor)
}

func (s *Store) CreateCellResource(ctx context.Context, ns, kind, name string, config []byte, actor string) (Resource, error) {
	return s.CreateCellResourceWithScope(ctx, ns, kind, name, "", config, actor)
}

// CreateCellResourceWithScope accepts a scope assertion for an existing
// registration. The registry assigns the scope of every new resource.
func (s *Store) CreateCellResourceWithScope(ctx context.Context, ns, kind, name, scopeAssertion string, config []byte, actor string) (Resource, error) {
	return s.createCellResource(ctx, ns, kind, name, scopeAssertion, config, actor)
}

// CreateRestoredD1 installs a private physical database before publishing its
// registry entry. Installation does not hold the control transaction or mutex.
func (s *Store) CreateRestoredD1(ctx context.Context, ns, name, sourceID, actor string, install func(cell.Scope) error) (Resource, error) {
	if install == nil || sourceID == "" {
		return Resource{}, errors.New("control: D1 restore requires source and installer")
	}
	if err := validateNS(ns); err != nil {
		return Resource{}, err
	}
	if err := validateResourceName(name); err != nil {
		return Resource{}, err
	}
	c, err := s.cell(ctx)
	if err != nil {
		return Resource{}, err
	}
	check := func(q resourceQueryer) error {
		if err := checkPurgeFenceTx(ctx, q, ns, ""); err != nil {
			return err
		}
		if _, err := resourceByName(ctx, q, ns, "d1", name); err == nil {
			return ErrRestoreNameExists
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		_, err := resourceByID(ctx, q, ns, "d1", sourceID)
		return err
	}
	if err := check(c.DB); err != nil {
		return Resource{}, err
	}
	var target cell.Scope
	for {
		target = cell.Scope{Namespace: ns, Class: "__d1__", ID: randomResourceUUID()}
		taken, err := resourceIdentityTaken(ctx, c.DB, ns, "d1", target.ID, target.String())
		if err != nil {
			return Resource{}, err
		}
		if !taken && target.ID != name {
			break
		}
	}
	if err := install(target); err != nil {
		return Resource{}, err
	}
	s.resourceMu.Lock()
	defer s.resourceMu.Unlock()
	// Reacquire the control cell after external I/O. The prior cell reference
	// may have been evicted while the upload was in flight.
	c, err = s.cell(ctx)
	if err != nil {
		return Resource{}, err
	}
	resource := Resource{Kind: "d1", Name: name, ID: target.ID, Scope: target.String(), CreatedMs: s.now().UnixMilli()}
	err = tx(ctx, c, func(t *sql.Tx) error {
		if err := check(t); err != nil {
			return err
		}
		taken, err := resourceIdentityTaken(ctx, t, ns, "d1", resource.ID, resource.Scope)
		if err != nil {
			return err
		}
		if taken {
			return errors.New("control: restored D1 physical identity is already in use")
		}
		if _, err := t.ExecContext(ctx, `INSERT INTO resources (ns,kind,name,id,scope,created_ms)
			VALUES (?,?,?,?,?,?)`, ns, resource.Kind, name, resource.ID, resource.Scope, resource.CreatedMs); err != nil {
			return err
		}
		return txAudit(ctx, t, ns, actor, "resource.create", "d1/"+name)
	})
	if err != nil {
		return Resource{}, err
	}
	return resource, nil
}

func resourceIdentityTaken(ctx context.Context, q resourceQueryer, ns, kind, id, scope string) (bool, error) {
	var taken bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM resources WHERE ns=? AND kind=? AND (id=? OR scope=? OR scope=?)
		UNION ALL
		SELECT 1 FROM revoked_resources WHERE ns=? AND kind=? AND name=?
		UNION ALL
		SELECT 1 FROM resource_retirements WHERE data_scope=?
	)`, ns, kind, id, scope, id, ns, kind, id, scope).Scan(&taken)
	return taken, err
}

func (s *Store) createCellResource(ctx context.Context, ns, kind, name, scopeAssertion string, config []byte, actor string) (Resource, error) {
	if !CellResourceKind(kind) {
		return Resource{}, fmt.Errorf("control: kind %q has no cell resource ID", kind)
	}
	if err := validateNS(ns); err != nil {
		return Resource{}, err
	}
	if err := validateResourceName(name); err != nil {
		return Resource{}, err
	}
	var dek, ciphertext []byte
	if len(config) > 0 {
		if s.env == nil {
			return Resource{}, ErrNoEnvelope
		}
		var err error
		dek, ciphertext, err = s.env.Seal(config)
		if err != nil {
			return Resource{}, err
		}
	}
	s.resourceMu.Lock()
	defer s.resourceMu.Unlock()
	c, err := s.cell(ctx)
	if err != nil {
		return Resource{}, err
	}
	var resource Resource
	err = tx(ctx, c, func(t *sql.Tx) error {
		if err := checkPurgeFenceTx(ctx, t, ns, ""); err != nil {
			return err
		}
		existing, err := resourceByName(ctx, t, ns, kind, name)
		if err == nil {
			if scopeAssertion != "" && existing.Scope != scopeAssertion {
				return ErrInvalidResourceScope
			}
			resource = existing
			if len(config) > 0 {
				if _, err := t.ExecContext(ctx, `UPDATE resources SET cfg_dek=?,cfg_nonce=NULL,cfg_ct=? WHERE ns=? AND kind=? AND name=?`, dek, ciphertext, ns, kind, name); err != nil {
					return err
				}
				return txAudit(ctx, t, ns, actor, "resource.update", kind+"/"+name)
			}
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		if scopeAssertion != "" {
			return ErrInvalidResourceScope
		}
		for {
			id := randomResourceUUID()
			scope := ns + "/__" + kind + "__/" + id
			if id == name {
				continue
			}
			taken, err := resourceIdentityTaken(ctx, t, ns, kind, id, scope)
			if err != nil {
				return err
			}
			if taken {
				continue
			}
			resource = Resource{Kind: kind, Name: name, ID: id, Scope: scope, CreatedMs: s.now().UnixMilli()}
			if _, err := t.ExecContext(ctx, `INSERT INTO resources (ns,kind,name,id,scope,created_ms,cfg_dek,cfg_ct)
				VALUES (?,?,?,?,?,?,?,?)`, ns, kind, name, id, scope, resource.CreatedMs, dek, ciphertext); err != nil {
				return err
			}
			return txAudit(ctx, t, ns, actor, "resource.create", kind+"/"+name)
		}
	})
	return resource, err
}

// DeleteD1Resource binds the delete to the lifetime observed by its caller.
func (s *Store) DeleteD1Resource(ctx context.Context, ns, name, id, actor string) error {
	return s.DeleteResourceWithID(ctx, ns, "d1", name, id, actor)
}

func (s *Store) DeleteResourceWithID(ctx context.Context, ns, kind, name, id, actor string) error {
	return s.deleteResource(ctx, ns, kind, name, id, actor)
}

func randomResourceUUID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
