package control

import (
	"context"
	"strings"
)

type DOClass struct {
	Worker       string `json:"worker"`
	Class        string `json:"class"`
	StorageClass string `json:"storage_class"`
}

// DOClasses lists declared classes from active worker versions. A class can
// exist before any runtime has seen one of its instances.
func (s *Store) DOClasses(ctx context.Context, namespace string) ([]DOClass, error) {
	if err := validateNS(namespace); err != nil {
		return nil, err
	}
	c, err := s.cell(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := c.DB.QueryContext(ctx, `
		SELECT DISTINCT w.name, coalesce(nullif(b.value->>'id', ''), b.value->>'name') AS class,
			coalesce(nullif(d.storage_class, ''), coalesce(nullif(b.value->>'id', ''), b.value->>'name'))
		FROM workers w
		JOIN apps a ON a.ns=w.ns
		JOIN versions v ON v.ns=w.ns AND v.worker=w.name AND v.number=w.active
		JOIN json_each(v.bindings) b ON b.value->>'type'='do'
		LEFT JOIN do_classes d ON d.ns=w.ns AND d.worker=w.name AND d.code_class=coalesce(nullif(b.value->>'id', ''), b.value->>'name')
		WHERE w.ns=? AND w.deleted_ms=0 AND a.deleted_ms=0 AND coalesce(d.deleted, 0)=0
		ORDER BY w.name, class`, namespace)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	classes := []DOClass{}
	for rows.Next() {
		var class DOClass
		if err := rows.Scan(&class.Worker, &class.Class, &class.StorageClass); err != nil {
			return nil, err
		}
		classes = append(classes, class)
	}
	return classes, rows.Err()
}

// Workers returns the registered workers, including workers with no active version.
func (s *Store) Workers(ctx context.Context, namespace string) ([]Worker, error) {
	return s.WorkersPage(ctx, namespace, "", "", "", 0)
}

func (s *Store) WorkersPage(ctx context.Context, namespace, after, search, detail string, limit int) ([]Worker, error) {
	if err := validateNS(namespace); err != nil {
		return nil, err
	}
	c, err := s.cell(ctx)
	if err != nil {
		return nil, err
	}
	query := `SELECT w.name, w.active, w.previous FROM workers w JOIN apps a ON a.ns=w.ns
		WHERE w.ns=? AND w.deleted_ms=0 AND a.deleted_ms=0`
	args := []any{namespace}
	if detail != "" {
		query += ` AND w.name=?`
		args = append(args, detail)
	} else if limit > 0 {
		query += ` AND w.name>? AND instr(lower(w.name), ?) > 0`
		args = append(args, after, strings.ToLower(search))
	}
	query += ` ORDER BY w.name`
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := c.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	workers := []Worker{}
	for rows.Next() {
		var worker Worker
		if err := rows.Scan(&worker.Name, &worker.Active, &worker.Previous); err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}
