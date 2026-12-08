package control

import (
	"context"
	"encoding/json"
)

// ContainerImageReferenced checks retained versions, including staged and
// rollback candidates, because an older version may still start its image.
func (s *Store) ContainerImageReferenced(ctx context.Context, namespace, image string) (bool, error) {
	cell, err := s.cell(ctx)
	if err != nil {
		return false, err
	}
	rows, err := cell.DB.QueryContext(ctx, `SELECT containers FROM versions WHERE ns=? AND containers <> '[]'`, namespace)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return false, err
		}
		var containers []ContainerConfig
		if err := json.Unmarshal([]byte(raw), &containers); err != nil {
			return false, err
		}
		for _, container := range containers {
			for _, ref := range container.Images {
				if ref == image {
					return true, nil
				}
			}
		}
	}
	return false, rows.Err()
}
