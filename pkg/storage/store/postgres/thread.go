package postgres

import (
	"context"
	"database/sql"

	"github.com/nullism/bqb"
)

func (s *Store) each(ctx context.Context, q *bqb.Query, fn func(*sql.Rows) error) error {
	text, args, err := q.ToPgsql()
	if err != nil {
		return err
	}
	rows, err := s.rdb.QueryContext(ctx, text, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}
