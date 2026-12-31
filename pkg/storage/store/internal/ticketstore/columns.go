package ticketstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"sort"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// fieldCols are the fields keys queries filter and sort on, copied to plain
// columns so SQL needs no JSON functions (#405). A key that is absent, or
// not the expected JSON type, is NULL.
type fieldCols struct {
	key, to, state, workflow sql.NullString
	index                    sql.NullInt64
	waiting                  int64
}

func fieldColumns(fields json.RawMessage) fieldCols {
	var c fieldCols
	var m map[string]json.RawMessage
	if json.Unmarshal(fields, &m) != nil {
		return c
	}
	str := func(k string) sql.NullString {
		var s string
		if v, ok := m[k]; ok && json.Unmarshal(v, &s) == nil && bytes.HasPrefix(bytes.TrimSpace(v), []byte(`"`)) {
			return sql.NullString{String: s, Valid: true}
		}
		return sql.NullString{}
	}
	c.key, c.to, c.state, c.workflow = str("key"), str("to"), str("state"), str("workflow")
	var f float64
	if v, ok := m["index"]; ok && json.Unmarshal(v, &f) == nil {
		c.index = sql.NullInt64{Int64: int64(f), Valid: true}
	}
	if v, ok := m["wait"]; ok && !bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
		c.waiting = 1
	}
	return c
}

// syncMeta rewrites ticket_meta, the lookup rows for List's meta filter,
// from meta: one row per string value meta[pack][key], plus the number in
// meta.github.pr and meta.github.issue (JOB-240): ingest writes those as
// JSON numbers, and the trace finds a "repo#12" reference by them.
func (s *Core) syncMeta(ctx context.Context, db DBTX, id string, meta json.RawMessage) error {
	if err := execSQL(ctx, db, clearTicketMetaSQL, id); err != nil {
		return err
	}
	var m map[string]map[string]json.RawMessage
	if len(meta) == 0 || json.Unmarshal(meta, &m) != nil {
		return nil
	}
	packs := make([]string, 0, len(m))
	for p := range m {
		packs = append(packs, p)
	}
	sort.Strings(packs)
	for _, p := range packs {
		for k, v := range m[p] {
			var val string
			if quoted := bytes.HasPrefix(bytes.TrimSpace(v), []byte(`"`)); quoted {
				if json.Unmarshal(v, &val) != nil {
					continue
				}
			} else if n, ok := githubNumber(p, k, v); ok {
				val = n
			} else {
				continue
			}
			if _, err := db.ExecContext(ctx, s.engine.AddTicketMetaSQL, id, p, k, val); err != nil {
				return err
			}
		}
	}
	return nil
}

// githubNumber is the value of a numeric github pr or issue meta key.
func githubNumber(pack, key string, v json.RawMessage) (string, bool) {
	if pack != "github" || key != "pr" && key != "issue" {
		return "", false
	}
	var n json.Number
	if json.Unmarshal(v, &n) != nil || n == "" {
		return "", false
	}
	return n.String(), true
}

// syncResources rewrites ticket_resources from fields.resources (#426),
// so the slot queries join a table instead of reading JSON.
func syncResources(ctx context.Context, db DBTX, id string, fields json.RawMessage) error {
	if err := execSQL(ctx, db, clearTicketResourcesSQL, id); err != nil {
		return err
	}
	var f struct {
		Resources []string `json:"resources"`
	}
	if len(fields) == 0 || json.Unmarshal(fields, &f) != nil {
		return nil
	}
	for _, k := range f.Resources {
		if err := execSQL(ctx, db, addTicketResourceSQL, id, k, domain.ResourceName(k)); err != nil {
			return err
		}
	}
	return nil
}
