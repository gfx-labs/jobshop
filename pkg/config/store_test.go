package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func TestStoreConfig(t *testing.T) {
	c, err := Parse(nil)
	require.NoError(t, err)
	assert.Equal(t, StoreSQLite, c.Store.DriverName())

	c = MustParseConfig(t, "store:\n  driver: postgres\n  dsn_file: pg.dsn\n")
	assert.Equal(t, StorePostgres, c.Store.DriverName())
	dir := t.TempDir()
	testutil.WriteText(t, filepath.Join(dir, "pg.dsn"), "postgres://u@h/db\n")
	dsn, err := c.Store.DSN(t.Context(), dir)
	require.NoError(t, err)
	assert.Equal(t, "postgres://u@h/db", dsn)

	for _, bad := range []string{
		"store:\n  driver: postgres\n",
		"store:\n  driver: mysql\n",
		"store:\n  dsn_file: pg.dsn\n",
	} {
		_, err := Parse([]byte(bad))
		assert.Error(t, err, bad)
	}
}
