package app

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/datadir"
)

const testPreverifiedToml = `'v1.1-000000-000500-headers.seg' = '1111111111111111111111111111111111111111'
'v1.1-000000-000500-bodies.seg' = '2222222222222222222222222222222222222222'
`

// Pinning v0 reads the chain's preverified.toml — the static set a node
// bootstraps from before quorum takes over. The registry that holds it is
// populated at runtime, not compiled in, so resolving the genesis source has
// to load it rather than assume KnownCfg is already filled.
func TestResolveGenesisItems_FromLocalPreverified(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.Snap, 0o755))
	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), []byte(testPreverifiedToml), 0o644))

	items, src, err := resolveGenesisItems(t.Context(), dirs, "hoodi", "", "local")
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Contains(t, src, "preverified")
}

// An explicit --location still wins, and does not need the registry at all.
func TestResolveGenesisItems_ExplicitLocation(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	loc := filepath.Join(t.TempDir(), "pinned.toml")
	require.NoError(t, os.WriteFile(loc, []byte(testPreverifiedToml), 0o644))

	items, src, err := resolveGenesisItems(t.Context(), dirs, "hoodi", loc, "local")
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, loc, src)
}

// An empty source is refused rather than pinning an empty v0: a partial anchor
// reintroduces the bootstrap deadlock for whatever it omits.
func TestResolveGenesisItems_RefusesEmpty(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.Snap, 0o755))
	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), []byte("\n"), 0o644))

	_, _, err := resolveGenesisItems(t.Context(), dirs, "hoodi", "", "local")
	require.Error(t, err)
}
