package snapcfg

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
)

func TestChainTomlR2URL(t *testing.T) {
	tests := []struct {
		branch, chain string
		want          string
	}{
		{"release/3.4", "mainnet", "https://erigon-snapshots.erigon.network/release/3.4/mainnet.toml"},
		{"main", "chiado", "https://erigon-snapshots.erigon.network/main/chiado.toml"},
		{"release/3.4", "gnosis", "https://erigon-snapshots.erigon.network/release/3.4/gnosis.toml"},
	}
	for _, tt := range tests {
		if got := ChainTomlR2URL(tt.branch, tt.chain); got != tt.want {
			t.Errorf("ChainTomlR2URL(%q, %q) = %q, want %q", tt.branch, tt.chain, got, tt.want)
		}
	}
}

func TestChainTomlGitHubURL(t *testing.T) {
	tests := []struct {
		branch, chain string
		want          string
	}{
		{"release/3.4", "mainnet", "https://raw.githubusercontent.com/erigontech/erigon-snapshot/release/3.4/mainnet.toml"},
		{"main", "chiado", "https://raw.githubusercontent.com/erigontech/erigon-snapshot/main/chiado.toml"},
		{"release/3.4", "gnosis", "https://raw.githubusercontent.com/erigontech/erigon-snapshot/release/3.4/gnosis.toml"},
	}
	for _, tt := range tests {
		if got := ChainTomlGitHubURL(tt.branch, tt.chain); got != tt.want {
			t.Errorf("ChainTomlGitHubURL(%q, %q) = %q, want %q", tt.branch, tt.chain, got, tt.want)
		}
	}
}

func TestTheBranchWebseedFetchIsBounded(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })
	webseeds := func(branch string, file string) ([]string, bool) {
		t.Helper()
		snapshotGitBranchEnv = branch
		fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
			_, bounded := ctx.Deadline()
			require.True(t, bounded, "the fetch runs on every startup, so it needs a timeout")
			require.Equal(t, snapshotGitBranch(), branch)
			require.Equal(t, networkname.Mainnet, chain)
			return []byte(file), nil
		}
		return Webseeds(t.Context(), networkname.Mainnet)
	}
	branchFile := `"e3-v1-pub" = "v1:https://erigon310-v1-snapshots-mainnet.erigon.network"`

	got, ok := webseeds("release/3.10", branchFile)
	require.True(t, ok)
	require.Contains(t, got, "v1:https://erigon310-v1-snapshots-mainnet.erigon.network", "a branch that publishes a list contributes it")

	got, ok = webseeds(version.DefaultSnapshotGitBranch, branchFile)
	require.True(t, ok)
	require.Equal(t, EmbeddedWebseeds[networkname.Mainnet], got, "the embedded list is the default branch's, so there is nothing to fetch")
}

func TestSnapshotGitBranchFollowsCommitmentVariant(t *testing.T) {
	prev := snapshotGitBranchEnv
	t.Cleanup(func() { snapshotGitBranchEnv = prev })
	t.Cleanup(statecfg.SetCommitmentV3(true))
	snapshotGitBranchEnv = ""

	require.Equal(t, version.CommitmentV3SnapshotGitBranch, snapshotGitBranch())
	statecfg.SetCommitmentV3(false)
	require.Equal(t, version.DefaultSnapshotGitBranch, snapshotGitBranch())
	snapshotGitBranchEnv = "main"
	require.Equal(t, "main", snapshotGitBranch(), "SNAPS_GIT_BRANCH must win over the commitment variant")
}

func TestHasPreverifiedOverride(t *testing.T) {
	prev := snapshotGitBranchEnv
	t.Cleanup(func() { snapshotGitBranchEnv = prev })
	snapshotGitBranchEnv = ""
	t.Setenv(RemotePreverifiedEnvKey, "")
	require.False(t, HasPreverifiedOverride())

	snapshotGitBranchEnv = "main"
	require.True(t, HasPreverifiedOverride(), "SNAPS_GIT_BRANCH replaces the published list")

	snapshotGitBranchEnv = ""
	t.Setenv(RemotePreverifiedEnvKey, "/tmp/preverified.toml")
	require.True(t, HasPreverifiedOverride(), "ERIGON_REMOTE_PREVERIFIED replaces the published list")
}

// A webseed is an HTTP mirror of files named by infohash, so which mirrors
// exist is not a property of the branch the hash list came from. Discovery
// offers every mirror it knows and lets the infohash decide, which is why a
// list it cannot read costs it nothing.
func TestWebseedDiscoveryIsNotBranchBound(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })
	embedded := EmbeddedWebseeds[networkname.Mainnet]
	require.NotEmpty(t, embedded)
	const branchBucket = "v1:https://erigon310-v1-snapshots-mainnet.erigon.network"

	for _, tt := range []struct {
		name     string
		file     string
		fetchErr error
		want     []string
	}{
		{"a readable list adds its bucket", `"e3-v1-pub" = "` + branchBucket + `"`, nil, append([]string{branchBucket}, embedded...)},
		{"an unreadable list adds nothing", "", &httpStatusError{code: 429}, embedded},
		{"an absent list adds nothing", "", &httpStatusError{code: 404}, embedded},
		{"an empty list adds nothing", "", nil, embedded},
		{"an unparseable entry adds nothing", `"e3-v2-pub" = "v2://erigon310"`, nil, embedded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			snapshotGitBranchEnv = "release/3.10"
			fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
				return []byte(tt.file), tt.fetchErr
			}
			got, ok := Webseeds(t.Context(), networkname.Mainnet)
			require.True(t, ok)
			require.ElementsMatch(t, tt.want, got)
			require.Subset(t, got, embedded, "the mirrors a node always knows stay on offer")
		})
	}
}

func TestWebseedsRetryATransientFetch(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })
	snapshotGitBranchEnv = "release/3.10"

	// A rate-limited startup must not cost the branch its own bucket.
	calls := 0
	fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
		calls++
		if calls < 3 {
			return nil, &httpStatusError{code: 429}
		}
		return []byte(`"e3-v1-pub" = "v1:https://erigon310-v1-snapshots-mainnet.erigon.network"`), nil
	}
	got, ok := Webseeds(t.Context(), networkname.Mainnet)
	require.True(t, ok)
	require.Contains(t, got, "v1:https://erigon310-v1-snapshots-mainnet.erigon.network")
	require.Equal(t, 3, calls, "a transient status is retried")
}

func TestWebseedsDoNotRetryAnAbsentFile(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })
	snapshotGitBranchEnv = "release/3.10"

	calls := 0
	fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
		calls++
		return nil, &httpStatusError{code: 404}
	}
	got, ok := Webseeds(t.Context(), networkname.Mainnet)
	require.True(t, ok, "the mirrors this build knows are still on offer")
	require.Equal(t, EmbeddedWebseeds[networkname.Mainnet], got)
	require.Equal(t, 1, calls, "an absent file is not going to appear on a retry")
}

func TestAChainWithNoKnownMirrorEndsWithNone(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })
	snapshotGitBranchEnv = "release/3.10"

	// A dev or custom chain publishes no public snapshots, so having no mirror
	// is its normal state and must not read as a failure.
	fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
		return nil, &httpStatusError{code: 404}
	}
	require.NotContains(t, EmbeddedWebseeds, networkname.Dev)
	got, ok := Webseeds(t.Context(), networkname.Dev)
	require.False(t, ok)
	require.Empty(t, got)
}
