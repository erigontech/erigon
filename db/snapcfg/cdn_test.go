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

func TestWebseedsFollowTheManifestBranch(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })
	webseeds := func(branch string, file string) ([]string, error) {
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

	got, err := webseeds("release/3.10", branchFile)
	require.NoError(t, err)
	require.Equal(t, []string{"v1:https://erigon310-v1-snapshots-mainnet.erigon.network"}, got)

	got, err = webseeds(version.DefaultSnapshotGitBranch, branchFile)
	require.NoError(t, err)
	require.Equal(t, EmbeddedWebseeds[networkname.Mainnet], got, "the embedded list is the default branch's")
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

func TestWebseedsNeverCrossSnapshotBranches(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })

	// EmbeddedWebseeds is the default branch's bucket. Serving it for another
	// branch pairs that branch's preverified infohashes with a different
	// snapshot generation's bytes, so every file mismatches and nothing
	// downloads.
	for _, tt := range []struct {
		name     string
		file     string
		fetchErr error
	}{
		{"unreadable", "", &httpStatusError{code: 429}},
		{"absent", "", &httpStatusError{code: 404}},
		{"empty", "", nil},
		{"unparseable", `"e3-v2-pub" = "v2:https://erigon310-v2-snapshots-mainnet.erigon.network"`, nil},
		{"no scheme or host", `"e3-v1-pub" = "v1:"`, nil},
		{"no host", `"e3-v1-pub" = "v1:https://:443"`, nil},
		{"no scheme", `"e3-v1-pub" = "v1:erigon310-v1-snapshots-mainnet.erigon.network"`, nil},
		{"not HTTP(S)", `"e3-v1-pub" = "v1:ftp://erigon310-v1-snapshots-mainnet.erigon.network"`, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			snapshotGitBranchEnv = "release/3.10"
			fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
				return []byte(tt.file), tt.fetchErr
			}
			got, err := Webseeds(t.Context(), networkname.Mainnet)
			require.Error(t, err, "a branch with no usable webseed list must say so, not fall back")
			require.Empty(t, got)
			require.NotEqual(t, EmbeddedWebseeds[networkname.Mainnet], got)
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
	got, err := Webseeds(t.Context(), networkname.Mainnet)
	require.NoError(t, err)
	require.Equal(t, []string{"v1:https://erigon310-v1-snapshots-mainnet.erigon.network"}, got)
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
	_, err := Webseeds(t.Context(), networkname.Mainnet)
	require.Error(t, err)
	require.Equal(t, 1, calls, "an absent file is not going to appear on a retry")
}

func TestAChainWithNoPublicBucketNeedsNoWebseed(t *testing.T) {
	prevBranch, prevFetch := snapshotGitBranchEnv, fetchWebseeds
	t.Cleanup(func() { snapshotGitBranchEnv, fetchWebseeds = prevBranch, prevFetch })
	snapshotGitBranchEnv = "release/3.10"

	// A dev or custom chain publishes no public snapshots, so a missing list
	// is the expected state and must not keep the node from starting.
	fetched := false
	fetchWebseeds = func(ctx context.Context, branch, chain string) ([]byte, error) {
		fetched = true
		return nil, &httpStatusError{code: 404}
	}
	require.NotContains(t, EmbeddedWebseeds, networkname.Dev)
	got, err := Webseeds(t.Context(), networkname.Dev)
	require.NoError(t, err, "a chain with no public bucket has nothing to fetch")
	require.Empty(t, got)
	require.False(t, fetched, "there is no list to ask for")
}
