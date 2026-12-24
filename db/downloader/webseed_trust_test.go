package downloader

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

func TestAWebseedThatNeverMatchesIsDisqualified(t *testing.T) {
	const wrong = "https://erigon36-v1-snapshots-hoodi.erigon.network/"
	var trust webseedTrust

	for i := 1; i < webseedMismatchesBeforeDisqualified; i++ {
		require.False(t, trust.mismatch(wrong), "mismatch %d is not yet proof of a wrong generation", i)
		require.False(t, trust.disqualified(wrong))
	}
	require.True(t, trust.mismatch(wrong), "the threshold mismatch disqualifies the webseed")
	require.True(t, trust.disqualified(wrong))

	// Once disqualified it stays so, and says so only the once.
	require.False(t, trust.mismatch(wrong), "a disqualified webseed is not re-reported")
	require.True(t, trust.disqualified(wrong))
}

func TestAWebseedThatHasMatchedIsNeverDisqualified(t *testing.T) {
	const right = "https://erigon310-v1-snapshots-hoodi.erigon.network/"
	var trust webseedTrust

	trust.match(right)
	for range webseedMismatchesBeforeDisqualified * 2 {
		require.False(t, trust.mismatch(right))
	}
	require.False(t, trust.disqualified(right), "a webseed that has served the right bytes has bad files, not a wrong generation")
}

func TestDisqualificationIsPerWebseed(t *testing.T) {
	const wrong = "https://erigon36-v1-snapshots-hoodi.erigon.network/"
	const right = "https://erigon310-v1-snapshots-hoodi.erigon.network/"
	var trust webseedTrust

	for range webseedMismatchesBeforeDisqualified {
		trust.mismatch(wrong)
	}
	require.True(t, trust.disqualified(wrong))
	require.False(t, trust.disqualified(right), "one bucket's wrong generation says nothing about another's")
}

func TestAMatchAfterMismatchesClearsTheCount(t *testing.T) {
	const base = "https://erigon310-v1-snapshots-hoodi.erigon.network/"
	var trust webseedTrust

	for i := 1; i < webseedMismatchesBeforeDisqualified; i++ {
		trust.mismatch(base)
	}
	trust.match(base)
	for i := 1; i < webseedMismatchesBeforeDisqualified; i++ {
		require.False(t, trust.mismatch(base), "the count restarts from a proven-good webseed")
	}
	require.False(t, trust.disqualified(base))
}

// The bookkeeping only earns its keep if the fetch consults it: without the
// wiring the same useless webseed is re-requested once per file.
func TestADisqualifiedWebseedIsNoLongerRequested(t *testing.T) {
	wrongGeneration := metainfoOverContent(t, "f", []byte("the other branch's bytes"))
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write(wrongGeneration.InfoBytes)
	}))
	t.Cleanup(srv.Close)

	d := &Downloader{
		cfg:                &downloadercfg.Cfg{WebSeedUrls: []string{srv.URL + "/"}},
		logger:             log.New(),
		metainfoHttpClient: srv.Client(),
	}
	wanted := metainfoOverContent(t, "f", []byte("this branch's bytes")).HashInfoBytes()
	require.NotEqual(t, wanted, wrongGeneration.HashInfoBytes(), "the two generations must differ")

	for i := range webseedMismatchesBeforeDisqualified + 5 {
		_, err := d.fetchMetainfoFromWebseeds(t.Context(), "f", wanted)
		require.Error(t, err, "attempt %d", i)
	}
	require.Equal(t, int64(webseedMismatchesBeforeDisqualified), hits.Load(),
		"a webseed proven to serve another generation stops being asked")
}

// The old code left err nil on the mismatch path, so the caller logged
// "all webseed urls failed. last error: %!w(<nil>)" and never named the cause.
func TestAMismatchIsNamedInTheError(t *testing.T) {
	wrongGeneration := metainfoOverContent(t, "f", []byte("the other branch's bytes"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(wrongGeneration.InfoBytes)
	}))
	t.Cleanup(srv.Close)

	d := &Downloader{
		cfg:                &downloadercfg.Cfg{WebSeedUrls: []string{srv.URL + "/"}},
		logger:             log.New(),
		metainfoHttpClient: srv.Client(),
	}
	_, err := d.fetchMetainfoFromWebseeds(t.Context(), "f", metainfo.Hash{})
	require.ErrorContains(t, err, "infohash mismatch")
	require.NotContains(t, err.Error(), "%!w", "the error must not wrap a nil")
}
