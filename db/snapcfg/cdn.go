package snapcfg

import (
	"fmt"
	"maps"
	"net/http"
)

// SnapshotSource selects which CDN to fetch preverified snapshot TOMLs from.
type SnapshotSource int

const (
	Github SnapshotSource = 0
	R2     SnapshotSource = 1
)

// cloudflareHeaders are required for R2 CDN access.
var cloudflareHeaders = http.Header{
	"lsjdjwcush6jbnjj3jnjscoscisoc5s": []string{"I%OSJDNFKE783DDHHJD873EFSIVNI7384R78SSJBJBCCJBC32JABBJCBJK45"},
}

// InsertCloudflareHeaders copies the R2 CDN headers into req.
func InsertCloudflareHeaders(req *http.Request) {
	maps.Copy(req.Header, cloudflareHeaders)
}

// ChainTomlR2URL returns the R2 CDN URL for a chain's snapshot TOML.
func ChainTomlR2URL(branch, chain string) string {
	return fmt.Sprintf("https://erigon-snapshots.erigon.network/%s/%s.toml", branch, chain)
}

// WebseedTomlGitHubURL returns the GitHub raw URL of a chain's webseed list on a snapshot branch.
func WebseedTomlGitHubURL(branch, chain string) string {
	return fmt.Sprintf("https://raw.githubusercontent.com/erigontech/erigon-snapshot/%s/webseed/%s.toml", branch, chain)
}

// ChainTomlGitHubURL returns the GitHub raw URL for a chain's snapshot TOML.
func ChainTomlGitHubURL(branch, chain string) string {
	return fmt.Sprintf("https://raw.githubusercontent.com/erigontech/erigon-snapshot/%s/%s.toml", branch, chain)
}

// httpStatusError is a non-OK HTTP response. The status code is kept so a
// caller can tell a file that is absent from one it could not read.
type httpStatusError struct {
	url    string
	code   int
	status string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("failed to fetch %q: status code %d %s", e.url, e.code, e.status)
}

// transient reports whether retrying the request could succeed.
func (e *httpStatusError) transient() bool {
	return e.code == http.StatusRequestTimeout || e.code == http.StatusTooManyRequests || e.code >= 500
}
