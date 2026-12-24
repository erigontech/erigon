package downloader

import "sync"

// webseedMismatchesBeforeDisqualified is how many metainfo infohash
// mismatches, with no match in between, prove a webseed serves a different
// snapshot generation rather than holding one bad file.
const webseedMismatchesBeforeDisqualified = 3

// webseedTrust remembers which webseeds have served a metainfo whose infohash
// was the one asked for. A webseed that has only ever mismatched cannot serve
// this node: without this the same useless source is re-fetched once per file,
// and the generation-wide failure is rediscovered as a per-file timeout.
//
// The zero value is ready to use.
type webseedTrust struct {
	lock       sync.Mutex
	mismatches map[string]int
	matched    map[string]bool
}

// mismatch records a mismatch and reports whether it is the one that
// disqualifies base, so the caller can say so once rather than per file.
func (w *webseedTrust) mismatch(base string) bool {
	w.lock.Lock()
	defer w.lock.Unlock()
	if w.matched[base] || w.mismatches[base] >= webseedMismatchesBeforeDisqualified {
		return false
	}
	if w.mismatches == nil {
		w.mismatches = map[string]int{}
	}
	w.mismatches[base]++
	return w.mismatches[base] == webseedMismatchesBeforeDisqualified
}

// match records that base served the metainfo that was asked for.
func (w *webseedTrust) match(base string) {
	w.lock.Lock()
	defer w.lock.Unlock()
	if w.matched == nil {
		w.matched = map[string]bool{}
	}
	w.matched[base] = true
	delete(w.mismatches, base)
}

func (w *webseedTrust) disqualified(base string) bool {
	w.lock.Lock()
	defer w.lock.Unlock()
	return !w.matched[base] && w.mismatches[base] >= webseedMismatchesBeforeDisqualified
}
