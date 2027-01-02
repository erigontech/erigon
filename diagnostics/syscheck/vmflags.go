// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package syscheck

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/erigontech/erigon/common/log/v3"
)

// Mapping is one file-backed VMA of this process and its readahead hint.
type Mapping struct {
	Path       string `json:"path"`
	Start      uint64 `json:"-"` // load addresses stay off the unauthenticated endpoint
	End        uint64 `json:"-"`
	Random     bool   `json:"random"`     // VM_RAND_READ — MADV_RANDOM
	Sequential bool   `json:"sequential"` // VM_SEQ_READ  — MADV_SEQUENTIAL
	// RssBytes is what this mapping holds in page cache. The VMA spans the whole
	// file, so it is Rss — not End-Start — that says what a wrong advice costs.
	RssBytes uint64 `json:"rssBytes"`
}

func (m Mapping) Advice() string {
	switch {
	case m.Random:
		return "random"
	case m.Sequential:
		return "sequential"
	default:
		return "normal"
	}
}

// PathGroup is every VMA of one file. More than one mapping means a second
// mmap of the same fd is live — a SequentialView that is open, or leaked.
type PathGroup struct {
	Path     string    `json:"path"`
	Mappings []Mapping `json:"mappings"` // address order
	RssBytes uint64    `json:"rssBytes"` // sum of the mappings, for ranking
}

// Advices renders one advice=rss pair per mapping. Per-mapping, because the
// VMAs of one file hold different resident sets and the sum hides which is which.
func (g PathGroup) Advices() string {
	var b strings.Builder
	for i, m := range g.Mappings {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=%dkB", m.Advice(), m.RssBytes/1024)
	}
	return b.String()
}

// smapsLock keeps parallel requests from walking the page tables at the same time.
var smapsLock sync.Mutex

// FileMappings lists this process's file-backed mappings. Linux only — madvise
// state lives in VmFlags, which no other platform exposes; elsewhere it returns
// nil. Reading smaps walks page tables per VMA, so call it on demand, not in a loop.
func FileMappings() ([]Mapping, error) {
	if runtime.GOOS != "linux" {
		return nil, nil
	}
	smapsLock.Lock()
	defer smapsLock.Unlock()
	f, err := os.Open("/proc/self/smaps")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseSmaps(f)
}

// NonRandomUnder returns the files under pathPrefix that lost MADV_RANDOM or have a
// sequential mapping, ranked by resident bytes. Empty on non-Linux.
func NonRandomUnder(pathPrefix string) ([]PathGroup, error) {
	all, err := FileMappings()
	if err != nil {
		return nil, err
	}
	prefixes, err := resolvePrefix(pathPrefix)
	if err != nil {
		return nil, err
	}
	return nonRandomGroups(all, prefixes...), nil
}

// resolvePrefix returns the real path of pathPrefix and of every symlink directly in it,
// because smaps reports the resolved path of a mapping.
func resolvePrefix(pathPrefix string) ([]string, error) {
	if pathPrefix == "" {
		return nil, nil
	}
	root, err := filepath.EvalSymlinks(pathPrefix)
	if err != nil {
		return nil, err
	}
	prefixes := []string{root}
	entries, _ := os.ReadDir(root) // a prefix may also be a file
	for _, e := range entries {
		if e.Type()&os.ModeSymlink == 0 {
			continue
		}
		if target, err := filepath.EvalSymlinks(filepath.Join(root, e.Name())); err == nil {
			prefixes = append(prefixes, target)
		}
	}
	return prefixes, nil
}

// isUnder reports whether path is one of prefixes or inside one. No prefix matches every path.
func isUnder(path string, prefixes []string) bool {
	return len(prefixes) == 0 || slices.ContainsFunc(prefixes, func(p string) bool {
		rest, ok := strings.CutPrefix(path, p)
		return ok && (p == "" || rest == "" || os.IsPathSeparator(rest[0]))
	})
}

// LogNonRandomFileMappings logs every file-backed mapping under pathPrefix that is
// not MADV_RANDOM. An empty prefix reports all of them.
func LogNonRandomFileMappings(logger log.Logger, pathPrefix string) {
	all, err := FileMappings()
	if err != nil {
		logger.Warn("[mmap] cannot read /proc/self/smaps", "err", err)
		return
	}
	if all == nil {
		return
	}
	prefixes, err := resolvePrefix(pathPrefix)
	if err != nil {
		logger.Warn("[mmap] cannot resolve the path prefix", "prefix", pathPrefix, "err", err)
		return
	}
	var checked int
	for _, m := range all {
		if isUnder(m.Path, prefixes) {
			checked++
		}
	}
	bad := nonRandomGroups(all, prefixes...)
	if len(bad) == 0 {
		logger.Info("[mmap] all file mappings are MADV_RANDOM", "checked", checked, "prefix", pathPrefix)
		return
	}
	for _, g := range bad {
		logger.Warn("[mmap] not MADV_RANDOM", "file", g.Path, "maps", len(g.Mappings), "advice", g.Advices())
	}
	logger.Warn("[mmap] non-random files", "files", len(bad), "rssMb", nonRandomRssBytes(bad)/(1<<20), "ofMappings", checked, "prefix", pathPrefix)
}

// ServeFileMappings answers /debug/mmap with this process's file mappings that are
// not MADV_RANDOM. Optional query param `prefix` restricts to one path prefix;
// `all=true` adds an `all` field listing every file mapping regardless of advice.
func ServeFileMappings(w http.ResponseWriter, r *http.Request) {
	mappings, err := FileMappings()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp := struct {
		Supported bool        `json:"supported"`
		Total     int         `json:"total"`
		NonRandom []PathGroup `json:"nonRandom"`
		All       []PathGroup `json:"all,omitempty"`
	}{
		Supported: runtime.GOOS == "linux",
		Total:     len(mappings),
	}
	prefix := r.URL.Query().Get("prefix")
	prefixes, err := resolvePrefix(prefix)
	if err != nil {
		prefixes = []string{prefix}
	}
	resp.NonRandom = nonRandomGroups(mappings, prefixes...)
	if r.URL.Query().Get("all") == "true" {
		resp.All = allGroups(mappings, prefixes...)
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// nonRandomGroups returns one entry per file that has a sequential mapping or no random
// one. A plain mapping next to a random one is healthy: the torrent client maps the files
// it seeds without any advice. Every mapping of a file is included. Ranked by summed Rss.
func nonRandomGroups(all []Mapping, prefixes ...string) []PathGroup {
	return groupByPath(all, prefixes, func(g PathGroup) bool {
		return slices.ContainsFunc(g.Mappings, func(m Mapping) bool { return m.Sequential }) ||
			!slices.ContainsFunc(g.Mappings, func(m Mapping) bool { return m.Random })
	})
}

// allGroups is nonRandomGroups without the non-random filter.
func allGroups(all []Mapping, prefixes ...string) []PathGroup {
	return groupByPath(all, prefixes, nil)
}

// groupByPath collects the mappings under prefixes into one group per file,
// drops the groups keep rejects, and ranks the rest by summed Rss.
func groupByPath(all []Mapping, prefixes []string, keep func(PathGroup) bool) []PathGroup {
	byPath := map[string]*PathGroup{}
	var order []string
	for _, m := range all {
		if !isUnder(m.Path, prefixes) {
			continue
		}
		g, ok := byPath[m.Path]
		if !ok {
			g = &PathGroup{Path: m.Path}
			byPath[m.Path] = g
			order = append(order, m.Path)
		}
		g.Mappings = append(g.Mappings, m)
		g.RssBytes += m.RssBytes
	}
	out := make([]PathGroup, 0, len(order))
	for _, p := range order {
		g := byPath[p]
		if keep != nil && !keep(*g) {
			continue
		}
		out = append(out, *g)
	}
	slices.SortStableFunc(out, func(a, b PathGroup) int { return cmp.Compare(b.RssBytes, a.RssBytes) })
	return out
}

// nonRandomRssBytes is the resident cost of the wrong advice alone: the random
// mappings of an offending file are correctly advised and must not be counted.
func nonRandomRssBytes(groups []PathGroup) uint64 {
	var rss uint64
	for _, g := range groups {
		for _, m := range g.Mappings {
			if !m.Random {
				rss += m.RssBytes
			}
		}
	}
	return rss
}

// parseSmapsKB decodes a smaps size field, always reported as "<n> kB".
func parseSmapsKB(v string) uint64 {
	f := strings.Fields(v)
	if len(f) == 0 {
		return 0
	}
	n, err := strconv.ParseUint(f[0], 10, 64)
	if err != nil {
		return 0
	}
	return n * 1024
}

// parseSmaps reads /proc/<pid>/smaps: a header line per VMA followed by indented
// fields, of which only VmFlags matters here. Mappings without a real file path
// (anonymous, [heap], [stack], ...) are dropped.
func parseSmaps(r io.Reader) ([]Mapping, error) {
	var out []Mapping
	cur := -1
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for s.Scan() {
		line := s.Text()
		if rss, ok := strings.CutPrefix(line, "Rss:"); ok {
			if cur >= 0 {
				out[cur].RssBytes = parseSmapsKB(rss)
			}
			continue
		}
		if strings.HasPrefix(line, "VmFlags:") {
			if cur >= 0 {
				for fl := range strings.FieldsSeq(line[len("VmFlags:"):]) {
					switch fl {
					case "rr":
						out[cur].Random = true
					case "sr":
						out[cur].Sequential = true
					}
				}
			}
			continue
		}
		start, end, path, ok := parseSmapsHeader(line)
		if !ok {
			continue
		}
		cur = -1
		if !strings.HasPrefix(path, "/") {
			continue
		}
		out = append(out, Mapping{Path: path, Start: start, End: end})
		cur = len(out) - 1
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// parseSmapsHeader decodes `start-end perms offset dev inode [path]`. The path may
// contain spaces, so it is taken as the remainder after the inode field.
func parseSmapsHeader(line string) (start, end uint64, path string, ok bool) {
	dash := strings.IndexByte(line, '-')
	if dash <= 0 {
		return 0, 0, "", false
	}
	start, err := strconv.ParseUint(line[:dash], 16, 64)
	if err != nil {
		return 0, 0, "", false
	}
	rest := line[dash+1:]
	sp := strings.IndexByte(rest, ' ')
	if sp <= 0 {
		return 0, 0, "", false
	}
	end, err = strconv.ParseUint(rest[:sp], 16, 64)
	if err != nil {
		return 0, 0, "", false
	}
	// perms, offset, dev, inode — then everything left is the path
	rest = rest[sp+1:]
	for range 4 {
		rest = strings.TrimLeft(rest, " ")
		sp = strings.IndexByte(rest, ' ')
		if sp < 0 {
			return start, end, "", true
		}
		rest = rest[sp+1:]
	}
	return start, end, strings.TrimLeft(rest, " "), true
}
