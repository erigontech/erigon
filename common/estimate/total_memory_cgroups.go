//go:build linux

/*
https://github.com/raulk/go-watchdog
https://github.com/elee1766/go-watchdog

The MIT License (MIT)

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.
*/

package estimate

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/containerd/cgroups/v3"
	"github.com/containerd/cgroups/v3/cgroup1"
	"github.com/containerd/cgroups/v3/cgroup2"
)

// cgroupsMemoryLimit will try to discover
// the memory limit from the cgroup of the process (derived from /proc/self/cgroup).
// With cgroup v1 it uses the root cgroup path if the PID == 1 (which indicates that
// the process is running in a container).
//
// Memory usage is calculated by querying the cgroup stats.
//
// This function will return an error immediately if the OS does not support cgroups,
// or if another error occurs during initialization.
func cgroupsMemoryLimit() (uint64, error) {
	return cgroupsMemoryLimitForMode(cgroups.Mode(), cgroupsV1MemoryLimit, cgroupsV2MemoryLimit)
}

func cgroupsMemoryLimitForMode(mode cgroups.CGMode, v1Limit, v2Limit func() (uint64, error)) (uint64, error) {
	switch mode {
	case cgroups.Unified:
		return v2Limit()
	case cgroups.Legacy, cgroups.Hybrid:
		return v1Limit()
	case cgroups.Unavailable:
		fallthrough
	default:
		return 0, errors.New("cgroups not supported in this environment")
	}
}

func cgroupsV1MemoryLimit() (uint64, error) {
	// use self path unless our PID is 1, in which case we're running inside
	// a container and our limits are in the root path.
	path := cgroup1.NestedPath("")
	if pid := os.Getpid(); pid == 1 {
		path = cgroup1.RootPath
	}

	cgroup, err := cgroup1.Load(path, cgroup1.WithHiearchy(func() ([]cgroup1.Subsystem, error) {
		system, err := cgroup1.Default()
		if err != nil {
			return nil, err
		}
		var out []cgroup1.Subsystem
		for _, v := range system {
			if v.Name() == cgroup1.Memory {
				out = append(out, v)
			}
		}
		return out, nil
	}))
	if err != nil {
		return 0, fmt.Errorf("failed to load cgroup1 for process: %w", err)
	}

	if stat, err := cgroup.Stat(); err != nil {
		return 0, fmt.Errorf("failed to load memory cgroup1 stats: %w", err)
	} else if stat.Memory == nil || stat.Memory.Usage == nil {
		return 0, errors.New("cgroup1 memory stats are nil; aborting")
	} else {
		return stat.Memory.Usage.Limit, nil
	}
}

func cgroupsV2MemoryLimit() (uint64, error) {
	pid := os.Getpid()
	path, err := cgroup2.PidGroupPath(pid)
	if err != nil {
		return 0, fmt.Errorf("failed to load cgroup2 path for process pid %d: %w", pid, err)
	}

	cgroup, err := cgroup2.Load(path)
	if err != nil {
		return 0, fmt.Errorf("failed to load cgroup2 for process: %w", err)
	}

	if stat, err := cgroup.Stat(); err != nil {
		return 0, fmt.Errorf("failed to load cgroup2 memory stats: %w", err)
	} else if stat.Memory == nil {
		return 0, errors.New("cgroup2 memory stats are nil; aborting")
	} else {
		return stat.Memory.UsageLimit, nil
	}
}

// cgroupsPageCacheMemoryLimit is the lowest cgroup v2 memory.max or memory.high from the process cgroup up to
// the mount root: a parent limit also caps every child, and the kernel reclaims page cache at memory.high too.
// leaf is the cgroupsMemoryLimit result, the only cgroup limit with cgroup v1.
func cgroupsPageCacheMemoryLimit(leaf uint64) (uint64, error) {
	if cgroups.Mode() != cgroups.Unified {
		return leaf, nil
	}
	pid := os.Getpid()
	group, err := cgroup2.PidGroupPath(pid)
	if err != nil {
		return 0, fmt.Errorf("failed to load cgroup2 path for process pid %d: %w", pid, err)
	}
	mountinfo, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return 0, err
	}
	return cgroupV2MemoryLimit(string(mountinfo), "/sys/fs/cgroup", group, leaf)
}

// cgroupV2MemoryLimit walks from group up to the root of the cgroup2 mount at mountpoint. The mount can be
// rooted at a subtree of the hierarchy, so group is first made relative to that root. leaf, read at
// mountpoint+group, counts only when the mount shows the whole hierarchy: otherwise that path is another group.
// A file that cannot be read does not drop the limits read from the other files or leaf.
func cgroupV2MemoryLimit(mountinfo, mountpoint, group string, leaf uint64) (uint64, error) {
	root := ""
	for line := range strings.Lines(mountinfo) {
		fields := strings.Split(strings.TrimSuffix(line, "\n"), " ") // strings.Fields would also split at unescaped non-ASCII spaces
		if sep := slices.Index(fields, "-"); sep > 4 && sep+1 < len(fields) && unescapeMountinfo(fields[4]) == mountpoint && fields[sep+1] == "cgroup2" {
			root = unescapeMountinfo(fields[3])
		}
	}
	if root == "" {
		return 0, fmt.Errorf("no cgroup2 mount at %s", mountpoint)
	}
	rel, err := filepath.Rel(root, group)
	if err != nil || rel == ".." || strings.HasPrefix(rel, "../") {
		return 0, fmt.Errorf("cgroup %s is outside the cgroup2 mount root %s", group, root)
	}

	limit := uint64(0) // memoryBound skips 0 as no limit found
	if root == "/" {
		limit = leaf
	}
	var readErr error
	for dir := filepath.Join(mountpoint, rel); ; dir = filepath.Dir(dir) {
		for _, file := range []string{"memory.max", "memory.high"} {
			raw, err := os.ReadFile(filepath.Join(dir, file))
			switch {
			case errors.Is(err, fs.ErrNotExist): // the memory controller is not enabled on this level
			case err != nil:
				readErr = err
			case strings.TrimSpace(string(raw)) == "max":
				limit = memoryBound(limit, math.MaxUint64)
			default:
				v, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
				if err != nil {
					readErr = fmt.Errorf("cgroup2 %s in %s: %w", file, dir, err)
					continue
				}
				limit = memoryBound(limit, max(v, 1)) // a limit of 0 must not read as no limit
			}
		}
		if len(dir) <= len(mountpoint) {
			break
		}
	}
	if limit == 0 {
		return 0, errors.Join(fmt.Errorf("no cgroup2 memory limit from %s up to %s", group, mountpoint), readErr)
	}
	return limit, nil
}

// unescapeMountinfo decodes the octal escapes (\040 for a space) the kernel writes in /proc/self/mountinfo paths.
func unescapeMountinfo(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if c, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(c))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
