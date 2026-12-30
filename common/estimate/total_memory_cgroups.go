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
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/containerd/cgroups/v3"
	"github.com/containerd/cgroups/v3/cgroup1"
	"github.com/containerd/cgroups/v3/cgroup2"
)

// cgroupsMemoryLimit will try to discover
// the memory limit from the cgroup of the process (derived from /proc/self/cgroup),
// or from the root cgroup path if the PID == 1 (which indicates that the process
// is running in a container).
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
	group, err := cgroup2.PidGroupPath(pid)
	if err != nil {
		return 0, fmt.Errorf("failed to load cgroup2 path for process pid %d: %w", pid, err)
	}
	return cgroupV2MemoryLimit("/sys/fs/cgroup", group)
}

// cgroupV2MemoryLimit takes the lowest memory.max from group up to the mountpoint: a parent limit also caps
// every child.
func cgroupV2MemoryLimit(mountpoint, group string) (uint64, error) {
	limit, found := uint64(math.MaxUint64), false
	for dir := filepath.Join(mountpoint, group); ; dir = filepath.Dir(dir) {
		if raw, err := os.ReadFile(filepath.Join(dir, "memory.max")); err == nil {
			found = true
			if s := strings.TrimSpace(string(raw)); s != "max" {
				v, err := strconv.ParseUint(s, 10, 64)
				if err != nil {
					return 0, fmt.Errorf("cgroup2 memory.max in %s: %w", dir, err)
				}
				limit = min(limit, v)
			}
		}
		if len(dir) <= len(mountpoint) {
			break
		}
	}
	if !found {
		return 0, fmt.Errorf("no cgroup2 memory.max from %s up to %s", group, mountpoint)
	}
	return limit, nil
}
