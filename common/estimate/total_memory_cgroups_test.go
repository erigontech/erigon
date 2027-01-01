//go:build linux

package estimate

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/containerd/cgroups/v3"
	"github.com/stretchr/testify/require"
)

// In hybrid mode the memory controller is mounted as cgroup v1.
func TestCgroupsMemoryLimitForMode(t *testing.T) {
	v1 := func() (uint64, error) { return 1, nil }
	v2 := func() (uint64, error) { return 2, nil }
	for _, tc := range []struct {
		name string
		mode cgroups.CGMode
		want uint64
	}{
		{"legacy", cgroups.Legacy, 1},
		{"hybrid", cgroups.Hybrid, 1},
		{"unified", cgroups.Unified, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := cgroupsMemoryLimitForMode(tc.mode, v1, v2)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// cgroup2Mountinfo escapes paths as the kernel does in /proc/self/mountinfo.
func cgroup2Mountinfo(root, mountpoint string) string {
	escape := strings.NewReplacer(`\`, `\134`, " ", `\040`, "\t", `\011`, "\n", `\012`).Replace
	return fmt.Sprintf("24 1 0:22 / /proc rw - proc proc rw\n30 24 0:26 %s %s rw,nosuid shared:4 - cgroup2 cgroup2 rw\n", escape(root), escape(mountpoint))
}

func writeCgroupFile(t *testing.T, mountpoint, group, file, value string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, group), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(mountpoint, group, file), []byte(value+"\n"), 0o644))
}

func TestCgroupV2MemoryLimitTakesLowestAncestor(t *testing.T) {
	mountpoint := t.TempDir()
	writeCgroupFile(t, mountpoint, "a", "memory.max", "1000")
	writeCgroupFile(t, mountpoint, "a/b", "memory.max", "max")
	writeCgroupFile(t, mountpoint, "a/b/c", "memory.max", "5000")
	writeCgroupFile(t, mountpoint, "d", "memory.max", "max")
	writeCgroupFile(t, mountpoint, "e", "memory.max", "5000")
	writeCgroupFile(t, mountpoint, "e/f", "memory.max", "1000")
	require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, "e", "f", "no-memory-controller"), 0o755))

	for _, tc := range []struct {
		group string
		want  uint64
	}{
		{"/a/b/c", 1000},
		{"/a", 1000},
		{"/d", math.MaxUint64},
		{"/e/f", 1000},
		{"/e/f/no-memory-controller", 1000},
	} {
		got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, tc.group, 0)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, tc.group)
	}
}

// The leaf probe reads mountpoint+group, which is another group when the mount is rooted at a subtree.
func TestCgroupV2MemoryLimitMountRootedAtSubtree(t *testing.T) {
	mountpoint := t.TempDir()
	writeCgroupFile(t, mountpoint, "", "memory.max", "5000")
	writeCgroupFile(t, mountpoint, "job", "memory.max", "1000")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/parent", mountpoint), mountpoint, "/parent/job", 10)
	require.NoError(t, err)
	require.Equal(t, uint64(1000), got)

	_, err = cgroupV2MemoryLimit(cgroup2Mountinfo("/parent", mountpoint), mountpoint, "/other/job", 10)
	require.Error(t, err, "a cgroup outside the mount")
}

func TestCgroupV2MemoryLimitKeepsTheLeafAtTheHierarchyRoot(t *testing.T) {
	mountpoint := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, "a", "memory.max"), 0o755)) // read fails with EISDIR
	writeCgroupFile(t, mountpoint, "a", "memory.high", "max")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a", 4000)
	require.NoError(t, err)
	require.Equal(t, uint64(4000), got)
}

func TestCgroupV2MemoryLimitReadErrorKeepsOtherLimits(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		beforeError, afterError string
	}{
		{"lower limit read before the error", "1000", "5000"},
		{"lower limit read after the error", "5000", "1000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mountpoint := t.TempDir()
			writeCgroupFile(t, mountpoint, "a/b", "memory.max", tc.beforeError)
			require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, "a", "memory.max"), 0o755)) // read fails with EISDIR
			writeCgroupFile(t, mountpoint, "a", "memory.high", tc.afterError)

			got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a/b", 0)
			require.NoError(t, err)
			require.Equal(t, uint64(1000), got)
		})
	}
}

func TestCgroupV2MemoryLimitUnreadable(t *testing.T) {
	mountpoint := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, "a", "memory.max"), 0o755)) // read fails with EISDIR

	_, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a", 0)
	require.ErrorIs(t, err, syscall.EISDIR)
}

func TestCgroupV2MemoryLimitZeroIsALimit(t *testing.T) {
	mountpoint := t.TempDir()
	writeCgroupFile(t, mountpoint, "a", "memory.max", "5000")
	writeCgroupFile(t, mountpoint, "a", "memory.high", "0")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a", 0)
	require.NoError(t, err)
	require.NotZero(t, got, "zero reads as a failed probe in memoryBound")
	require.Less(t, got, uint64(5000))
}

func TestCgroupV2MemoryLimitEscapedPaths(t *testing.T) {
	mountpoint := filepath.Join(t.TempDir(), "cgroup mount")
	writeCgroupFile(t, mountpoint, "", "memory.max", "5000")
	writeCgroupFile(t, mountpoint, "my job", "memory.max", "1000")

	for _, root := range []string{"/my parent", "/my\u00a0parent", `/my\101parent`} {
		got, err := cgroupV2MemoryLimit(cgroup2Mountinfo(root, mountpoint), mountpoint, root+"/my job", 0)
		require.NoError(t, err, root)
		require.Equal(t, uint64(1000), got, root)
	}
}

func TestCgroupV2MemoryLimitTakesMemoryHigh(t *testing.T) {
	mountpoint := t.TempDir()
	writeCgroupFile(t, mountpoint, "a", "memory.max", "max")
	writeCgroupFile(t, mountpoint, "a", "memory.high", "1000")
	writeCgroupFile(t, mountpoint, "a/b", "memory.max", "5000")
	writeCgroupFile(t, mountpoint, "a/b", "memory.high", "max")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a/b", 0)
	require.NoError(t, err)
	require.Equal(t, uint64(1000), got)
}
