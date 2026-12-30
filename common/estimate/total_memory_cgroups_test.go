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

// cgroup2Mountinfo escapes spaces in paths as \040, as the kernel does in /proc/self/mountinfo.
func cgroup2Mountinfo(root, mountpoint string) string {
	escape := strings.NewReplacer(" ", `\040`).Replace
	return fmt.Sprintf("24 1 0:22 / /proc rw - proc proc rw\n30 24 0:26 %s %s rw,nosuid shared:4 - cgroup2 cgroup2 rw\n", escape(root), escape(mountpoint))
}

func writeMemoryHigh(t *testing.T, mountpoint, group, limit string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(mountpoint, group, "memory.high"), []byte(limit+"\n"), 0o644))
}

func setMemoryMax(t *testing.T, mountpoint, group, limit string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, group), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(mountpoint, group, "memory.max"), []byte(limit+"\n"), 0o644))
}

func TestCgroupV2MemoryLimitTakesLowestAncestor(t *testing.T) {
	mountpoint := t.TempDir()
	setMemoryMax(t, mountpoint, "a", "1000")
	setMemoryMax(t, mountpoint, "a/b", "max")
	setMemoryMax(t, mountpoint, "a/b/c", "5000")
	setMemoryMax(t, mountpoint, "d", "max")
	setMemoryMax(t, mountpoint, "e", "5000")
	setMemoryMax(t, mountpoint, "e/f", "1000")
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
		got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, tc.group)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, tc.group)
	}
}

func TestCgroupV2MemoryLimitMountRootedAtSubtree(t *testing.T) {
	mountpoint := t.TempDir()
	setMemoryMax(t, mountpoint, "", "5000")
	setMemoryMax(t, mountpoint, "job", "1000")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/parent", mountpoint), mountpoint, "/parent/job")
	require.NoError(t, err)
	require.Equal(t, uint64(1000), got)

	_, err = cgroupV2MemoryLimit(cgroup2Mountinfo("/parent", mountpoint), mountpoint, "/other/job")
	require.Error(t, err, "a cgroup outside the mount")
}

func TestCgroupV2MemoryLimitReadErrorKeepsOtherLimits(t *testing.T) {
	mountpoint := t.TempDir()
	setMemoryMax(t, mountpoint, "a/b", "5000")
	require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, "a", "memory.max"), 0o755)) // read fails with EISDIR
	writeMemoryHigh(t, mountpoint, "a", "1000")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a/b")
	require.NoError(t, err)
	require.Equal(t, uint64(1000), got)
}

func TestCgroupV2MemoryLimitUnreadable(t *testing.T) {
	mountpoint := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, "a", "memory.max"), 0o755)) // read fails with EISDIR

	_, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a")
	require.ErrorIs(t, err, syscall.EISDIR)
}

func TestCgroupV2MemoryLimitZeroIsALimit(t *testing.T) {
	mountpoint := t.TempDir()
	setMemoryMax(t, mountpoint, "a", "5000")
	writeMemoryHigh(t, mountpoint, "a", "0")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a")
	require.NoError(t, err)
	require.NotZero(t, got, "zero reads as a failed probe in memoryBound")
	require.Less(t, got, uint64(5000))
}

func TestCgroupV2MemoryLimitPathsWithSpaces(t *testing.T) {
	mountpoint := filepath.Join(t.TempDir(), "cgroup mount")
	setMemoryMax(t, mountpoint, "", "5000")
	setMemoryMax(t, mountpoint, "my job", "1000")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/my parent", mountpoint), mountpoint, "/my parent/my job")
	require.NoError(t, err)
	require.Equal(t, uint64(1000), got)
}

func TestCgroupV2MemoryLimitTakesMemoryHigh(t *testing.T) {
	mountpoint := t.TempDir()
	setMemoryMax(t, mountpoint, "a", "max")
	writeMemoryHigh(t, mountpoint, "a", "1000")
	setMemoryMax(t, mountpoint, "a/b", "5000")
	writeMemoryHigh(t, mountpoint, "a/b", "max")

	got, err := cgroupV2MemoryLimit(cgroup2Mountinfo("/", mountpoint), mountpoint, "/a/b")
	require.NoError(t, err)
	require.Equal(t, uint64(1000), got)
}
