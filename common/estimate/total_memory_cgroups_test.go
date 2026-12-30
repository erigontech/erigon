//go:build linux

package estimate

import (
	"math"
	"os"
	"path/filepath"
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

func TestCgroupV2MemoryLimitTakesLowestAncestor(t *testing.T) {
	mountpoint := t.TempDir()
	setLimit := func(group, limit string) {
		require.NoError(t, os.MkdirAll(filepath.Join(mountpoint, group), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(mountpoint, group, "memory.max"), []byte(limit+"\n"), 0o644))
	}
	setLimit("a", "1000")
	setLimit("a/b", "max")
	setLimit("a/b/c", "5000")
	setLimit("d", "max")

	for _, tc := range []struct {
		group string
		want  uint64
	}{
		{"/a/b/c", 1000},
		{"/a", 1000},
		{"/d", math.MaxUint64},
	} {
		got, err := cgroupV2MemoryLimit(mountpoint, tc.group)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, tc.group)
	}
}
