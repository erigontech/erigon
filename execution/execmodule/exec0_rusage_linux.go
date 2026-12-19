package execmodule

import (
	"syscall"
	"time"
)

// exec0ThreadUsage returns CPU time and major faults of the calling OS thread.
func exec0ThreadUsage() (time.Duration, int64) {
	var ru syscall.Rusage
	if syscall.Getrusage(1 /* RUSAGE_THREAD */, &ru) != nil {
		return 0, 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano()), ru.Majflt
}
