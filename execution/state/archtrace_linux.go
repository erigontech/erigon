package state

import (
	"time"

	"golang.org/x/sys/unix"
)

func threadUsage() TraceIO {
	var ru unix.Rusage
	if unix.Getrusage(unix.RUSAGE_THREAD, &ru) != nil {
		return TraceIO{}
	}
	return TraceIO{CPU: time.Duration(ru.Utime.Nano() + ru.Stime.Nano()), Maj: ru.Majflt, Min: ru.Minflt}
}
