//go:build !linux

package execmodule

import "time"

func exec0ThreadUsage() (time.Duration, int64) { return 0, 0 }
