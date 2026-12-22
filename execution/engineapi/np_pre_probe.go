package engineapi

import (
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
)

// npPre (probe only, NEWPAYLOAD_PHASES=true) logs the time between steps of one newPayload call.
var npPre = &npPreProbe{on: dbg.EnvBool("NEWPAYLOAD_PHASES", false)}

type npPreProbe struct {
	on          bool
	first, last time.Time
	parts       []any
}

func (p *npPreProbe) start() {
	if !p.on {
		return
	}
	p.first, p.last, p.parts = time.Now(), time.Now(), p.parts[:0]
}

func (p *npPreProbe) mark(name string) {
	if !p.on || p.first.IsZero() {
		return
	}
	now := time.Now()
	p.parts = append(p.parts, name, now.Sub(p.last))
	p.last = now
}

func (p *npPreProbe) done(logger log.Logger) {
	if !p.on || p.first.IsZero() {
		return
	}
	p.mark("rest")
	logger.Info("[np-phase] pre", append(p.parts, "total", time.Since(p.first))...)
	p.first = time.Time{}
}
