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

package compose

import (
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/eez/compose/composepb"
)

// MaxUnacknowledged bounds the outcome and dispose frames kept for one
// composer process.
const MaxUnacknowledged = 1024

// outbox holds one session's outcome and dispose frames in sequence order,
// each until its composer process acknowledges it, so that a resubscription
// gets them again. One past MaxUnacknowledged is refused: the process missed
// decisions nothing can replay, and its session goes with every frame.
type outbox struct {
	// numbering is unique within the sequencer process.
	numbering uint64
	frames    []*composepb.Frame
	// last is the sequence number of the last frame pushed; the first is 1.
	last uint64
}

// push appends f, of rollupID, numbers it and returns its sequence number;
// false once MaxUnacknowledged frames await their acknowledgement.
func (o *outbox) push(rollupID uint64, f *composepb.Frame) (uint64, bool) {
	if len(o.frames) >= MaxUnacknowledged {
		return 0, false
	}
	o.last++
	seq := o.last
	f.RollupId, f.Seq = &rollupID, &seq
	o.frames = append(o.frames, f)
	return seq, true
}

// acknowledge drops the frames of numbering through through; false when
// numbering is not the outbox's.
func (o *outbox) acknowledge(numbering, through uint64) bool {
	if o.numbering != numbering {
		return false
	}
	i := 0
	for i < len(o.frames) && o.frames[i].GetSeq() <= through {
		i++
	}
	o.frames = o.frames[i:]
	return true
}

// after returns copies of the unacknowledged frames after sequence number
// after, in order.
func (o *outbox) after(after uint64) []*composepb.Frame {
	var out []*composepb.Frame
	for _, f := range o.frames {
		if f.GetSeq() > after {
			out = append(out, proto.Clone(f).(*composepb.Frame))
		}
	}
	return out
}
