package forkchoice

import (
	"math"
	"sync"

	"github.com/erigontech/erigon/common"
)

const (
	payloadPresentBit = 1 << 31
	messagePresentBit = 1 << 30
	maxCompactSlot    = messagePresentBit - 1
)

// compactLatestMessage is a LatestMessage whose Epoch fits in 32 bits and Slot in
// 30 bits. The top two bits of slotAndPayload hold PayloadPresent and a marker
// that the entry is set, so absence is one bit test.
type compactLatestMessage struct {
	Root           common.Hash
	Epoch          uint32
	slotAndPayload uint32
}

// latestMessagesStore tracks each validator's latest attestation vote by
// validator index. Only the zero LatestMessage means "no vote seen".
//
// Messages with an Epoch above MaxUint32 or a Slot above maxCompactSlot live in
// overflow, and their compact entry stays zero. An entry is present when its
// compact value is non-zero or overflow holds it.
type latestMessagesStore struct {
	messages []compactLatestMessage // len is the logical length, cap is the reserved size
	overflow map[int]LatestMessage
	mu       sync.RWMutex
}

const minLatestMessagesSlack = 64

func latestMessagesCapacity(need int) int {
	return need + max(need/16, minLatestMessagesSlack)
}

func newLatestMessagesStore(size int) *latestMessagesStore {
	return &latestMessagesStore{messages: make([]compactLatestMessage, size, latestMessagesCapacity(size))}
}

func (l *latestMessagesStore) grow(need int) {
	if need <= cap(l.messages) {
		l.messages = l.messages[:need]
		return
	}
	messages := make([]compactLatestMessage, need, latestMessagesCapacity(need))
	copy(messages, l.messages)
	l.messages = messages
}

func (l *latestMessagesStore) set(idx int, m LatestMessage) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if idx >= len(l.messages) {
		l.grow(idx + 1)
	}
	if l.overflow != nil {
		delete(l.overflow, idx)
		if len(l.overflow) == 0 {
			l.overflow = nil
		}
	}
	if m.Epoch > math.MaxUint32 || m.Slot > maxCompactSlot {
		if l.overflow == nil {
			l.overflow = make(map[int]LatestMessage)
		}
		l.overflow[idx] = m
		l.messages[idx] = compactLatestMessage{}
		return
	}
	if m == (LatestMessage{}) {
		l.messages[idx] = compactLatestMessage{}
		return
	}
	slotAndPayload := uint32(m.Slot) | messagePresentBit
	if m.PayloadPresent {
		slotAndPayload |= payloadPresentBit
	}
	l.messages[idx] = compactLatestMessage{Root: m.Root, Epoch: uint32(m.Epoch), slotAndPayload: slotAndPayload}
}

func (l *latestMessagesStore) overflowGet(idx int) (LatestMessage, bool) {
	m, ok := l.overflow[idx]
	return m, ok
}

func (l *latestMessagesStore) get(idx int) (LatestMessage, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return latestMessagesView{l}.get(idx)
}

func (l *latestMessagesStore) latestMessagesCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.messages)
}

// latestMessagesView reads the store without locking; it is valid until the
// release function returned by readView is called.
type latestMessagesView struct{ l *latestMessagesStore }

func (l *latestMessagesStore) readView() (latestMessagesView, func()) {
	l.mu.RLock()
	return latestMessagesView{l}, l.mu.RUnlock
}

func (v latestMessagesView) len() int { return len(v.l.messages) }

func (v latestMessagesView) get(idx int) (LatestMessage, bool) {
	if uint(idx) < uint(len(v.l.messages)) {
		if c := &v.l.messages[idx]; c.slotAndPayload&messagePresentBit != 0 {
			return LatestMessage{
				Epoch:          uint64(c.Epoch),
				Slot:           uint64(c.slotAndPayload) & maxCompactSlot,
				Root:           c.Root,
				PayloadPresent: c.slotAndPayload>>31 != 0,
			}, true
		}
	}
	return v.l.overflowGet(idx)
}
