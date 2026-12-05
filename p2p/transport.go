// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package p2p

import (
	"bytes"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/bitutil"
	"github.com/erigontech/erigon/common/pool"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/p2p/rlpx"
)

const (
	// total timeout for encryption handshake and protocol
	// handshake in both directions.
	handshakeTimeout = 5 * time.Second

	// This is the timeout for sending the disconnect reason.
	// This is shorter than the usual timeout because we don't want
	// to wait if the connection is known to be bad anyway.
	discWriteTimeout = 1 * time.Second
)

// rlpxTransport is the transport used by actual (non-test) connections.
// It wraps an RLPx connection with locks and read/write deadlines.
type rlpxTransport struct {
	rmu, wmu sync.Mutex
	wbuf     bytes.Buffer
	conn     *rlpx.Conn
}

func newRLPX(conn net.Conn, dialDest *ecdsa.PublicKey) transport {
	return &rlpxTransport{conn: rlpx.NewConn(conn, dialDest)}
}

func (t *rlpxTransport) ReadMsg() (Msg, error) {
	t.rmu.Lock()
	defer t.rmu.Unlock()

	var msg Msg
	err1 := t.conn.SetReadDeadline(time.Now().Add(frameReadTimeout))
	if err1 != nil {
		return msg, err1
	}
	code, data, wireSize, err := t.conn.Read()
	if err == nil {
		// Protocol messages are dispatched to subprotocol handlers asynchronously,
		// but package rlpx may reuse the returned 'data' buffer on the next call to
		// Read, so the payload must be copied off it. The copy destination comes
		// from a cycling pool and is returned by the message's final consumer via
		// Msg.Release, so the steady message rate does not allocate.
		buf := readMsgPool.Get(len(data))
		copy(buf, data)
		msg = Msg{
			ReceivedAt: time.Now(),
			Code:       code,
			Size:       uint32(len(buf)),
			meterSize:  uint32(wireSize),
			Data:       buf,
			pooled:     true,
		}
	}
	return msg, err
}

// readMsgPool recycles ReadMsg payload buffers. Floor sized for the steady
// per-connection message rate; larger block/body messages live in the
// GC-reclaimable reservoir rather than pinning memory.
var readMsgPool = pool.NewCycling(256, 64*1024, 16*1024*1024)

func (t *rlpxTransport) WriteMsg(msg Msg) error {
	t.wmu.Lock()
	defer t.wmu.Unlock()

	// Write the message. The payload is held by value on the Msg, so it is written
	// directly without a staging copy.
	if err := t.conn.SetWriteDeadline(time.Now().Add(frameWriteTimeout)); err != nil {
		return err
	}
	size, err := t.conn.Write(msg.Code, msg.Data)
	if err != nil {
		return err
	}

	// Set metrics
	msg.meterSize = size //nolint:govet
	return nil
}

func (t *rlpxTransport) close(err error) {
	t.wmu.Lock()
	defer t.wmu.Unlock()

	// Tell the remote end why we're disconnecting if possible.
	// We only bother doing this if the underlying connection supports
	// setting a timeout tough.
	if t.conn != nil {
		var r DiscReason
		if errors.As(err, &r) && r != DiscNetworkError {
			deadline := time.Now().Add(discWriteTimeout)
			if err := t.conn.SetWriteDeadline(deadline); err == nil {
				// Connection supports write deadline.
				t.wbuf.Reset()
				_ = DisconnectMessagePayloadEncode(&t.wbuf, r)
				t.conn.Write(discMsg, t.wbuf.Bytes()) //nolint:errcheck
			}
		}
	}
	t.conn.Close() //nolint:errcheck
}

func (t *rlpxTransport) doEncHandshake(prv *ecdsa.PrivateKey) (*ecdsa.PublicKey, error) {
	if err := t.conn.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return nil, err
	}
	return t.conn.Handshake(prv)
}

func (t *rlpxTransport) doProtoHandshake(our *protoHandshake) (their *protoHandshake, err error) {
	// Writing our handshake happens concurrently, we prefer
	// returning the handshake read error. If the remote side
	// disconnects us early with a valid reason, we should return it
	// as the error so it can be tracked elsewhere.
	werr := make(chan error, 1)
	go func() { werr <- Send(t, handshakeMsg, our) }()
	if their, err = readProtocolHandshake(t); err != nil {
		<-werr // make sure the write terminates too
		return nil, err
	}
	if err := <-werr; err != nil {
		return nil, fmt.Errorf("write error: %w", err)
	}
	// If the protocol version supports Snappy encoding, upgrade immediately
	t.conn.SetSnappy(their.Version >= snappyProtocolVersion)

	return their, nil
}

func readProtocolHandshake(rw MsgReader) (*protoHandshake, error) {
	msg, err := rw.ReadMsg()
	if err != nil {
		return nil, err
	}
	if msg.Size > baseProtocolMaxMsgSize {
		return nil, errors.New("message too big")
	}
	if msg.Code == discMsg {
		// Disconnect before protocol handshake is valid according to the
		// spec and we send it ourself if the post-handshake checks fail.
		reason, _ := DisconnectMessagePayloadDecode(msg.Data)
		return nil, reason
	}
	if msg.Code != handshakeMsg {
		return nil, fmt.Errorf("expected handshake, got %x", msg.Code)
	}
	var hs protoHandshake
	if err := msg.Decode(&hs); err != nil {
		return nil, err
	}
	if len(hs.Pubkey) != 64 || !bitutil.TestBytes(hs.Pubkey) {
		return nil, DiscInvalidIdentity
	}
	return &hs, nil
}

// maxDisconnectPayloadSize bounds how much of a disconnect message is read. A
// well-formed reason is a few bytes; the cap stops a peer from forcing a large
// allocation with an oversized final message.
const maxDisconnectPayloadSize = 100

func DisconnectMessagePayloadDecode(data []byte) (DiscReason, error) {
	if len(data) > maxDisconnectPayloadSize {
		data = data[:maxDisconnectPayloadSize]
	}
	if len(data) == 0 {
		return DiscRequested, nil
	}

	// Peers encode the reason as a single-element list [reason] or, against the
	// spec, as a bare integer, and some send it non-canonically. None of this is
	// actionable on a closing connection, so decode leniently and fall back to
	// DiscRequested rather than surfacing an error.
	var reasonList struct{ Reason DiscReason }
	if rlp.DecodeBytes(data, &reasonList) == nil {
		return reasonList.Reason, nil
	}
	var reason DiscReason
	if rlp.DecodeBytes(data, &reason) == nil {
		return reason, nil
	}
	return DiscRequested, nil
}

func DisconnectMessagePayloadEncode(writer io.Writer, reason DiscReason) error {
	return rlp.Encode(writer, []DiscReason{reason})
}
