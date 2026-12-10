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

package types

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/ssz"
)

const (
	frameReceiptFixed = 1 + 16 + 4
	txReceiptFixed    = 8 + 20 + 4
	frameLogFixed     = 20 + 4 + 4
	maxFrameLogTopics = 4
)

func (r *Receipt) appendFrameSSZ(dst []byte) ([]byte, error) {
	if r.Payer == nil || len(r.FrameReceipts) > FrameMaxCount {
		return nil, errors.New("invalid frame receipt payer or frame count")
	}
	dst = append(dst, basicSSZOption)
	dst = binary.LittleEndian.AppendUint64(dst, r.CumulativeGasUsed)
	dst = append(dst, r.Payer[:]...)
	dst = binary.LittleEndian.AppendUint32(dst, txReceiptFixed)
	return appendFrameSSZList(dst, len(r.FrameReceipts), func(buf []byte, i int) ([]byte, error) {
		return r.FrameReceipts[i].appendSSZ(buf)
	})
}

func (r *FrameReceipt) appendSSZ(dst []byte) ([]byte, error) {
	if r.Status > ReceiptStatusSkipped {
		return nil, errors.New("invalid frame receipt status")
	}
	dst = append(dst, basicSSZOption, byte(r.Status))
	dst = appendFrameGas(dst, r.GasUsed)
	dst = binary.LittleEndian.AppendUint32(dst, frameReceiptFixed)
	return appendFrameSSZList(dst, len(r.Logs), func(buf []byte, i int) ([]byte, error) {
		return appendFrameLog(buf, r.Logs[i])
	})
}

func appendFrameLog(dst []byte, log *Log) ([]byte, error) {
	if log == nil || len(log.Topics) > maxFrameLogTopics {
		return nil, errors.New("invalid frame receipt log")
	}
	dst = append(dst, log.Address[:]...)
	dst = binary.LittleEndian.AppendUint32(dst, frameLogFixed)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(frameLogFixed+32*len(log.Topics)))
	for _, topic := range log.Topics {
		dst = append(dst, topic[:]...)
	}
	return append(dst, log.Data...), nil
}

func decodeFrameLog(data []byte) (*Log, error) {
	if len(data) < frameLogFixed || binary.LittleEndian.Uint32(data[20:]) != frameLogFixed {
		return nil, ssz.ErrFirstOffset
	}
	end := binary.LittleEndian.Uint32(data[24:])
	if end < frameLogFixed || end > frameLogFixed+maxFrameLogTopics*32 || (end-frameLogFixed)%32 != 0 || uint64(end) > uint64(len(data)) {
		return nil, ssz.ErrBadOffset
	}
	log := &Log{Address: common.Address(data[:20]), Topics: make([]common.Hash, (end-frameLogFixed)/32), Data: bytes.Clone(data[end:])}
	for i := range log.Topics {
		log.Topics[i] = common.Hash(data[frameLogFixed+i*32:])
	}
	return log, nil
}

func (r *Receipt) decodeFrameSSZ(data []byte) error {
	if len(data) < 1+txReceiptFixed || data[0] != basicSSZOption || binary.LittleEndian.Uint32(data[29:]) != txReceiptFixed {
		return ssz.ErrFirstOffset
	}
	frames, err := readFrameSSZList(data[1+txReceiptFixed:], FrameMaxCount)
	if err != nil {
		return err
	}
	receipts := make([]FrameReceipt, frames.count)
	for i := range receipts {
		if err := receipts[i].decodeSSZ(frames.at(i)); err != nil {
			return err
		}
	}
	r.Type, r.CumulativeGasUsed = FrameTxType, binary.LittleEndian.Uint64(data[1:])
	r.Payer, r.FrameReceipts = new(common.Address(data[9:29])), receipts
	r.deriveFrameFields()
	r.Bloom = CreateBloom(Receipts{r})
	return nil
}

func (r *FrameReceipt) decodeSSZ(b []byte) error {
	if len(b) < 1+frameReceiptFixed || b[0] != basicSSZOption || uint64(b[1]) > ReceiptStatusSkipped || binary.LittleEndian.Uint32(b[18:]) != frameReceiptFixed {
		return errors.New("invalid SSZ frame receipt")
	}
	logs, err := readFrameSSZList(b[1+frameReceiptFixed:], math.MaxInt)
	if err != nil {
		return err
	}
	r.Status, r.GasUsed, r.Logs = uint64(b[1]), readFrameGas(b[2:18]), make(Logs, logs.count)
	for j := range r.Logs {
		if r.Logs[j], err = decodeFrameLog(logs.at(j)); err != nil {
			return err
		}
	}
	return nil
}

func (r *Receipt) frameReceiptRoot() ([32]byte, error) {
	if r.Payer == nil || len(r.FrameReceipts) > FrameMaxCount {
		return [32]byte{}, errors.New("invalid frame receipt payer or frame count")
	}
	frames := make([][32]byte, len(r.FrameReceipts))
	for i, f := range r.FrameReceipts {
		if f.Status > ReceiptStatusSkipped {
			return [32]byte{}, errors.New("invalid frame receipt status")
		}
		logs := make([][32]byte, len(f.Logs))
		for j, log := range f.Logs {
			root, err := frameLogRoot(log)
			if err != nil {
				return [32]byte{}, err
			}
			logs[j] = root
		}
		frames[i] = frameUnionRoot(basicSSZOption, frameContainerRoot(7, [32]byte{byte(f.Status)}, frameGasRoot(f.GasUsed), frameListRoot(logs)))
	}
	return frameUnionRoot(basicSSZOption, frameContainerRoot(7, merkle_tree.Uint64Root(r.CumulativeGasUsed), frameAddressRoot(*r.Payer), frameListRoot(frames))), nil
}

func frameLogRoot(log *Log) ([32]byte, error) {
	if log == nil || len(log.Topics) > maxFrameLogTopics {
		return [32]byte{}, errors.New("invalid frame receipt log")
	}
	// Log topics use a bounded SSZ List, which pads to four leaves.
	var topics [maxFrameLogTopics][32]byte
	for k, topic := range log.Topics {
		topics[k] = topic
	}
	topicTree := mustFrameRoot(merkle_tree.MerkleizeVector(topics[:], maxFrameLogTopics))
	topicsRoot := framePair(topicTree, merkle_tree.Uint64Root(uint64(len(log.Topics))))
	return framePair(framePair(frameAddressRoot(log.Address), topicsRoot), framePair(frameBytesRoot(log.Data), [32]byte{})), nil
}
