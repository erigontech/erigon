package p2p

import (
	"crypto/sha256"
	"encoding/binary"
	"sync"

	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
)

// Spec:BeaconConfig()
// The derivation of the message-id has changed starting with Altair to incorporate the message topic along with the message data.
// These are fields of the Message Protobuf, and interpreted as empty byte strings if missing. The message-id MUST be the following
// 20 byte value computed from the message:
//
// If message.data has a valid snappy decompression, set message-id to the first 20 bytes of the SHA256 hash of the concatenation of
// the following data: MESSAGE_DOMAIN_VALID_SNAPPY, the length of the topic byte string (encoded as little-endian uint64), the topic
// byte string, and the snappy decompressed message data: i.e. SHA256(MESSAGE_DOMAIN_VALID_SNAPPY + uint_to_bytes(uint64(len(message.topic)))
// + message.topic + snappy_decompress(message.data))[:20]. Otherwise, set message-id to the first 20 bytes of the SHA256 hash of the concatenation
// of the following data: MESSAGE_DOMAIN_INVALID_SNAPPY, the length of the topic byte string (encoded as little-endian uint64),
// the topic byte string, and the raw message data: i.e. SHA256(MESSAGE_DOMAIN_INVALID_SNAPPY + uint_to_bytes(uint64(len(message.topic))) + message.topic + message.data)[:20].
func MsgID(pmsg *pubsubpb.Message, beaconCfg *clparams.BeaconChainConfig, networkCfg *clparams.NetworkConfig) string {
	topic := *pmsg.Topic
	buf := msgIDBuffers.Get().(*[]byte)
	defer putMsgIDBuffer(buf)
	preimage := appendMsgIDPrefix((*buf)[:0], networkCfg.MessageDomainValidSnappy, topic)
	preimage, err := gossip.AppendDecompressedMessage(preimage, gossip.ExtractTopicName(topic), pmsg.Data, beaconCfg, networkCfg)
	*buf = preimage
	if err != nil {
		h := sha256.New()
		h.Write(appendMsgIDPrefix(preimage[:0], networkCfg.MessageDomainInvalidSnappy, topic))
		h.Write(pmsg.Data)
		return string(h.Sum(nil)[:20])
	}
	sum := sha256.Sum256(preimage)
	return string(sum[:20])
}

func appendMsgIDPrefix(dst []byte, domain [4]byte, topic string) []byte {
	dst = append(dst, domain[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(len(topic)))
	return append(dst, topic...)
}

// msgIDBuffers holds message-id preimages: every copy of a gossip message is decompressed only to be hashed.
var msgIDBuffers = sync.Pool{New: func() any { return new([]byte) }}

// maxPooledMsgIDBuffer keeps a rare block-sized preimage from staying pinned in the pool.
const maxPooledMsgIDBuffer = 1 << 20

func putMsgIDBuffer(buf *[]byte) {
	if cap(*buf) <= maxPooledMsgIDBuffer {
		msgIDBuffers.Put(buf)
	}
}

func (p *p2pManager) msgId(pmsg *pubsubpb.Message) string {
	return MsgID(pmsg, p.cfg.BeaconConfig, p.cfg.NetworkConfig)
}
