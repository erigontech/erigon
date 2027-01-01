package p2p

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common/pool"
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
//
// A payload above the topic's size limit also uses MESSAGE_DOMAIN_INVALID_SNAPPY: it is rejected before its decoded
// data is allocated (see gossip.MaxUncompressedSize and NetworkConfig.MaxCompressedPayloadSize).
func MsgID(pmsg *pubsubpb.Message, beaconCfg *clparams.BeaconChainConfig, networkCfg *clparams.NetworkConfig) string {
	buf := pool.GetBuffer()
	defer pool.PutBuffer(buf)
	return msgID(buf, pmsg, beaconCfg, networkCfg)
}

func msgID(buf *bytes.Buffer, pmsg *pubsubpb.Message, beaconCfg *clparams.BeaconChainConfig, networkCfg *clparams.NetworkConfig) string {
	topic := pmsg.GetTopic()
	preimage := append(buf.AvailableBuffer(), networkCfg.MessageDomainValidSnappy[:]...)
	preimage = binary.LittleEndian.AppendUint64(preimage, uint64(len(topic)))
	preimage = append(preimage, topic...)
	preimage, err := gossip.AppendDecompressedMessage(preimage, gossip.ExtractTopicName(topic), pmsg.Data, beaconCfg, networkCfg)
	if cap(preimage) <= pool.MaxBufferCap {
		*buf = *bytes.NewBuffer(preimage[:0]) // keeps the grown capacity for the next message
	}
	var sum [sha256.Size]byte
	if err != nil {
		copy(preimage, networkCfg.MessageDomainInvalidSnappy[:])
		h := sha256.New()
		h.Write(preimage)
		h.Write(pmsg.Data)
		return string(h.Sum(sum[:0])[:20])
	}
	sum = sha256.Sum256(preimage)
	return string(sum[:20])
}

func (p *p2pManager) msgId(pmsg *pubsubpb.Message) string {
	return MsgID(pmsg, p.cfg.BeaconConfig, p.cfg.NetworkConfig)
}
