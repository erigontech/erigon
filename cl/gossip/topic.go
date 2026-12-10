package gossip

import (
	"fmt"

	"github.com/erigontech/erigon/common"
)

// Topic is the full gossip topic of name for forkDigest.
func Topic(forkDigest common.Bytes4, name string) string {
	return fmt.Sprintf("/eth2/%x/%s/%s", forkDigest, name, SSZSnappyCodec)
}

type GossipTopic struct {
	ForkDigest common.Bytes4
	Name       string
	CodecStr   string
}
