package enr

// SCID is the "scid" ENR key: the 32-byte digest naming the snapshot
// identity this node claims to be part of.
//
// The digest, not its base58 spelling — a record has around 45 bytes of
// headroom once chain-toml is carrying its three info-hashes, and the
// spelling does not fit in that.
//
// A claim here proves nothing on its own. It is a locator: it says which
// log to go and read. That log has to bind this record's own key back
// before the claim means anything, which is what stops a node naming an
// identity it is not part of.
type SCID [32]byte

func (v SCID) ENRKey() string { return "scid" }
