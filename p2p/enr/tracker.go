package enr

// Tracker is the "tr" ENR key, which holds the UDP port a node serves a
// BitTorrent tracker on. Peers announce to it using the node's IP (from the
// "ip" key) and this port, the same way "bt" names the torrent listen port.
//
// A port rather than a URL: the address is already in the record, and the
// 300-byte budget does not stretch to spelling it twice.
//
// Advertising a tracker is not permission to announce to it. The entry says
// where the service is; who may use it is a grant, checked there.
type Tracker uint16

func (v Tracker) ENRKey() string { return "tr" }
