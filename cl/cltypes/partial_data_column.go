package cltypes

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/length"
)

// Compile-time interface checks
var (
	_ ssz2.SizedObjectSSZ = (*PartialDataColumnGroupID)(nil)
	_ ssz2.SizedObjectSSZ = (*PartialDataColumnHeader)(nil)
	_ ssz2.SizedObjectSSZ = (*PartialDataColumnSidecar)(nil)
	_ ssz2.SizedObjectSSZ = (*PartialDataColumnPartsMetadata)(nil)
)

const (
	// sszOffsetSize is the size of the offset that SSZ stores for each variable-size field.
	sszOffsetSize = 4

	partialGroupIDVersionFulu  = 0x00
	partialGroupIDVersionGloas = 0x01
)

// ErrUnknownPartialGroupVersion is returned for a group ID version that the fork does not use. Such a message is
// ignored, not rejected.
var ErrUnknownPartialGroupVersion = errors.New("unknown partial message group ID version")

// PartialDataColumnGroupID identifies the block whose cells a partial message carries.
type PartialDataColumnGroupID struct {
	BeaconBlockRoot common.Hash
	Slot            uint64 // [New in Gloas:EIP7732]

	version clparams.StateVersion
}

func NewPartialDataColumnGroupID(version clparams.StateVersion, beaconBlockRoot common.Hash, slot uint64) *PartialDataColumnGroupID {
	return &PartialDataColumnGroupID{BeaconBlockRoot: beaconBlockRoot, Slot: slot, version: version}
}

// ParsePartialDataColumnGroupID decodes a gossipsub group ID received on a topic of the given fork.
func ParsePartialDataColumnGroupID(data []byte, version clparams.StateVersion) (*PartialDataColumnGroupID, error) {
	g := &PartialDataColumnGroupID{version: version}
	if len(data) == 0 {
		return nil, errors.New("empty partial message group ID")
	}
	if data[0] != g.versionByte() {
		return nil, fmt.Errorf("%w: %d", ErrUnknownPartialGroupVersion, data[0])
	}
	if len(data) != 1+g.EncodingSizeSSZ() {
		return nil, fmt.Errorf("partial message group ID has %d bytes, want %d", len(data), 1+g.EncodingSizeSSZ())
	}
	if err := g.DecodeSSZ(data[1:], int(version)); err != nil {
		return nil, err
	}
	return g, nil
}

// GossipBytes returns the gossipsub group ID: a version byte and the SSZ encoding.
func (g *PartialDataColumnGroupID) GossipBytes() ([]byte, error) {
	return g.EncodeSSZ([]byte{g.versionByte()})
}

func (g *PartialDataColumnGroupID) versionByte() byte {
	if g.version >= clparams.GloasVersion {
		return partialGroupIDVersionGloas
	}
	return partialGroupIDVersionFulu
}

func (g *PartialDataColumnGroupID) getSchema() []any {
	if g.version >= clparams.GloasVersion {
		return []any{g.BeaconBlockRoot[:], &g.Slot}
	}
	return []any{g.BeaconBlockRoot[:]}
}

func (g *PartialDataColumnGroupID) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, g.getSchema()...)
}

func (g *PartialDataColumnGroupID) DecodeSSZ(buf []byte, version int) error {
	g.version = clparams.StateVersion(version)
	return ssz2.UnmarshalSSZ(buf, version, g.getSchema()...)
}

func (g *PartialDataColumnGroupID) EncodingSizeSSZ() int {
	if g.version >= clparams.GloasVersion {
		return length.Hash + 8
	}
	return length.Hash
}

func (g *PartialDataColumnGroupID) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(g.getSchema()...)
}

func (g *PartialDataColumnGroupID) Clone() clonable.Clonable {
	return &PartialDataColumnGroupID{version: g.version}
}

func (*PartialDataColumnGroupID) Static() bool { return true }

// PartialDataColumnHeader is the header common to all columns for a given Fulu block.
// It enables peers to identify which blobs are included in a block, as well as
// validating cells and proofs. Gloas takes the commitments from the block's bid instead.
type PartialDataColumnHeader struct {
	KzgCommitments               *solid.ListSSZ[*KZGCommitment] `json:"kzg_commitments"`
	SignedBlockHeader            *SignedBeaconBlockHeader       `json:"signed_block_header"`
	KzgCommitmentsInclusionProof solid.HashVectorSSZ            `json:"kzg_commitments_inclusion_proof"`
}

func NewPartialDataColumnHeader() *PartialDataColumnHeader {
	h := &PartialDataColumnHeader{}
	h.init()
	return h
}

func (h *PartialDataColumnHeader) init() {
	if h.KzgCommitments == nil {
		h.KzgCommitments = solid.NewStaticListSSZ[*KZGCommitment](int(clparams.GetBeaconConfig().MaxBlobCommittmentsPerBlock), length.Bytes48)
	}
	if h.SignedBlockHeader == nil {
		h.SignedBlockHeader = &SignedBeaconBlockHeader{Header: &BeaconBlockHeader{}}
	}
	if h.KzgCommitmentsInclusionProof == nil {
		h.KzgCommitmentsInclusionProof = solid.NewHashVector(KzgCommitmentsInclusionProofDepth)
	}
}

func (h *PartialDataColumnHeader) getSchema() []any {
	h.init()
	return []any{h.KzgCommitments, h.SignedBlockHeader, h.KzgCommitmentsInclusionProof}
}

func (h *PartialDataColumnHeader) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, h.getSchema()...)
}

func (h *PartialDataColumnHeader) DecodeSSZ(buf []byte, version int) error {
	return ssz2.UnmarshalSSZ(buf, version, h.getSchema()...)
}

func (h *PartialDataColumnHeader) EncodingSizeSSZ() int {
	h.init()
	return sszOffsetSize + h.KzgCommitments.EncodingSizeSSZ() +
		h.SignedBlockHeader.EncodingSizeSSZ() +
		h.KzgCommitmentsInclusionProof.EncodingSizeSSZ()
}

func (h *PartialDataColumnHeader) HashSSZ() ([32]byte, error) {
	return merkle_tree.HashTreeRoot(h.getSchema()...)
}

func (h *PartialDataColumnHeader) Clone() clonable.Clonable {
	return NewPartialDataColumnHeader()
}

func (h *PartialDataColumnHeader) Static() bool {
	return false
}

// newCellsBitList returns an empty bitlist. Its encoding is the length bit alone.
func newCellsBitList(cfg *clparams.BeaconChainConfig) *solid.BitList {
	return solid.BitlistFromBytes([]byte{1}, int(cfg.MaxBlobCommittmentsPerBlock))
}

// PartialDataColumnSidecar holds only the cells and proofs identified by the bitmap,
// with an optional header (only sent on eager pushes).
//
// Schema: cells_present_bitmap, partial_column, kzg_proofs, header
type PartialDataColumnSidecar struct {
	CellsPresentBitmap *solid.BitList                           `json:"cells_present_bitmap"`
	PartialColumn      *solid.ListSSZ[*Cell]                    `json:"partial_column"`
	KzgProofs          *solid.ListSSZ[*KZGProof]                `json:"kzg_proofs"`
	Header             *solid.ListSSZ[*PartialDataColumnHeader] `json:"header"`

	version clparams.StateVersion
}

func NewPartialDataColumnSidecar(version clparams.StateVersion) *PartialDataColumnSidecar {
	s := &PartialDataColumnSidecar{version: version}
	s.init()
	return s
}

func (s *PartialDataColumnSidecar) init() {
	cfg := clparams.GetBeaconConfig()
	if s.CellsPresentBitmap == nil {
		s.CellsPresentBitmap = newCellsBitList(cfg)
	}
	if s.PartialColumn == nil {
		if s.version >= clparams.GloasVersion {
			s.PartialColumn = solid.NewStaticProgressiveListSSZ[*Cell](MaxBlobCommitmentsForConfig(cfg), BytesPerCell)
		} else {
			s.PartialColumn = solid.NewStaticListSSZ[*Cell](int(cfg.MaxBlobCommittmentsPerBlock), BytesPerCell)
		}
	}
	if s.KzgProofs == nil {
		if s.version >= clparams.GloasVersion {
			s.KzgProofs = solid.NewStaticProgressiveListSSZ[*KZGProof](MaxBlobCommitmentsForConfig(cfg), 48)
		} else {
			s.KzgProofs = solid.NewStaticListSSZ[*KZGProof](int(cfg.MaxBlobCommittmentsPerBlock), 48)
		}
	}
	if s.Header == nil {
		s.Header = solid.NewDynamicListSSZ[*PartialDataColumnHeader](1)
	}
}

func (s *PartialDataColumnSidecar) Version() clparams.StateVersion { return s.version }

func (s *PartialDataColumnSidecar) SetVersion(v clparams.StateVersion) {
	s.version = v
	s.PartialColumn = nil
	s.KzgProofs = nil
	s.init()
}

func (s *PartialDataColumnSidecar) getSchema() []any {
	s.init()
	if s.version >= clparams.GloasVersion {
		// [Modified in Gloas:EIP7732] Removed `header`
		return []any{s.CellsPresentBitmap, s.PartialColumn, s.KzgProofs}
	}
	return []any{s.CellsPresentBitmap, s.PartialColumn, s.KzgProofs, s.Header}
}

func (s *PartialDataColumnSidecar) EncodeSSZ(buf []byte) ([]byte, error) {
	return ssz2.MarshalSSZ(buf, s.getSchema()...)
}

func (s *PartialDataColumnSidecar) DecodeSSZ(buf []byte, version int) error {
	s.version = clparams.StateVersion(version)
	s.PartialColumn = nil
	s.KzgProofs = nil
	s.init()
	return ssz2.UnmarshalSSZ(buf, version, s.getSchema()...)
}

func (s *PartialDataColumnSidecar) EncodingSizeSSZ() int {
	s.init()
	size := 3*sszOffsetSize + s.CellsPresentBitmap.EncodingSizeSSZ() +
		s.PartialColumn.EncodingSizeSSZ() +
		s.KzgProofs.EncodingSizeSSZ()
	if s.version < clparams.GloasVersion {
		size += sszOffsetSize + s.Header.EncodingSizeSSZ()
	}
	return size
}

func (s *PartialDataColumnSidecar) HashSSZ() ([32]byte, error) {
	if s.version >= clparams.GloasVersion {
		bitmapRoot, err := s.CellsPresentBitmap.HashSSZProgressive()
		if err != nil {
			return [32]byte{}, err
		}
		partialColumnRoot, err := s.PartialColumn.HashSSZProgressive(nil)
		if err != nil {
			return [32]byte{}, err
		}
		proofsRoot, err := s.KzgProofs.HashSSZProgressive(nil)
		if err != nil {
			return [32]byte{}, err
		}
		return merkle_tree.HashTreeRoot(bitmapRoot[:], partialColumnRoot[:], proofsRoot[:])
	}
	return merkle_tree.HashTreeRoot(s.getSchema()...)
}

func (s *PartialDataColumnSidecar) Clone() clonable.Clonable {
	if s == nil {
		return &PartialDataColumnSidecar{}
	}
	return NewPartialDataColumnSidecar(s.version)
}

func (s *PartialDataColumnSidecar) Static() bool {
	return false
}

// GetHeader returns the first (and only) header from the list, or nil if empty.
func (s *PartialDataColumnSidecar) GetHeader() *PartialDataColumnHeader {
	if s.Header == nil || s.Header.Len() == 0 {
		return nil
	}
	return s.Header.Get(0)
}

// PartialDataColumnPartsMetadata encodes peer cell availability.
// `available` indicates which cells a peer possesses.
// `requests` indicates desired cells.
//
// Schema: available, requests
type PartialDataColumnPartsMetadata struct {
	Available *solid.BitList `json:"available"`
	Requests  *solid.BitList `json:"requests"`
	version   clparams.StateVersion
}

func NewPartialDataColumnPartsMetadata(version clparams.StateVersion) *PartialDataColumnPartsMetadata {
	m := &PartialDataColumnPartsMetadata{version: version}
	m.init()
	return m
}

func (m *PartialDataColumnPartsMetadata) SetVersion(version clparams.StateVersion) {
	m.version = version
}

func (m *PartialDataColumnPartsMetadata) init() {
	cfg := clparams.GetBeaconConfig()
	if m.Available == nil {
		m.Available = newCellsBitList(cfg)
	}
	if m.Requests == nil {
		m.Requests = newCellsBitList(cfg)
	}
}

func (m *PartialDataColumnPartsMetadata) EncodeSSZ(buf []byte) ([]byte, error) {
	m.init()
	return ssz2.MarshalSSZ(buf, m.Available, m.Requests)
}

func (m *PartialDataColumnPartsMetadata) DecodeSSZ(buf []byte, version int) error {
	m.version = clparams.StateVersion(version)
	m.init()
	return ssz2.UnmarshalSSZ(buf, version, m.Available, m.Requests)
}

func (m *PartialDataColumnPartsMetadata) EncodingSizeSSZ() int {
	m.init()
	return 2*sszOffsetSize + m.Available.EncodingSizeSSZ() + m.Requests.EncodingSizeSSZ()
}

func (m *PartialDataColumnPartsMetadata) HashSSZ() ([32]byte, error) {
	m.init()
	if m.version >= clparams.GloasVersion {
		availableRoot, err := m.Available.HashSSZProgressive()
		if err != nil {
			return [32]byte{}, err
		}
		requestsRoot, err := m.Requests.HashSSZProgressive()
		if err != nil {
			return [32]byte{}, err
		}
		return merkle_tree.HashTreeRoot(availableRoot[:], requestsRoot[:])
	}
	return merkle_tree.HashTreeRoot(m.Available, m.Requests)
}

func (m *PartialDataColumnPartsMetadata) Clone() clonable.Clonable {
	if m == nil {
		return NewPartialDataColumnPartsMetadata(clparams.Phase0Version)
	}
	return NewPartialDataColumnPartsMetadata(m.version)
}

func (m *PartialDataColumnPartsMetadata) Static() bool {
	return false
}
