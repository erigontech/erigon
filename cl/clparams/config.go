// Copyright 2022 The Erigon Authors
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

package clparams

import (
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	mathrand "math/rand"
	"os"
	"slices"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	executiontypes "github.com/erigontech/erigon/execution/types"
)

// LatestFinalizedStateFileName holds the node's own most-recently-finalized beacon state, used to
// resume from a locally-provable finalized anchor on restart.
var LatestFinalizedStateFileName = "finalized.ssz_snappy"

type CaplinConfig struct {
	EnableFastConfirmation  bool
	AcceptAttesterSlashings bool
	// Archive related config
	ArchiveBlocks             bool
	ArchiveBlobs              bool
	ArchiveStates             bool
	ImmediateBlobsBackfilling bool
	BlobPruningDisabled       bool
	// BlobsArchiveFromSlot bounds ArchiveBlobs: blob sidecars are kept from the lower of this
	// slot and the spec serving-window floor, and dropped below it. Zero keeps the whole
	// history since Deneb.
	BlobsArchiveFromSlot uint64
	// BlobsBackfillEndpoints are beacon API endpoints the blob backfill asks for a block's blobs before peers;
	// BlobsBackfillEndpointWorkers bounds the missing KZG proofs computed at a time, and twice as many blocks are fetched.
	BlobsBackfillEndpoints       []string
	BlobsBackfillEndpointWorkers int
	SnapshotGenerationEnabled    bool
	// ColumnKeepSlots is the number of slots to keep PeerDAS data column sidecars.
	// Zero resolves to the active chain's spec window, MIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS *
	// SLOTS_PER_EPOCH, which differs per chain because SLOTS_PER_EPOCH does.
	// Increase for DA oracle nodes or rollups that need longer history; decrease only if disk is constrained
	// and spec compliance for column serving is not required.
	ColumnKeepSlots uint64
	// Network related config
	NetworkId NetworkType
	// DisableCheckpointSync is optional and is used to disable checkpoint sync used by default in the node
	DisabledCheckpointSync bool
	// ResumeMaxStalenessEpochs bounds how stale a locally-finalized state may be to resume from it
	// on restart instead of remote checkpoint syncing. 0 = computed default; values above the active
	// fork's sidecar-retention window are clamped down (see resolveResumeHorizonSlots).
	ResumeMaxStalenessEpochs uint64
	// CaplinMeVRelayUrl is optional and is used to connect to the external builder service.
	// If it's set, the node will start in builder mode
	MevRelayUrl string
	// AllowPrivateBuilderURLs permits validator-configured builder URLs to resolve to private addresses.
	AllowPrivateBuilderURLs bool
	// EnableValidatorMonitor is used to enable the validator monitor metrics and corresponding logs
	EnableValidatorMonitor bool

	// Devnets config
	CustomConfigPath       string
	CustomGenesisStatePath string

	// Dev validator (embedded VC for --chain=dev)
	DevValidatorSeed  string // deterministic BLS key seed; empty = disabled
	DevValidatorCount int    // number of validators (default 64)

	// Network stuff
	CaplinDiscoveryAddr         string
	CaplinDiscoveryPort         uint64
	CaplinDiscoveryTCPPort      uint64
	CaplinDiscoveryQUICPort     uint64
	CaplinDisableQUIC           bool
	SentinelAddr                string
	SentinelPort                uint64
	SubscribeAllTopics          bool
	MaxPeerCount                uint64
	TelemetryEvents             string
	TelemetryAttestationSlots   string
	DisableIPBlockLimits        bool
	TrustedCIDRs                []string
	EnableUPnP                  bool
	CaplinNAT                   string // NAT mode for Caplin P2P (extip:<IP>|stun|upnp|pmp|none)
	MaxInboundTrafficPerPeer    datasize.ByteSize
	MaxOutboundTrafficPerPeer   datasize.ByteSize
	AdptableTrafficRequirements bool
	// Erigon Sync
	LoopBlockLimit uint64
	// Beacon API router configuration
	BeaconAPIRouter beacon_router_configuration.RouterConfiguration

	LocalDiscovery bool
	BootstrapNodes []string
	StaticPeers    []string

	// Extra
	EnableEngineAPI bool
}

func (c CaplinConfig) IsDevnet() bool {
	return c.CustomConfigPath != "" || c.CustomGenesisStatePath != "" || c.DevValidatorSeed != ""
}

// SnapshotBlobsFromSlot is the cutoff for filtering blob snapshot downloads. The download filter
// sizes the serving window from the built-in config of the chain, so a custom beacon config,
// whose window may be longer, downloads every blob segment and leaves the cut to pruning.
func (c CaplinConfig) SnapshotBlobsFromSlot() uint64 {
	if c.IsDevnet() {
		return 0
	}
	return c.BlobsArchiveFromSlot
}

func (c CaplinConfig) HaveInvalidDevnetParams() bool {
	return c.CustomConfigPath == "" || c.CustomGenesisStatePath == ""
}

func (c CaplinConfig) ApplyNetworkOverrides(networkConfig *NetworkConfig) {
	if len(c.BootstrapNodes) > 0 {
		networkConfig.BootNodes = c.BootstrapNodes
	}
	if c.StaticPeers != nil {
		networkConfig.StaticPeers = c.StaticPeers
	}
}

func (c CaplinConfig) RelayUrlExist() bool {
	return c.MevRelayUrl != ""
}

func MinBlobRetentionFloor(fromSlot, serveFloor uint64) uint64 {
	return min(fromSlot, serveFloor)
}

// BlobRetentionFloor returns the lowest slot whose blob sidecars are kept at currentSlot.
// A bounded archive never drops below the spec serving window.
func (c CaplinConfig) BlobRetentionFloor(beaconCfg *BeaconChainConfig, currentSlot uint64) uint64 {
	if c.BlobPruningDisabled {
		return 0
	}
	serveFloor := beaconCfg.BlobSidecarServeRangeStartSlot(currentSlot)
	if c.ArchiveBlobs {
		return MinBlobRetentionFloor(c.BlobsArchiveFromSlot, serveFloor)
	}
	return serveFloor
}

// ColumnRetentionFloor returns the lowest slot whose data column sidecars are kept at currentSlot.
func (c CaplinConfig) ColumnRetentionFloor(beaconCfg *BeaconChainConfig, currentSlot uint64) uint64 {
	if c.ColumnKeepSlots == 0 {
		return beaconCfg.DataColumnSidecarServeRangeStartSlot(currentSlot)
	}
	if currentSlot <= c.ColumnKeepSlots {
		return 0
	}
	return currentSlot - c.ColumnKeepSlots
}

type NetworkType int

const CustomNetwork NetworkType = -1

const (
	MaxDialTimeout               = 15 * time.Second
	VersionLength  int           = 4
	MaxChunkSize   uint64        = 15 * 1024 * 1024
	MaxPayloadSize uint64        = 10 * 1024 * 1024
	ReqTimeout     time.Duration = 5 * time.Second
	RespTimeout    time.Duration = 10 * time.Second
	// ExecutionPayload transactions bounds from consensus specs.
	MaxBytesPerTransactionDefault    uint64 = 1 << 30
	MaxTransactionsPerPayloadDefault uint64 = 1 << 20
)

const (
	SubDivisionFolderSize = 10_000
	SlotsPerDump          = 1536
)

var (
	MainnetBootstrapNodes = []string{
		"enr:-KG4QNTx85fjxABbSq_Rta9wy56nQ1fHK0PewJbGjLm1M4bMGx5-3Qq4ZX2-iFJ0pys_O90sVXNNOxp2E7afBsGsBrgDhGV0aDKQu6TalgMAAAD__________4JpZIJ2NIJpcIQEnfA2iXNlY3AyNTZrMaECGXWQ-rQ2KZKRH1aOW4IlPDBkY4XDphxg9pxKytFCkayDdGNwgiMog3VkcIIjKA",
		"enr:-KG4QF4B5WrlFcRhUU6dZETwY5ZzAXnA0vGC__L1Kdw602nDZwXSTs5RFXFIFUnbQJmhNGVU6OIX7KVrCSTODsz1tK4DhGV0aDKQu6TalgMAAAD__________4JpZIJ2NIJpcIQExNYEiXNlY3AyNTZrMaECQmM9vp7KhaXhI-nqL_R0ovULLCFSFTa9CPPSdb1zPX6DdGNwgiMog3VkcIIjKA",
		// Prylab team's bootnodes
		"enr:-Ku4QImhMc1z8yCiNJ1TyUxdcfNucje3BGwEHzodEZUan8PherEo4sF7pPHPSIB1NNuSg5fZy7qFsjmUKs2ea1Whi0EBh2F0dG5ldHOIAAAAAAAAAACEZXRoMpD1pf1CAAAAAP__________gmlkgnY0gmlwhBLf22SJc2VjcDI1NmsxoQOVphkDqal4QzPMksc5wnpuC3gvSC8AfbFOnZY_On34wIN1ZHCCIyg",
		"enr:-Ku4QP2xDnEtUXIjzJ_DhlCRN9SN99RYQPJL92TMlSv7U5C1YnYLjwOQHgZIUXw6c-BvRg2Yc2QsZxxoS_pPRVe0yK8Bh2F0dG5ldHOIAAAAAAAAAACEZXRoMpD1pf1CAAAAAP__________gmlkgnY0gmlwhBLf22SJc2VjcDI1NmsxoQMeFF5GrS7UZpAH2Ly84aLK-TyvH-dRo0JM1i8yygH50YN1ZHCCJxA",
		"enr:-Ku4QPp9z1W4tAO8Ber_NQierYaOStqhDqQdOPY3bB3jDgkjcbk6YrEnVYIiCBbTxuar3CzS528d2iE7TdJsrL-dEKoBh2F0dG5ldHOIAAAAAAAAAACEZXRoMpD1pf1CAAAAAP__________gmlkgnY0gmlwhBLf22SJc2VjcDI1NmsxoQMw5fqqkw2hHC4F5HZZDPsNmPdB1Gi8JPQK7pRc9XHh-oN1ZHCCKvg",
		// Lighthouse team's bootnodes
		"enr:-Jq4QItoFUuug_n_qbYbU0OY04-np2wT8rUCauOOXNi0H3BWbDj-zbfZb7otA7jZ6flbBpx1LNZK2TDebZ9dEKx84LYBhGV0aDKQtTA_KgEAAAD__________4JpZIJ2NIJpcISsaa0ZiXNlY3AyNTZrMaEDHAD2JKYevx89W0CcFJFiskdcEzkH_Wdv9iW42qLK79ODdWRwgiMo",
		"enr:-Jq4QN_YBsUOqQsty1OGvYv48PMaiEt1AzGD1NkYQHaxZoTyVGqMYXg0K9c0LPNWC9pkXmggApp8nygYLsQwScwAgfgBhGV0aDKQtTA_KgEAAAD__________4JpZIJ2NIJpcISLosQxiXNlY3AyNTZrMaEDBJj7_dLFACaxBfaI8KZTh_SSJUjhyAyfshimvSqo22WDdWRwgiMo",
		// EF bootnodes
		"enr:-KG4QIH7EyRfHFmXLZaG6j0bMvow18k63nKWPfppuKh6iBHMPGM93HX3W3hl7jZdv_Hz8yd_jXVHX2loStJKOZqNRu0BgmlkgnY0gmlwhNRj2kKDaXA2kCoAHKALAA0CAAAAAAAAAF6Jc2VjcDI1NmsxoQMngQgKvKJR49-jugrZ_05LhAHbUlSCwZ_HyqVCb3SXYoN1ZHCCTrqEdWRwNoJOug",
		"enr:-KG4QJIyNiCpvXrnK8dugxmFckcIduvuQraNlX0GlKwF-XyPeZ-ZG7_yHhsr08K85X1utedECuRXhXiPYJoMogs8ai4BgmlkgnY0gmlwhIHUpj2DaXA2kCYEqIAABAHQAAAAA2GdUACJc2VjcDI1NmsxoQNQbzy36fddhPGH1I6D5rQyj8zUDGWQAkkWS37qBLB_yIN1ZHCCIyiEdWRwNoIjKA",
		"enr:-KG4QDU7s2q7Cl_qGr2BucsrhN1bKywwstBqMLUtR6f_pOejVAjXLAQsFBOCSgALH_Oy7eshQ2ic7CbFwRZIxZGIMMsBgmlkgnY0gmlwhJB-_BiDaXA2kCQAYYABAADQAAAAAYEgYAGJc2VjcDI1NmsxoQLACT5Njs8OjnCiL4_11wgqunT0BPxQ5PndoKoF6ICNWYN1ZHCCIyiEdWRwNoIjKA",
		"enr:-KG4QD_qJswcSJKmI_kjUZ-QbUuLUzniIakQbJKgh4YFzluGEKikFzaVoIbS7jpbw2K9hjmWTn7Ha3zyNIm0Ysu-dSgBgmlkgnY0gmlwhLKc14yDaXA2kCoBBP8A9DxKAAAAAAAAAAGJc2VjcDI1NmsxoQOVp1YSg2ZkGenRZi4iGebFira2xZrER7F_WW55-Rd3boN1ZHCCIyiEdWRwNoIjKA",
		"enr:-KG4QIFbm7kLOmOeiDwjSxLXEN0Ms4advV742CYLpGUCndm2XvAnM9uKVdWpydb8Gpstk44eFDlZlPDyV2gX7uH7KHgBgmlkgnY0gmlwhAXfXlGDaXA2kCoBBP8C8BytAAAAAAAAAAGJc2VjcDI1NmsxoQIAizAK-MKs-s08GzGzoPVIaBmfdKqosqxSkwxUuV2UnIN1ZHCCIyiEdWRwNoIjKA",
		// Nimbus bootnodes
		"enr:-LK4QA8FfhaAjlb_BXsXxSfiysR7R52Nhi9JBt4F8SPssu8hdE1BXQQEtVDC3qStCW60LSO7hEsVHv5zm8_6Vnjhcn0Bh2F0dG5ldHOIAAAAAAAAAACEZXRoMpC1MD8qAAAAAP__________gmlkgnY0gmlwhAN4aBKJc2VjcDI1NmsxoQJerDhsJ-KxZ8sHySMOCmTO6sHM3iCFQ6VMvLTe948MyYN0Y3CCI4yDdWRwgiOM",
		"enr:-LK4QKWrXTpV9T78hNG6s8AM6IO4XH9kFT91uZtFg1GcsJ6dKovDOr1jtAAFPnS2lvNltkOGA9k29BUN7lFh_sjuc9QBh2F0dG5ldHOIAAAAAAAAAACEZXRoMpC1MD8qAAAAAP__________gmlkgnY0gmlwhANAdd-Jc2VjcDI1NmsxoQLQa6ai7y9PMN5hpLe5HmiJSlYzMuzP7ZhwRiwHvqNXdoN0Y3CCI4yDdWRwgiOM",
	}
	SepoliaBootstrapNodes = []string{
		"enr:-Iq4QMCTfIMXnow27baRUb35Q8iiFHSIDBJh6hQM5Axohhf4b6Kr_cOCu0htQ5WvVqKvFgY28893DHAg8gnBAXsAVqmGAX53x8JggmlkgnY0gmlwhLKAlv6Jc2VjcDI1NmsxoQK6S-Cii_KmfFdUJL2TANL3ksaKUnNXvTCv1tLwXs0QgIN1ZHCCIyk",
		"enr:-KG4QE5OIg5ThTjkzrlVF32WT_-XT14WeJtIz2zoTqLLjQhYAmJlnk4ItSoH41_2x0RX0wTFIe5GgjRzU2u7Q1fN4vADhGV0aDKQqP7o7pAAAHAyAAAAAAAAAIJpZIJ2NIJpcISlFsStiXNlY3AyNTZrMaEC-Rrd_bBZwhKpXzFCrStKp1q_HmGOewxY3KwM8ofAj_ODdGNwgiMog3VkcIIjKA",
		"enr:-L64QC9Hhov4DhQ7mRukTOz4_jHm4DHlGL726NWH4ojH1wFgEwSin_6H95Gs6nW2fktTWbPachHJ6rUFu0iJNgA0SB2CARqHYXR0bmV0c4j__________4RldGgykDb6UBOQAABx__________-CaWSCdjSCaXCEA-2vzolzZWNwMjU2azGhA17lsUg60R776rauYMdrAz383UUgESoaHEzMkvm4K6k6iHN5bmNuZXRzD4N0Y3CCIyiDdWRwgiMo",
		// Teku bootnode
		"enr:-KO4QP7MmB3juk8rUjJHcUoxZDU9Np4FlW0HyDEGIjSO7GD9PbSsabu7713cWSUWKDkxIypIXg1A-6lG7ySRGOMZHeGCAmuEZXRoMpDTH2GRkAAAc___________gmlkgnY0gmlwhBSoyGOJc2VjcDI1NmsxoQNta5b_bexSSwwrGW2Re24MjfMntzFd0f2SAxQtMj3ueYN0Y3CCIyiDdWRwgiMo",
		// Lodestar bootnode
		"enr:-KG4QJejf8KVtMeAPWFhN_P0c4efuwu1pZHELTveiXUeim6nKYcYcMIQpGxxdgT2Xp9h-M5pr9gn2NbbwEAtxzu50Y8BgmlkgnY0gmlwhEEVkQCDaXA2kCoBBPnAEJg4AAAAAAAAAAGJc2VjcDI1NmsxoQLEh_eVvk07AQABvLkTGBQTrrIOQkzouMgSBtNHIRUxOIN1ZHCCIyiEdWRwNoIjKA",
		// EF bootnodes
		"enr:-KG4QCK5YeEoL55e2hoS6nCregwx0Zd6NQ3rhVDfeg5Q8ozUNmUYTskpmuqo2WYFo3z24-cWC9qrU3yYKDSJ299lh8sBgmlkgnY0gmlwhNRj2kKDaXA2kCoAHKALAA0CAAAAAAAAAF6Jc2VjcDI1NmsxoQLzqnTxu_nlM8V_semraAjfbH9HZpcbVUCXH2qanVPsroN1ZHCCTruEdWRwNoJOuw",
		"enr:-KG4QF0FvRL7Eqc4oURFhOkS0V6guntLnw54dYgTruM7z9TAMWhRpCrxZ7Pd536-q4qlwdW13czht8_UEWwGyJesu1gBgmlkgnY0gmlwhIHUpj2DaXA2kCYEqIAABAHQAAAAA2GdUACJc2VjcDI1NmsxoQL5iA7gNCs4SDmnXz8Isacq0EJbJfvV_uJlccoHxHU5ZYN1ZHCCI4yEdWRwNoIjjA",
		"enr:-KG4QI4reJ1D_BwCwg6EKAuo2HEWoIVVNjphtOTJP2gzPVLSTYM3NFwp39TAKw-7QiQ2NVts7DK4rjJR2BEcAwh3BckBgmlkgnY0gmlwhJB-_BiDaXA2kCQAYYABAADQAAAAAYEgYAGJc2VjcDI1NmsxoQLXzHa5K0M3F4pqErIhleMByA8votAUhUXylRT6SWX2HoN1ZHCCI4yEdWRwNoIjjA",
		"enr:-KG4QI1KOrogxK8u3Oc0QLdgkNTbAPuAMtixa6Vx05N-Bl7IOCVURUvqZ2N6JA97ts7YG1B4D3hQvZ9uQlCPYVjy1DABgmlkgnY0gmlwhLKc14yDaXA2kCoBBP8A9DxKAAAAAAAAAAGJc2VjcDI1NmsxoQLB0ZhHGRmVwXja_4o-GRN1VVJYRI11F45CTAlu1s00Q4N1ZHCCI4yEdWRwNoIjjA",
		"enr:-KG4QKU4YfXfB3_BVI7u0VvXnSJI6cqo-tCRm-Ggh3XxBImcYvrUoKUDbIjJjG9-QphuH6gzScdf69t597M0nHut4kABgmlkgnY0gmlwhAXfXlGDaXA2kCoBBP8C8BytAAAAAAAAAAGJc2VjcDI1NmsxoQL0y83XKpPgvY7XReWg9S8bdI2UUIe5dE0N7rjOIIj4xYN1ZHCCI4yEdWRwNoIjjA",
	}
	GnosisBootstrapNodes = []string{
		"enr:-Ly4QIAhiTHk6JdVhCdiLwT83wAolUFo5J4nI5HrF7-zJO_QEw3cmEGxC1jvqNNUN64Vu-xxqDKSM528vKRNCehZAfEBh2F0dG5ldHOIAAAAAAAAAACEZXRoMpCCS-QxAgAAZP__________gmlkgnY0gmlwhEFtZ5SJc2VjcDI1NmsxoQJwgL5C-30E8RJmW8gCb7sfwWvvfre7wGcCeV4X1G2wJYhzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-Ly4QDhEjlkf8fwO5uWAadexy88GXZneTuUCIPHhv98v8ZfXMtC0S1S_8soiT0CMEgoeLe9Db01dtkFQUnA9YcnYC_8Bh2F0dG5ldHOIAAAAAAAAAACEZXRoMpCCS-QxAgAAZP__________gmlkgnY0gmlwhEFtZ5WJc2VjcDI1NmsxoQMRSho89q2GKx_l2FZhR1RmnSiQr6o_9hfXfQUuW6bjMohzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-Ly4QLKgv5M2D4DYJgo6s4NG_K4zu4sk5HOLCfGCdtgoezsbfRbfGpQ4iSd31M88ec3DHA5FWVbkgIas9EaJeXia0nwBh2F0dG5ldHOIAAAAAAAAAACEZXRoMpCCS-QxAgAAZP__________gmlkgnY0gmlwhI1eYRaJc2VjcDI1NmsxoQLpK_A47iNBkVjka9Mde1F-Kie-R0sq97MCNKCxt2HwOIhzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-Ly4QF_0qvji6xqXrhQEhwJR1W9h5dXV7ZjVCN_NlosKxcgZW6emAfB_KXxEiPgKr_-CZG8CWvTiojEohG1ewF7P368Bh2F0dG5ldHOIAAAAAAAAAACEZXRoMpCCS-QxAgAAZP__________gmlkgnY0gmlwhI1eYUqJc2VjcDI1NmsxoQIpNRUT6llrXqEbjkAodsZOyWv8fxQkyQtSvH4sg2D7n4hzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-Ly4QCD5D99p36WafgTSxB6kY7D2V1ca71C49J4VWI2c8UZCCPYBvNRWiv0-HxOcbpuUdwPVhyWQCYm1yq2ZH0ukCbQBh2F0dG5ldHOIAAAAAAAAAACEZXRoMpCCS-QxAgAAZP__________gmlkgnY0gmlwhI1eYVSJc2VjcDI1NmsxoQJJMSV8iSZ8zvkgbi8cjIGEUVJeekLqT0LQha_co-siT4hzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-KK4QKXJq1QOVWuJAGige4uaT8LRPQGCVRf3lH3pxjaVScMRUfFW1eiiaz8RwOAYvw33D4EX-uASGJ5QVqVCqwccxa-Bi4RldGgykCGm-DYDAABk__________-CaWSCdjSCaXCEM0QnzolzZWNwMjU2azGhAhNvrRkpuK4MWTf3WqiOXSOePL8Zc-wKVpZ9FQx_BDadg3RjcIIjKIN1ZHCCIyg",
		"enr:-LO4QO87Rn2ejN3SZdXkx7kv8m11EZ3KWWqoIN5oXwQ7iXR9CVGd1dmSyWxOL1PGsdIqeMf66OZj4QGEJckSi6okCdWBpIdhdHRuZXRziAAAAABgAAAAhGV0aDKQPr_UhAQAAGT__________4JpZIJ2NIJpcIQj0iX1iXNlY3AyNTZrMaEDd-_eqFlWWJrUfEp8RhKT9NxdYaZoLHvsp3bbejPyOoeDdGNwgiMog3VkcIIjKA",
		"enr:-LK4QIJUAxX9uNgW4ACkq8AixjnSTcs9sClbEtWRq9F8Uy9OEExsr4ecpBTYpxX66cMk6pUHejCSX3wZkK2pOCCHWHEBh2F0dG5ldHOIAAAAAAAAAACEZXRoMpA-v9SEBAAAZP__________gmlkgnY0gmlwhCPSnDuJc2VjcDI1NmsxoQNuaAjFE-ANkH3pbeBdPiEIwjR5kxFuKaBWxHkqFuPz5IN0Y3CCIyiDdWRwgiMo",
	}
	ChiadoBootstrapNodes = []string{
		"enr:-IS4QC9xcSNOKeUBrjOX1-qwcPDGOvRK-Aql_YnRfuYsuXElQawANMLTOz1YfrZTMI07B7DAl9hmk3ic5G7ZHQbq4HsUgmlkgnY0gmlwhDNL9gKJc2VjcDI1NmsxoQOzB8HdKe07eQBOxu5nexAWECV47zxlau23oEYqoToy9YN1ZHCCIyg",
		"enr:-IS4QMpCWNqXmqbtXg7vQyYBwV2xTDpgTNpgAz060TY5cpJ3JdjuwAkLG01Vf9Vlfb0jtRhJEpj0CfteG-3K_V36bmECgmlkgnY0gmlwhDmBRt6Jc2VjcDI1NmsxoQNkoifSsk1ijP3-OR9pcL2VWCSfD5_syapyrXA83GcAvYN1ZHCCIyg",
		"enr:-IS4QBa3hl_BcjrY4z_OvhRBx7qUMBFGkjkoedGNMXgC_fzLRBsg161SipeHWAkUnSuvBg_7529-Qfxcc7CAbokn4fMCgmlkgnY0gmlwhDmA_HuJc2VjcDI1NmsxoQL8xX-V_pyU_l3AIfVokHKMN1OMUG02vcy4AMOxdyi5jIN1ZHCCIyg",
		"enr:-IS4QEuUku9zL0V3hFHt41fqmEdvphEvrOg0D4K_TgiiaePCDH2IPzt6B3O6NLHtgJNXk3UW68DL6KVBD4rjoW-nW9ACgmlkgnY0gmlwhDYnlGKJc2VjcDI1NmsxoQP3W66lisn2YOJF4B0QDEnURZ6tqzpi5gBy9rbMfpC70YN1ZHCCIyg",
	}
	HoodiBootstrapNodes = []string{
		"enr:-KG4QEfvG40PslpTF5F0SAnDMHYwQu7u9dMxVmglDyR0iKEsTUr0MilWHWKPh_Cyo0cHt0muy2SsrWpiC2sC_TRPiMcBgmlkgnY0gmlwhNRj2kKDaXA2kCoAHKALAA0CAAAAAAAAAF6Jc2VjcDI1NmsxoQIM-dQNDiL8ldy7S8t_bkW9awktKz1HHSF2Qups_K5S64N1ZHCCTryEdWRwNoJOvA",
		"enr:-KG4QDNae3UVXdwSvWbZYotO9IpGRiBDzXr4owQ1_ONk_sOtIuZoI55Ja8EGtD-kzY5I_0bTaYpVefgRK2q2hD1T8sABgmlkgnY0gmlwhIHUpj2DaXA2kCYEqIAABAHQAAAAA2GdUACJc2VjcDI1NmsxoQMu3GRf_l288UJNQcXiLp4NbOQmigxSx14ddTal4tBp9IN1ZHCCI_CEdWRwNoIj8A",
		"enr:-KG4QOOHORt2Kmo3lgoRTcqJnxH07aELtuidFEuBzN8Xdbzkfb4MblrUOXJnDEJ8RzXpTXWBEqM3q0DRphMm8xOIVbIBgmlkgnY0gmlwhJB-_BiDaXA2kCQAYYABAADQAAAAAYEgYAGJc2VjcDI1NmsxoQOf6T6A1lri5bTBzvb3sAb42Ki9L1pSqQsNzqvBUr7BjoN1ZHCCI_CEdWRwNoIj8A",
		"enr:-KG4QM0TIrjoocAJvIY2XYOa1UzeSM1c2d3rBf1QzyxchGmzJ3OPdLKUFrjBRCPDYHhq69pEB5YKmFtKOBuF63k1pB4BgmlkgnY0gmlwhLKc14yDaXA2kCoBBP8A9DxKAAAAAAAAAAGJc2VjcDI1NmsxoQNFCY3Kl3VQfYl3lqOTN8YG0598xcIrlg1mmqKzdpLm5IN1ZHCCI_CEdWRwNoIj8A",
		"enr:-KG4QLBt5eeWOp11A7l2WfR-sC5j3SYybU0PeEepotPzpt4kZE0nDFFZCy8NPjun3dcM8D4_xmYxZCB0WTnitKj7dAMBgmlkgnY0gmlwhAXfXlGDaXA2kCoBBP8C8BytAAAAAAAAAAGJc2VjcDI1NmsxoQLhrnwm2X7ZcxLideAlCmQvGkyHXMl7KXL0K-WDOdAoLIN1ZHCCI_CEdWRwNoIj8A",
	}
	BloatnetBootstrapNodes = []string{
		"enr:-Iq4QO5d3m9DzBlj1PLCovLotwN8b9mFp_MrCx-KiNjzltphcYYT7oeD-VU7qyuNJd50X3wlJwjd6C989B3DkVcQ3tiGAZfpKz9kgmlkgnY0gmlwhJ20DuWJc2VjcDI1NmsxoQJJ3h8aUO3GJHv-bdvHtsQZ2OEisutelYfGjXO4lSg8BYN1ZHCCIzI",
		"enr:-LK4QL8T5e1VWIkPmwdj_tYp0aR-GAqiKg2dO6azs25df44IT6TTZt-iybpRpAblEWEARfYKr3LWglSS0TNzlQ243nUEh2F0dG5ldHOIAAAAAAAAAAyEZXRoMpCpeSKMYDZEaf__________gmlkgnY0gmlwhJ20DuWJc2VjcDI1NmsxoQPlfW3XDntHy35jQwan5Cyesx4lrVVXDdyfOlcsnBL6S4N0Y3CCIyiDdWRwgiMo",
		"enr:-N24QFEzQ_JIL0cEz4HROg-YhNJgX75kjiawDIhTt3DGKU-sYnxnTfOuCeO6B3mS0nl7-aNSPMXPzl8Gi4knbOjbGkkDh2F0dG5ldHOIAAAAAAAABgCGY2xpZW500YpMaWdodGhvdXNlhTguMS4whGV0aDKQqXkijGA2RGn__________4JpZIJ2NIJpcITOvTovhHF1aWOCIymJc2VjcDI1NmsxoQL8higsdFOIx759KuDWcM09KXKQvMqTARVKnN6S5qELUohzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-N24QPb7SqEEvJK5ws9HxJWC4K0kcSJW5ZwlWDRo7TEM2w0xIXQMRJjT8hYVlYx5e_KWZa2JMEF6kNfQ0XVijo_5a5IDh2F0dG5ldHOIAAAAYAAAAACGY2xpZW500YpMaWdodGhvdXNlhTguMS4whGV0aDKQqXkijGA2RGn__________4JpZIJ2NIJpcISdtA7mhHF1aWOCIymJc2VjcDI1NmsxoQJMmRIjDEBzk1RE01Bvb_fIXG9ZfxKs92CypoBJTE6y44hzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-N24QHsp9pbbf-6tYpyaUP1eaXNbUKgkQ_kkVOqxAgF3vOrIHjDbeqVltdhkHVVzD4C4lC9zhP5HbLplCZrw5c9idNsDh2F0dG5ldHOIAAAAAMAAAACGY2xpZW500YpMaWdodGhvdXNlhTguMS4whGV0aDKQqXkijGA2RGn__________4JpZIJ2NIJpcISdtA7jhHF1aWOCIymJc2VjcDI1NmsxoQJMAIcNubXwQuD9RYFo4rcOc58C5YqexXLAS5sFzWJNTohzeW5jbmV0cwCDdGNwgiMog3VkcIIjKA",
		"enr:-Le4QGFJJPou4aP5ghuvjc_aIohwh1-hE2f2M3Ec5Qn4CJbQTMCMmzEDA8L5eiv9pLwjmrR9xcPky9S-U1YFTUo2_7cDh2F0dG5ldHOIAAADAAAAAACDY2djBIRldGgykKl5IoxgNkRp__________-CaWSCdjSCaXCEnbQO4olzZWNwMjU2azGhAlvTDd_xk8EfKIqq0uqh7RYxTkVq4KjYoE0rB75SyzGqg3RjcIIjKIN1ZHCCIyg",
		"enr:-Mq4QGYx7TrWf9SO6dJUxcON0pT6G3LsoeHXxl7FvEOlPQpSK-pc6jqWk3REApaO5mIUzLcz9SK29Zj0naftKvJg-6eGAZxwhJQCh2F0dG5ldHOIAAAAAAAAAAyEZXRoMpCpeSKMcAAAAP__________gmlkgnY0gmlwhJ20DuGEcXVpY4IyyIlzZWNwMjU2azGhA3rJ9h5udMo-Bz4vMDH1h1YSDoKRiE4oYK6xOMictvbziHN5bmNuZXRzD4N0Y3CCIyiDdWRwgiMo",
		"enr:-LK4QFs_NfU-2-9t1yjePgJFVsZZoVsEx_mXN8BkKgo5f30CIUtZcxAfcDL5bE33Y77fD4rcOXD9OGbO360Vvpk9oZcEh2F0dG5ldHOIDAAAAAAAAACEZXRoMpCpeSKMYDZEaf__________gmlkgnY0gmlwhJ20DuSJc2VjcDI1NmsxoQIwulbHaiOcC3DFsV7btzBVbU1jBIM0BpwsunpYg-t8OoN0Y3CCIyiDdWRwgiMo",
	}
)

type NetworkConfig struct {
	GossipMaxSize                   uint64             `yaml:"MAX_PAYLOAD_SIZE" json:"MAX_PAYLOAD_SIZE,string"`                                     // The maximum allowed size of uncompressed gossip messages.
	GossipMaxSizeBellatrix          uint64             `yaml:"GOSSIP_MAX_SIZE_BELLATRIX" json:"GOSSIP_MAX_SIZE_BELLATRIX,string"`                   // The maximum allowed size of bellatrix uncompressed gossip messages.
	MaxChunkSize                    uint64             `yaml:"MAX_CHUNK_SIZE" json:"MAX_CHUNK_SIZE,string"`                                         // The maximum allowed size of uncompressed req/resp chunked responses.
	AttestationSubnetCount          uint64             `yaml:"ATTESTATION_SUBNET_COUNT" json:"ATTESTATION_SUBNET_COUNT,string"`                     // The number of attestation subnets used in the gossipsub protocol.
	AttestationSubnetCountIzar      uint64             `yaml:"ATTESTATION_SUBNET_COUNT_IZAR" json:"ATTESTATION_SUBNET_COUNT_IZAR,string"`           // The number of attestation subnets used in the gossipsub protocol from Izar.
	AttestationPropagationSlotRange uint64             `yaml:"ATTESTATION_PROPAGATION_SLOT_RANGE" json:"ATTESTATION_PROPAGATION_SLOT_RANGE,string"` // The maximum number of slots during which an attestation can be propagated.
	AttestationSubnetPrefixBits     uint64             `yaml:"ATTESTATION_SUBNET_PREFIX_BITS" json:"ATTESTATION_SUBNET_PREFIX_BITS,string"`         // The number of bits in the subnet prefix.
	MessageDomainInvalidSnappy      ConfigHex4Bytes    `yaml:"-" json:"MESSAGE_DOMAIN_INVALID_SNAPPY"`                                              // 4-byte domain for gossip message-id isolation of invalid snappy messages
	MessageDomainValidSnappy        ConfigHex4Bytes    `yaml:"-" json:"MESSAGE_DOMAIN_VALID_SNAPPY"`                                                // 4-byte domain for gossip message-id isolation of valid snappy messages
	MaximumGossipClockDisparity     ConfigDurationMSec `yaml:"-" json:"MAXIMUM_GOSSIP_CLOCK_DISPARITY"`                                             // The maximum milliseconds of clock disparity assumed between honest nodes.
	TtfbTimeout                     ConfigDurationSec  `yaml:"-" json:"TTFB_TIMEOUT"`                                                               // The maximum time to wait for first byte of request response (time-to-first-byte).
	RespTimeout                     ConfigDurationSec  `yaml:"-" json:"RESP_TIMEOUT"`                                                               // The maximum time for complete response transfer.

	// DiscoveryV5 Config
	Eth2key                    string `yaml:"-" json:"-"` // ETH2Key is the ENR key of the Ethereum consensus object in an enr.
	AttSubnetKey               string `yaml:"-" json:"-"` // AttSubnetKey is the ENR key of the subnet bitfield in the enr.
	SyncCommsSubnetKey         string `yaml:"-" json:"-"` // SyncCommsSubnetKey is the ENR key of the sync committee subnet bitfield in the enr.
	CgcKey                     string `yaml:"-" json:"-"` // CgcKey is the ENR key of the CGC in the enr.
	NfdKey                     string `yaml:"-" json:"-"` // NfdKey is the ENR key of the NFD in the enr.
	MinimumPeersInSubnetSearch uint64 `yaml:"-" json:"-"` // PeersInSubnetSearch is the required amount of peers that we need to be able to lookup in a subnet search.

	BootNodes   []string `yaml:"-" json:"-"`
	StaticPeers []string `yaml:"-" json:"-"`
}

// MaxCompressedPayloadSize is the spec's max_compressed_len(MAX_PAYLOAD_SIZE): the largest
// snappy encoding of a payload within the uncompressed limit.
func (n *NetworkConfig) MaxCompressedPayloadSize() uint64 {
	return 32 + n.GossipMaxSize + n.GossipMaxSize/6
}

// MaxGossipMessageSize is the spec's max_message_size(): the largest gossipsub RPC frame
// a peer may send, max_compressed_len(payload) plus 1024 bytes of framing, at least 1 MiB.
func (n *NetworkConfig) MaxGossipMessageSize() uint64 {
	return max(n.MaxCompressedPayloadSize()+1024, 1<<20)
}

func (n *NetworkConfig) AttestationSubnetCountForVersion(version StateVersion) uint64 {
	if version >= IzarVersion {
		if n.AttestationSubnetCountIzar != 0 {
			return n.AttestationSubnetCountIzar
		}
		return 1
	}
	return n.AttestationSubnetCount
}

var NetworkConfigs map[NetworkType]NetworkConfig = map[NetworkType]NetworkConfig{
	chainspec.MainnetChainID: {
		GossipMaxSize:                   10485760,
		GossipMaxSizeBellatrix:          15728640,
		MaxChunkSize:                    MaxChunkSize,
		AttestationSubnetCount:          64,
		AttestationSubnetCountIzar:      1,
		AttestationPropagationSlotRange: 32,
		AttestationSubnetPrefixBits:     6,
		TtfbTimeout:                     ConfigDurationSec(ReqTimeout),
		RespTimeout:                     ConfigDurationSec(RespTimeout),
		MaximumGossipClockDisparity:     ConfigDurationMSec(500 * time.Millisecond),
		MessageDomainInvalidSnappy:      [4]byte{0o0, 0o0, 0o0, 0o0},
		MessageDomainValidSnappy:        [4]byte{0o1, 0o0, 0o0, 0o0},
		Eth2key:                         "eth2",
		AttSubnetKey:                    "attnets",
		SyncCommsSubnetKey:              "syncnets",
		CgcKey:                          "cgc",
		NfdKey:                          "nfd",
		MinimumPeersInSubnetSearch:      20,
		BootNodes:                       MainnetBootstrapNodes,
	},

	chainspec.SepoliaChainID: {
		GossipMaxSize:                   10485760,
		GossipMaxSizeBellatrix:          15728640,
		MaxChunkSize:                    15728640,
		AttestationSubnetCount:          64,
		AttestationSubnetCountIzar:      1,
		AttestationPropagationSlotRange: 32,
		AttestationSubnetPrefixBits:     6,
		TtfbTimeout:                     ConfigDurationSec(ReqTimeout),
		RespTimeout:                     ConfigDurationSec(RespTimeout),
		MaximumGossipClockDisparity:     ConfigDurationMSec(500 * time.Millisecond),
		MessageDomainInvalidSnappy:      [4]byte{0o0, 0o0, 0o0, 0o0},
		MessageDomainValidSnappy:        [4]byte{0o1, 0o0, 0o0, 0o0},
		Eth2key:                         "eth2",
		AttSubnetKey:                    "attnets",
		SyncCommsSubnetKey:              "syncnets",
		CgcKey:                          "cgc",
		NfdKey:                          "nfd",
		MinimumPeersInSubnetSearch:      20,
		BootNodes:                       SepoliaBootstrapNodes,
	},

	chainspec.GnosisChainID: {
		GossipMaxSize:                   10485760,
		GossipMaxSizeBellatrix:          15728640,
		MaxChunkSize:                    15728640, // 15 MiB
		AttestationSubnetCount:          64,
		AttestationSubnetCountIzar:      1,
		AttestationPropagationSlotRange: 32,
		AttestationSubnetPrefixBits:     6,
		TtfbTimeout:                     ConfigDurationSec(ReqTimeout),
		RespTimeout:                     ConfigDurationSec(RespTimeout),
		MaximumGossipClockDisparity:     ConfigDurationMSec(500 * time.Millisecond),
		MessageDomainInvalidSnappy:      [4]byte{0o0, 0o0, 0o0, 0o0},
		MessageDomainValidSnappy:        [4]byte{0o1, 0o0, 0o0, 0o0},
		Eth2key:                         "eth2",
		AttSubnetKey:                    "attnets",
		SyncCommsSubnetKey:              "syncnets",
		CgcKey:                          "cgc",
		NfdKey:                          "nfd",
		MinimumPeersInSubnetSearch:      20,
		BootNodes:                       GnosisBootstrapNodes,
	},

	chainspec.ChiadoChainID: {
		GossipMaxSize:                   10485760,
		GossipMaxSizeBellatrix:          15728640,
		MaxChunkSize:                    15728640, // 15 MiB
		AttestationSubnetCount:          64,
		AttestationSubnetCountIzar:      1,
		AttestationPropagationSlotRange: 32,
		AttestationSubnetPrefixBits:     6,
		TtfbTimeout:                     ConfigDurationSec(ReqTimeout),
		RespTimeout:                     ConfigDurationSec(RespTimeout),
		MaximumGossipClockDisparity:     ConfigDurationMSec(500 * time.Millisecond),
		MessageDomainInvalidSnappy:      [4]byte{0o0, 0o0, 0o0, 0o0},
		MessageDomainValidSnappy:        [4]byte{0o1, 0o0, 0o0, 0o0},
		Eth2key:                         "eth2",
		AttSubnetKey:                    "attnets",
		SyncCommsSubnetKey:              "syncnets",
		CgcKey:                          "cgc",
		NfdKey:                          "nfd",
		MinimumPeersInSubnetSearch:      20,
		BootNodes:                       ChiadoBootstrapNodes,
	},

	chainspec.HoodiChainID: {
		GossipMaxSize:                   10485760,
		GossipMaxSizeBellatrix:          15728640,
		MaxChunkSize:                    15728640, // 15 MiB
		AttestationSubnetCount:          64,
		AttestationSubnetCountIzar:      1,
		AttestationPropagationSlotRange: 32,
		AttestationSubnetPrefixBits:     6,
		TtfbTimeout:                     ConfigDurationSec(ReqTimeout),
		RespTimeout:                     ConfigDurationSec(RespTimeout),
		MaximumGossipClockDisparity:     ConfigDurationMSec(500 * time.Millisecond),
		MessageDomainInvalidSnappy:      [4]byte{0o0, 0o0, 0o0, 0o0},
		MessageDomainValidSnappy:        [4]byte{0o1, 0o0, 0o0, 0o0},
		Eth2key:                         "eth2",
		AttSubnetKey:                    "attnets",
		SyncCommsSubnetKey:              "syncnets",
		CgcKey:                          "cgc",
		NfdKey:                          "nfd",
		MinimumPeersInSubnetSearch:      20,
		BootNodes:                       HoodiBootstrapNodes,
	},

	chainspec.BloatnetNetworkID: { // Bloatnet - uses mainnet config
		GossipMaxSize:                   10485760,
		GossipMaxSizeBellatrix:          15728640,
		MaxChunkSize:                    MaxChunkSize,
		AttestationSubnetCount:          64,
		AttestationSubnetCountIzar:      1,
		AttestationPropagationSlotRange: 32,
		AttestationSubnetPrefixBits:     6,
		TtfbTimeout:                     ConfigDurationSec(ReqTimeout),
		RespTimeout:                     ConfigDurationSec(RespTimeout),
		MaximumGossipClockDisparity:     ConfigDurationMSec(500 * time.Millisecond),
		MessageDomainInvalidSnappy:      [4]byte{0o0, 0o0, 0o0, 0o0},
		MessageDomainValidSnappy:        [4]byte{0o1, 0o0, 0o0, 0o0},
		Eth2key:                         "eth2",
		AttSubnetKey:                    "attnets",
		SyncCommsSubnetKey:              "syncnets",
		CgcKey:                          "cgc",
		NfdKey:                          "nfd",
		MinimumPeersInSubnetSearch:      20,
		BootNodes:                       BloatnetBootstrapNodes,
	},
}

// Trusted checkpoint sync endpoints: https://eth-clients.github.io/checkpoint-sync-endpoints/
var CheckpointSyncEndpoints = map[NetworkType][]string{
	chainspec.MainnetChainID: {
		"https://sync.invis.tools/eth/v2/debug/beacon/states/finalized",
		"https://sync-mainnet.beaconcha.in/eth/v2/debug/beacon/states/finalized",
		"https://mainnet-checkpoint-sync.attestant.io/eth/v2/debug/beacon/states/finalized",
		"https://mainnet-checkpoint-sync.stakely.io/eth/v2/debug/beacon/states/finalized",
		"https://checkpointz.pietjepuk.net/eth/v2/debug/beacon/states/finalized",
	},
	chainspec.SepoliaChainID: {
		//"https://beaconstate-sepolia.chainsafe.io/eth/v2/debug/beacon/states/finalized",
		//"https://sepolia.beaconstate.info/eth/v2/debug/beacon/states/finalized",
		"https://checkpoint-sync.sepolia.ethpandaops.io/eth/v2/debug/beacon/states/finalized",
	},
	chainspec.GnosisChainID: {
		//"https://checkpoint.gnosis.gateway.fm/eth/v2/debug/beacon/states/finalized",
		"https://checkpoint.gnosischain.com/eth/v2/debug/beacon/states/finalized",
	},
	chainspec.ChiadoChainID: {
		"https://checkpoint.chiadochain.net/eth/v2/debug/beacon/states/finalized",
	},
	chainspec.HoodiChainID: {
		"https://checkpoint-sync.hoodi.ethpandaops.io/eth/v2/debug/beacon/states/finalized",
		"https://hoodi-checkpoint-sync.attestant.io/eth/v2/debug/beacon/states/finalized",
	},
	chainspec.BloatnetNetworkID: {
		"https://checkpoint-sync.perf-devnet-3.ethpandaops.io/eth/v2/debug/beacon/states/finalized",
	},
}

// ConfigurableCheckpointsURLs is customized by the user to specify the checkpoint sync endpoints.
var ConfigurableCheckpointsURLs = []string{}

// MinEpochsForBlockRequests returns the configured block-serving window.
// Configurations without the field use the consensus-spec default formula.
func (b *BeaconChainConfig) MinEpochsForBlockRequests() uint64 {
	if b.MinEpochsForBlockRequestsConfig != 0 {
		return b.MinEpochsForBlockRequestsConfig
	}
	return b.MinValidatorWithdrawabilityDelay + b.ChurnLimitQuotient/2
}

// MinSlotsForBlobsSidecarsRequest returns the configured blob-serving window in slots.
func (b *BeaconChainConfig) MinSlotsForBlobsSidecarsRequest() uint64 {
	return b.MinEpochsForBlobSidecarsRequests * b.SlotsPerEpoch
}

// BlockServeRangeStartSlot returns the first slot in the mandatory block-serving range.
func (b *BeaconChainConfig) BlockServeRangeStartSlot(currentSlot uint64) uint64 {
	return serveRangeStartSlot(currentSlot, b.SlotsPerEpoch, b.MinEpochsForBlockRequests(), 0)
}

// BlobSidecarServeRangeStartSlot returns the first slot in the mandatory blob-serving range.
func (b *BeaconChainConfig) BlobSidecarServeRangeStartSlot(currentSlot uint64) uint64 {
	return serveRangeStartSlot(currentSlot, b.SlotsPerEpoch, b.MinEpochsForBlobSidecarsRequests, b.DenebForkEpoch)
}

// DataColumnSidecarServeRangeStartSlot returns the first slot in the mandatory data-column-serving range.
func (b *BeaconChainConfig) DataColumnSidecarServeRangeStartSlot(currentSlot uint64) uint64 {
	return serveRangeStartSlot(currentSlot, b.SlotsPerEpoch, b.MinEpochsForDataColumnSidecarsRequests, b.FuluForkEpoch)
}

func serveRangeStartSlot(currentSlot, slotsPerEpoch, minEpochs, forkEpoch uint64) uint64 {
	if slotsPerEpoch == 0 {
		return 0
	}
	currentEpoch := currentSlot / slotsPerEpoch
	if currentEpoch < forkEpoch {
		return 0
	}
	return max(forkEpoch, currentEpoch-min(currentEpoch, minEpochs)) * slotsPerEpoch
}

// MaxRequestPayloadsLimit falls back to MAX_REQUEST_BLOCKS_DENEB for configs
// predating MAX_REQUEST_PAYLOADS.
func (b *BeaconChainConfig) MaxRequestPayloadsLimit() uint64 {
	if b.MaxRequestPayloads != 0 {
		return b.MaxRequestPayloads
	}
	return b.MaxRequestBlocksDeneb
}

type ConfigDurationSec time.Duration

func (d *ConfigDurationSec) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, "\"%d\"", int64(time.Duration(*d).Seconds())), nil
}

type ConfigDurationMSec time.Duration

func (d *ConfigDurationMSec) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, "\"%d\"", time.Duration(*d).Milliseconds()), nil
}

type ConfigByte byte

func (b ConfigByte) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, "\"0x%02x\"", b), nil
}

type ConfigForkVersion uint32

func (v ConfigForkVersion) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, "\"0x%08x\"", v), nil
}

type VersionScheduleEntry struct {
	Epoch        uint64 `yaml:"EPOCH" json:"EPOCH,string"`
	StateVersion StateVersion
}

type ConfigHex4Bytes [4]byte

func (b ConfigHex4Bytes) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, `"0x%s"`, hex.EncodeToString(b[:])), nil
}

type BlobParameters struct {
	Epoch            uint64 `yaml:"EPOCH" json:"EPOCH,string"`
	MaxBlobsPerBlock uint64 `yaml:"MAX_BLOBS_PER_BLOCK" json:"MAX_BLOBS_PER_BLOCK,string"`
}

type GasLimitScheduleEntry struct {
	Epoch    uint64 `yaml:"EPOCH" json:"EPOCH,string"`
	GasLimit uint64 `yaml:"GAS_LIMIT" json:"GAS_LIMIT,string"`
}

// BeaconChainConfig contains constant configs for node to participate in beacon chain.
type BeaconChainConfig struct {
	// Constants (non-configurable)
	GenesisSlot              uint64 `yaml:"GENESIS_SLOT" json:"GENESIS_SLOT,string"`                               // GenesisSlot represents the first canonical slot number of the beacon chain.
	GenesisEpoch             uint64 `yaml:"GENESIS_EPOCH" json:"GENESIS_EPOCH,string"`                             // GenesisEpoch represents the first canonical epoch number of the beacon chain.
	FarFutureEpoch           uint64 `yaml:"FAR_FUTURE_EPOCH" json:"FAR_FUTURE_EPOCH,string"`                       // FarFutureEpoch represents a epoch extremely far away in the future used as the default penalization epoch for validators.
	FarFutureSlot            uint64 `yaml:"FAR_FUTURE_SLOT" json:"FAR_FUTURE_SLOT,string"`                         // FarFutureSlot represents a slot extremely far away in the future.
	BaseRewardsPerEpoch      uint64 `yaml:"BASE_REWARDS_PER_EPOCH" json:"BASE_REWARDS_PER_EPOCH,string"`           // BaseRewardsPerEpoch is used to calculate the per epoch rewards.
	DepositContractTreeDepth uint64 `yaml:"DEPOSIT_CONTRACT_TREE_DEPTH" json:"DEPOSIT_CONTRACT_TREE_DEPTH,string"` // DepositContractTreeDepth depth of the Merkle trie of deposits in the validator deposit contract on the PoW chain.
	JustificationBitsLength  uint64 `yaml:"JUSTIFICATION_BITS_LENGTH" json:"JUSTIFICATION_BITS_LENGTH,string"`     // JustificationBitsLength defines number of epochs to track when implementing k-finality in Casper FFG.

	// Misc constants.
	PresetBase                       string     `yaml:"PRESET_BASE" spec:"true" json:"PRESET_BASE"`                                                            // PresetBase represents the underlying spec preset this config is based on.
	ConfigName                       string     `yaml:"CONFIG_NAME" spec:"true" json:"CONFIG_NAME"`                                                            // ConfigName for allowing an easy human-readable way of knowing what chain is being used.
	TargetCommitteeSize              uint64     `yaml:"TARGET_COMMITTEE_SIZE" spec:"true" json:"TARGET_COMMITTEE_SIZE,string"`                                 // TargetCommitteeSize is the number of validators in a committee when the chain is healthy.
	MaxValidatorsPerCommittee        uint64     `yaml:"MAX_VALIDATORS_PER_COMMITTEE" spec:"true" json:"MAX_VALIDATORS_PER_COMMITTEE,string"`                   // MaxValidatorsPerCommittee defines the upper bound of the size of a committee.
	MaxCommitteesPerSlot             uint64     `yaml:"MAX_COMMITTEES_PER_SLOT" spec:"true" json:"MAX_COMMITTEES_PER_SLOT,string"`                             // MaxCommitteesPerSlot defines the max amount of committee in a single slot.
	MinPerEpochChurnLimit            uint64     `yaml:"MIN_PER_EPOCH_CHURN_LIMIT" spec:"true" json:"MIN_PER_EPOCH_CHURN_LIMIT,string"`                         // MinPerEpochChurnLimit is the minimum amount of churn allotted for validator rotations.
	ChurnLimitQuotient               uint64     `yaml:"CHURN_LIMIT_QUOTIENT" spec:"true" json:"CHURN_LIMIT_QUOTIENT,string"`                                   // ChurnLimitQuotient is used to determine the limit of how many validators can rotate per epoch.
	MaxPerEpochActivationChurnLimit  uint64     `yaml:"MAX_PER_EPOCH_ACTIVATION_CHURN_LIMIT" spec:"true" json:"MAX_PER_EPOCH_ACTIVATION_CHURN_LIMIT,string"`   // MaxPerEpochActivationChurnLimit defines the maximum amount of churn allowed in one epoch from deneb.
	ShuffleRoundCount                uint64     `yaml:"SHUFFLE_ROUND_COUNT" spec:"true" json:"SHUFFLE_ROUND_COUNT,string"`                                     // ShuffleRoundCount is used for retrieving the permuted index.
	MinGenesisActiveValidatorCount   uint64     `yaml:"MIN_GENESIS_ACTIVE_VALIDATOR_COUNT" spec:"true" json:"MIN_GENESIS_ACTIVE_VALIDATOR_COUNT,string"`       // MinGenesisActiveValidatorCount defines how many validator deposits needed to kick off beacon chain.
	MinGenesisTime                   uint64     `yaml:"MIN_GENESIS_TIME" spec:"true" json:"MIN_GENESIS_TIME,string"`                                           // MinGenesisTime is the time that needed to pass before kicking off beacon chain.
	TargetAggregatorsPerCommittee    uint64     `yaml:"TARGET_AGGREGATORS_PER_COMMITTEE" spec:"true" json:"TARGET_AGGREGATORS_PER_COMMITTEE,string"`           // TargetAggregatorsPerCommittee defines the number of aggregators inside one committee.
	HysteresisQuotient               uint64     `yaml:"HYSTERESIS_QUOTIENT" spec:"true" json:"HYSTERESIS_QUOTIENT,string"`                                     // HysteresisQuotient defines the hysteresis quotient for effective balance calculations.
	HysteresisDownwardMultiplier     uint64     `yaml:"HYSTERESIS_DOWNWARD_MULTIPLIER" spec:"true" json:"HYSTERESIS_DOWNWARD_MULTIPLIER,string"`               // HysteresisDownwardMultiplier defines the hysteresis downward multiplier for effective balance calculations.
	HysteresisUpwardMultiplier       uint64     `yaml:"HYSTERESIS_UPWARD_MULTIPLIER" spec:"true" json:"HYSTERESIS_UPWARD_MULTIPLIER,string"`                   // HysteresisUpwardMultiplier defines the hysteresis upward multiplier for effective balance calculations.
	MinEpochsForBlobSidecarsRequests uint64     `yaml:"MIN_EPOCHS_FOR_BLOB_SIDECARS_REQUESTS" spec:"true" json:"MIN_EPOCHS_FOR_BLOB_SIDECARS_REQUESTS,string"` // MinEpochsForBlobSidecarsRequests defines the minimum number of epochs to wait before requesting blobs sidecars.
	MinEpochsForBlockRequestsConfig  uint64     `yaml:"MIN_EPOCHS_FOR_BLOCK_REQUESTS" spec:"true" json:"MIN_EPOCHS_FOR_BLOCK_REQUESTS,string"`                 // MinEpochsForBlockRequestsConfig defines the minimum epoch range over which a node must serve blocks.
	FieldElementsPerBlob             uint64     `yaml:"FIELD_ELEMENTS_PER_BLOB" spec:"true" json:"FIELD_ELEMENTS_PER_BLOB,string"`                             // FieldElementsPerBlob defines the number of field elements per blob.
	MaxBytesPerTransaction           uint64     `yaml:"MAX_BYTES_PER_TRANSACTION" spec:"true" json:"MAX_BYTES_PER_TRANSACTION,string"`                         // MaxBytesPerTransaction defines the maximum number of bytes per transaction.
	MaxExtraDataBytes                uint64     `yaml:"MAX_EXTRA_DATA_BYTES" spec:"true" json:"MAX_EXTRA_DATA_BYTES,string"`                                   // MaxExtraDataBytes defines the maximum number of bytes in the extra data field.
	MaxRequestBlobSidecars           uint64     `yaml:"MAX_REQUEST_BLOB_SIDECARS" spec:"true" json:"MAX_REQUEST_BLOB_SIDECARS,string"`                         // MaxRequestBlobSidecars defines the maximum number of blob sidecars to request.
	MaxRequestBlobSidecarsElectra    uint64     `yaml:"MAX_REQUEST_BLOB_SIDECARS_ELECTRA" spec:"true" json:"MAX_REQUEST_BLOB_SIDECARS_ELECTRA,string"`         // MaxRequestBlobSidecarsElectra defines the maximum number of blob sidecars to request in Electra.
	MaxRequestBlocks                 uint64     `yaml:"MAX_REQUEST_BLOCKS" spec:"true" json:"MAX_REQUEST_BLOCKS,string"`                                       // Maximum number of blocks in a single request
	MaxRequestBlocksDeneb            uint64     `yaml:"MAX_REQUEST_BLOCKS_DENEB" spec:"true" json:"MAX_REQUEST_BLOCKS_DENEB,string"`                           // Maximum number of blocks in a single request
	MinTransactionGas                uint64     `yaml:"MIN_TRANSACTION_GAS" spec:"true" json:"MIN_TRANSACTION_GAS,string"`
	MaxRequestPayloads               uint64     `yaml:"MAX_REQUEST_PAYLOADS" spec:"true" json:"MAX_REQUEST_PAYLOADS,string"`                 // Maximum number of execution payload envelopes in a single request
	MaxTransactionsPerPayload        uint64     `yaml:"MAX_TRANSACTIONS_PER_PAYLOAD" spec:"true" json:"MAX_TRANSACTIONS_PER_PAYLOAD,string"` // MaxTransactionsPerPayload defines the maximum number of transactions in a single payload.
	SubnetsPerNode                   uint64     `yaml:"SUBNETS_PER_NODE" spec:"true" json:"SUBNETS_PER_NODE,string"`                         // SubnetsPerNode defines the number of subnets a node can subscribe to.
	VersionedHashVersionKzg          ConfigByte `yaml:"VERSIONED_HASH_VERSION_KZG" spec:"true" json:"VERSIONED_HASH_VERSION_KZG"`            // VersionedHashVersionKzg is the version of the versioned hash used in KZG commitments.

	// Gwei value constants.
	MinDepositAmount           uint64 `yaml:"MIN_DEPOSIT_AMOUNT" spec:"true" json:"MIN_DEPOSIT_AMOUNT,string"`                       // MinDepositAmount is the minimum amount of Gwei a validator can send to the deposit contract at once (lower amounts will be reverted).
	MaxEffectiveBalance        uint64 `yaml:"MAX_EFFECTIVE_BALANCE" spec:"true" json:"MAX_EFFECTIVE_BALANCE,string"`                 // MaxEffectiveBalance is the maximal amount of Gwei that is effective for staking.
	MaxEffectiveBalanceElectra uint64 `yaml:"MAX_EFFECTIVE_BALANCE_ELECTRA" spec:"true" json:"MAX_EFFECTIVE_BALANCE_ELECTRA,string"` // MaxEffectiveBalanceElectra is the maximal amount of Gwei that is effective for staking in Electra.
	MinActivationBalance       uint64 `yaml:"MIN_ACTIVATION_BALANCE" spec:"true" json:"MIN_ACTIVATION_BALANCE,string"`               // MinActivationBalance is the minimal GWei a validator needs to have before activated.
	EjectionBalance            uint64 `yaml:"EJECTION_BALANCE" spec:"true" json:"EJECTION_BALANCE,string"`                           // EjectionBalance is the minimal GWei a validator needs to have before ejected.
	EffectiveBalanceIncrement  uint64 `yaml:"EFFECTIVE_BALANCE_INCREMENT" spec:"true" json:"EFFECTIVE_BALANCE_INCREMENT,string"`     // EffectiveBalanceIncrement is used for converting the high balance into the low balance for validators.

	// Initial value constants.
	BLSWithdrawalPrefixByte         ConfigByte `yaml:"BLS_WITHDRAWAL_PREFIX" spec:"true" json:"BLS_WITHDRAWAL_PREFIX"`                   // BLSWithdrawalPrefixByte is used for BLS withdrawal and it's the first byte.
	ETH1AddressWithdrawalPrefixByte ConfigByte `yaml:"ETH1_ADDRESS_WITHDRAWAL_PREFIX" spec:"true" json:"ETH1_ADDRESS_WITHDRAWAL_PREFIX"` // ETH1_ADDRESS_WITHDRAWAL_PREFIX is used for withdrawals and it's the first byte.

	// Time parameters constants.
	GenesisDelay                              uint64 `yaml:"GENESIS_DELAY" spec:"true" json:"GENESIS_DELAY,string"`                                             // GenesisDelay is the minimum number of seconds to delay starting the Ethereum Beacon Chain genesis. Must be at least 1 second.
	MinAttestationInclusionDelay              uint64 `yaml:"MIN_ATTESTATION_INCLUSION_DELAY" spec:"true" json:"MIN_ATTESTATION_INCLUSION_DELAY,string"`         // MinAttestationInclusionDelay defines how many slots validator has to wait to include attestation for beacon block.
	SecondsPerSlot                            uint64 `yaml:"SECONDS_PER_SLOT" spec:"true" json:"SECONDS_PER_SLOT,string"`                                       // SecondsPerSlot is how many seconds are in a single slot.
	SlotsPerEpoch                             uint64 `yaml:"SLOTS_PER_EPOCH" spec:"true" json:"SLOTS_PER_EPOCH,string"`                                         // SlotsPerEpoch is the number of slots in an epoch.
	MinSeedLookahead                          uint64 `yaml:"MIN_SEED_LOOKAHEAD" spec:"true" json:"MIN_SEED_LOOKAHEAD,string"`                                   // MinSeedLookahead is the duration of randao look ahead seed.
	MaxSeedLookahead                          uint64 `yaml:"MAX_SEED_LOOKAHEAD" spec:"true" json:"MAX_SEED_LOOKAHEAD,string"`                                   // MaxSeedLookahead is the duration a validator has to wait for entry and exit in epoch.
	EpochsPerEth1VotingPeriod                 uint64 `yaml:"EPOCHS_PER_ETH1_VOTING_PERIOD" spec:"true" json:"EPOCHS_PER_ETH1_VOTING_PERIOD,string"`             // EpochsPerEth1VotingPeriod defines how often the merkle root of deposit receipts get updated in beacon node on per epoch basis.
	SlotsPerHistoricalRoot                    uint64 `yaml:"SLOTS_PER_HISTORICAL_ROOT" spec:"true" json:"SLOTS_PER_HISTORICAL_ROOT,string"`                     // SlotsPerHistoricalRoot defines how often the historical root is saved.
	MinValidatorWithdrawabilityDelay          uint64 `yaml:"MIN_VALIDATOR_WITHDRAWABILITY_DELAY" spec:"true" json:"MIN_VALIDATOR_WITHDRAWABILITY_DELAY,string"` // MinValidatorWithdrawabilityDelay is the shortest amount of time a validator has to wait to withdraw.
	ShardCommitteePeriod                      uint64 `yaml:"SHARD_COMMITTEE_PERIOD" spec:"true" json:"SHARD_COMMITTEE_PERIOD,string"`                           // ShardCommitteePeriod is the minimum amount of epochs a validator must participate before exiting.
	MinEpochsToInactivityPenalty              uint64 `yaml:"MIN_EPOCHS_TO_INACTIVITY_PENALTY" spec:"true" json:"MIN_EPOCHS_TO_INACTIVITY_PENALTY,string"`       // MinEpochsToInactivityPenalty defines the minimum amount of epochs since finality to begin penalizing inactivity.
	Eth1FollowDistance                        uint64 `yaml:"ETH1_FOLLOW_DISTANCE" spec:"true" json:"ETH1_FOLLOW_DISTANCE,string"`                               // Eth1FollowDistance is the number of eth1.0 blocks to wait before considering a new deposit for voting. This only applies after the chain as been started.
	SafeSlotsToUpdateJustified                uint64 `yaml:"SAFE_SLOTS_TO_UPDATE_JUSTIFIED" spec:"true" json:"SAFE_SLOTS_TO_UPDATE_JUSTIFIED,string"`           // SafeSlotsToUpdateJustified is the minimal slots needed to update justified check point.
	DeprecatedSafeSlotsToImportOptimistically uint64 `yaml:"SAFE_SLOTS_TO_IMPORT_OPTIMISTICALLY" spec:"true" json:"SAFE_SLOTS_TO_IMPORT_OPTIMISTICALLY,string"` // SafeSlotsToImportOptimistically is the minimal number of slots to wait before importing optimistically a pre-merge block
	SecondsPerETH1Block                       uint64 `yaml:"SECONDS_PER_ETH1_BLOCK" spec:"true" json:"SECONDS_PER_ETH1_BLOCK,string"`                           // SecondsPerETH1Block is the approximate time for a single eth1 block to be produced.

	// Fork choice algorithm constants.
	ProposerScoreBoost       uint64 `yaml:"PROPOSER_SCORE_BOOST" spec:"true" json:"PROPOSER_SCORE_BOOST,string"` // ProposerScoreBoost defines a value that is a % of the committee weight for fork-choice boosting.
	IntervalsPerSlot         uint64 `yaml:"INTERVALS_PER_SLOT" spec:"true" json:"INTERVALS_PER_SLOT,string"`     // IntervalsPerSlot defines the number of fork choice intervals in a slot defined in the fork choice spec.
	ReorgHeadWeightThreshold uint64 `yaml:"REORG_HEAD_WEIGHT_THRESHOLD" json:"REORG_HEAD_WEIGHT_THRESHOLD,string"`
	AttestationDueBps        uint64 `yaml:"ATTESTATION_DUE_BPS" json:"ATTESTATION_DUE_BPS,string"`
	AggregateDueBps          uint64 `yaml:"AGGREGATE_DUE_BPS" json:"AGGREGATE_DUE_BPS,string"`
	SyncMessageDueBps        uint64 `yaml:"SYNC_MESSAGE_DUE_BPS" json:"SYNC_MESSAGE_DUE_BPS,string"`
	ContributionDueBps       uint64 `yaml:"CONTRIBUTION_DUE_BPS" json:"CONTRIBUTION_DUE_BPS,string"`
	AttestationDueBpsGloas   uint64 `yaml:"ATTESTATION_DUE_BPS_GLOAS" json:"ATTESTATION_DUE_BPS_GLOAS,string"`
	AggregateDueBpsGloas     uint64 `yaml:"AGGREGATE_DUE_BPS_GLOAS" json:"AGGREGATE_DUE_BPS_GLOAS,string"`
	SyncMessageDueBpsGloas   uint64 `yaml:"SYNC_MESSAGE_DUE_BPS_GLOAS" json:"SYNC_MESSAGE_DUE_BPS_GLOAS,string"`
	ContributionDueBpsGloas  uint64 `yaml:"CONTRIBUTION_DUE_BPS_GLOAS" json:"CONTRIBUTION_DUE_BPS_GLOAS,string"`
	PayloadAttestationDueBps uint64 `yaml:"PAYLOAD_ATTESTATION_DUE_BPS" json:"PAYLOAD_ATTESTATION_DUE_BPS,string"`

	// Ethereum PoW parameters.
	DepositChainID         uint64 `yaml:"DEPOSIT_CHAIN_ID" spec:"true" json:"DEPOSIT_CHAIN_ID,string"`          // DepositChainID of the eth1 network. This used for replay protection.
	DepositNetworkID       uint64 `yaml:"DEPOSIT_NETWORK_ID" spec:"true" json:"DEPOSIT_NETWORK_ID,string"`      // DepositNetworkID of the eth1 network. This used for replay protection.
	DepositContractAddress string `yaml:"DEPOSIT_CONTRACT_ADDRESS" spec:"true" json:"DEPOSIT_CONTRACT_ADDRESS"` // DepositContractAddress is the address of the deposit contract.

	// Validator parameters.
	RandomSubnetsPerValidator         uint64 `yaml:"RANDOM_SUBNETS_PER_VALIDATOR" spec:"true" json:"RANDOM_SUBNETS_PER_VALIDATOR,string"`                   // RandomSubnetsPerValidator specifies the amount of subnets a validator has to be subscribed to at one time.
	EpochsPerRandomSubnetSubscription uint64 `yaml:"EPOCHS_PER_RANDOM_SUBNET_SUBSCRIPTION" spec:"true" json:"EPOCHS_PER_RANDOM_SUBNET_SUBSCRIPTION,string"` // EpochsPerRandomSubnetSubscription specifies the minimum duration a validator is connected to their subnet.

	// State list lengths
	EpochsPerHistoricalVector uint64 `yaml:"EPOCHS_PER_HISTORICAL_VECTOR" spec:"true" json:"EPOCHS_PER_HISTORICAL_VECTOR,string"` // EpochsPerHistoricalVector defines max length in epoch to store old historical stats in beacon state.
	EpochsPerSlashingsVector  uint64 `yaml:"EPOCHS_PER_SLASHINGS_VECTOR" spec:"true" json:"EPOCHS_PER_SLASHINGS_VECTOR,string"`   // EpochsPerSlashingsVector defines max length in epoch to store old stats to recompute slashing witness.
	HistoricalRootsLimit      uint64 `yaml:"HISTORICAL_ROOTS_LIMIT" spec:"true" json:"HISTORICAL_ROOTS_LIMIT,string"`             // HistoricalRootsLimit defines max historical roots that can be saved in state before roll over.
	ValidatorRegistryLimit    uint64 `yaml:"VALIDATOR_REGISTRY_LIMIT" spec:"true" json:"VALIDATOR_REGISTRY_LIMIT,string"`         // ValidatorRegistryLimit defines the upper bound of validators can participate in eth2.

	// Reward and penalty quotients constants.
	BaseRewardFactor               uint64 `yaml:"BASE_REWARD_FACTOR" spec:"true" json:"BASE_REWARD_FACTOR,string"`                             // BaseRewardFactor is used to calculate validator per-slot interest rate.
	WhistleBlowerRewardQuotient    uint64 `yaml:"WHISTLEBLOWER_REWARD_QUOTIENT" spec:"true" json:"WHISTLEBLOWER_REWARD_QUOTIENT,string"`       // WhistleBlowerRewardQuotient is used to calculate whistle blower reward.
	ProposerRewardQuotient         uint64 `yaml:"PROPOSER_REWARD_QUOTIENT" spec:"true" json:"PROPOSER_REWARD_QUOTIENT,string"`                 // ProposerRewardQuotient is used to calculate the reward for proposers.
	InactivityPenaltyQuotient      uint64 `yaml:"INACTIVITY_PENALTY_QUOTIENT" spec:"true" json:"INACTIVITY_PENALTY_QUOTIENT,string"`           // InactivityPenaltyQuotient is used to calculate the penalty for a validator that is offline.
	MinSlashingPenaltyQuotient     uint64 `yaml:"MIN_SLASHING_PENALTY_QUOTIENT" spec:"true" json:"MIN_SLASHING_PENALTY_QUOTIENT,string"`       // MinSlashingPenaltyQuotient is used to calculate the minimum penalty to prevent DoS attacks.
	ProportionalSlashingMultiplier uint64 `yaml:"PROPORTIONAL_SLASHING_MULTIPLIER" spec:"true" json:"PROPORTIONAL_SLASHING_MULTIPLIER,string"` // ProportionalSlashingMultiplier is used as a multiplier on slashed penalties.

	// Max operations per block constants.
	MaxProposerSlashings                  uint64 `yaml:"MAX_PROPOSER_SLASHINGS" spec:"true" json:"MAX_PROPOSER_SLASHINGS,string"`                                         // MaxProposerSlashings defines the maximum number of slashings of proposers possible in a block.
	MaxAttesterSlashings                  uint64 `yaml:"MAX_ATTESTER_SLASHINGS" spec:"true" json:"MAX_ATTESTER_SLASHINGS,string"`                                         // MaxAttesterSlashings defines the maximum number of casper FFG slashings possible in a block.
	MaxAttesterSlashingsElectra           uint64 `yaml:"MAX_ATTESTER_SLASHINGS_ELECTRA" spec:"true" json:"MAX_ATTESTER_SLASHINGS_ELECTRA,string"`                         // MaxAttesterSlashingsElectra defines the maximum number of casper FFG slashings possible in a block for Electra.
	MaxAttesterSlashingsIzar              uint64 `yaml:"MAX_ATTESTER_SLASHINGS_IZAR" spec:"true" json:"MAX_ATTESTER_SLASHINGS_IZAR,string"`                               // MaxAttesterSlashingsIzar defines the maximum number of casper FFG slashings possible in a block for Izar.
	MaxAttestations                       uint64 `yaml:"MAX_ATTESTATIONS" spec:"true" json:"MAX_ATTESTATIONS,string"`                                                     // MaxAttestations defines the maximum allowed attestations in a beacon block.
	MaxAttestationsElectra                uint64 `yaml:"MAX_ATTESTATIONS_ELECTRA" spec:"true" json:"MAX_ATTESTATIONS_ELECTRA,string"`                                     // MaxAttestationsElectra defines the maximum allowed attestations in a beacon block for Electra.
	MaxAttestationsIzar                   uint64 `yaml:"MAX_ATTESTATIONS_IZAR" spec:"true" json:"MAX_ATTESTATIONS_IZAR,string"`                                           // MaxAttestationsIzar defines the maximum allowed attestations in a beacon block for Izar.
	MaxAttestationSignaturesPerBlock      uint64 `yaml:"MAX_ATTESTATION_SIGNATURES_PER_BLOCK" spec:"true" json:"MAX_ATTESTATION_SIGNATURES_PER_BLOCK,string"`             // MaxAttestationSignaturesPerBlock bounds attestation and attester slashing signatures per Izar block.
	MaxAttesterSlashingSignaturesPerBlock uint64 `yaml:"MAX_ATTESTER_SLASHING_SIGNATURES_PER_BLOCK" spec:"true" json:"MAX_ATTESTER_SLASHING_SIGNATURES_PER_BLOCK,string"` // MaxAttesterSlashingSignaturesPerBlock bounds attester slashing signatures per Izar block.
	MaxOrbitAttestationSignaturesPerBlock uint64 `yaml:"MAX_ORBIT_ATTESTATION_SIGNATURES_PER_BLOCK" spec:"true" json:"MAX_ORBIT_ATTESTATION_SIGNATURES_PER_BLOCK,string"` // MaxOrbitAttestationSignaturesPerBlock bounds orbit attestation signatures per Izar block.
	MaxDeposits                           uint64 `yaml:"MAX_DEPOSITS" spec:"true" json:"MAX_DEPOSITS,string"`                                                             // MaxDeposits defines the maximum number of validator deposits in a block.
	MaxVoluntaryExits                     uint64 `yaml:"MAX_VOLUNTARY_EXITS" spec:"true" json:"MAX_VOLUNTARY_EXITS,string"`                                               // MaxVoluntaryExits defines the maximum number of validator exits in a block.
	MaxWithdrawalsPerPayload              uint64 `yaml:"MAX_WITHDRAWALS_PER_PAYLOAD" spec:"true" json:"MAX_WITHDRAWALS_PER_PAYLOAD,string"`                               // MaxWithdrawalsPerPayload defines the maximum number of withdrawals in a block.
	MaxBlsToExecutionChanges              uint64 `yaml:"MAX_BLS_TO_EXECUTION_CHANGES" spec:"true" json:"MAX_BLS_TO_EXECUTION_CHANGES,string"`                             // MaxBlsToExecutionChanges defines the maximum number of BLS-to-execution-change objects in a block.
	MaxValidatorsPerWithdrawalsSweep      uint64 `yaml:"MAX_VALIDATORS_PER_WITHDRAWALS_SWEEP" spec:"true" json:"MAX_VALIDATORS_PER_WITHDRAWALS_SWEEP,string"`             // MaxValidatorsPerWithdrawalsSweep bounds the size of the sweep searching for withdrawals per slot.
	MaxBlobCommittmentsPerBlock           uint64 `yaml:"MAX_BLOB_COMMITMENTS_PER_BLOCK" spec:"true" json:"MAX_BLOB_COMMITMENTS_PER_BLOCK,string"`                         // MaxBlobsCommittmentsPerBlock defines the maximum number of blobs commitments in a block.
	// BLS domain values.
	DomainBeaconProposer              common.Bytes4 `yaml:"DOMAIN_BEACON_PROPOSER" spec:"true" json:"DOMAIN_BEACON_PROPOSER"`                               // DomainBeaconProposer defines the BLS signature domain for beacon proposal verification.
	DomainRandao                      common.Bytes4 `yaml:"DOMAIN_RANDAO" spec:"true" json:"DOMAIN_RANDAO"`                                                 // DomainRandao defines the BLS signature domain for randao verification.
	DomainBeaconAttester              common.Bytes4 `yaml:"DOMAIN_BEACON_ATTESTER" spec:"true" json:"DOMAIN_BEACON_ATTESTER"`                               // DomainBeaconAttester defines the BLS signature domain for attestation verification.
	DomainDeposit                     common.Bytes4 `yaml:"DOMAIN_DEPOSIT" spec:"true" json:"DOMAIN_DEPOSIT"`                                               // DomainDeposit defines the BLS signature domain for deposit verification.
	DomainVoluntaryExit               common.Bytes4 `yaml:"DOMAIN_VOLUNTARY_EXIT" spec:"true" json:"DOMAIN_VOLUNTARY_EXIT"`                                 // DomainVoluntaryExit defines the BLS signature domain for exit verification.
	DomainSelectionProof              common.Bytes4 `yaml:"DOMAIN_SELECTION_PROOF" spec:"true" json:"DOMAIN_SELECTION_PROOF"`                               // DomainSelectionProof defines the BLS signature domain for selection proof.
	DomainAggregateAndProof           common.Bytes4 `yaml:"DOMAIN_AGGREGATE_AND_PROOF" spec:"true" json:"DOMAIN_AGGREGATE_AND_PROOF"`                       // DomainAggregateAndProof defines the BLS signature domain for aggregate and proof.
	DomainSyncCommittee               common.Bytes4 `yaml:"DOMAIN_SYNC_COMMITTEE" spec:"true" json:"DOMAIN_SYNC_COMMITTEE"`                                 // DomainVoluntaryExit defines the BLS signature domain for sync committee.
	DomainSyncCommitteeSelectionProof common.Bytes4 `yaml:"DOMAIN_SYNC_COMMITTEE_SELECTION_PROOF" spec:"true" json:"DOMAIN_SYNC_COMMITTEE_SELECTION_PROOF"` // DomainSelectionProof defines the BLS signature domain for sync committee selection proof.
	DomainContributionAndProof        common.Bytes4 `yaml:"DOMAIN_CONTRIBUTION_AND_PROOF" spec:"true" json:"DOMAIN_CONTRIBUTION_AND_PROOF"`                 // DomainAggregateAndProof defines the BLS signature domain for contribution and proof.
	DomainApplicationMask             common.Bytes4 `yaml:"DOMAIN_APPLICATION_MASK" spec:"true" json:"DOMAIN_APPLICATION_MASK"`                             // DomainApplicationMask defines the BLS signature domain for application mask.
	DomainApplicationBuilder          common.Bytes4 `json:"-"`                                                                                              // DomainApplicationBuilder defines the BLS signature domain for application builder.
	DomainBLSToExecutionChange        common.Bytes4 `json:"DOMAIN_BLS_TO_EXECUTION_CHANGE"`                                                                 // DomainBLSToExecutionChange defines the BLS signature domain to change withdrawal addresses to ETH1 prefix
	DomainBlobSideCar                 common.Bytes4 `yaml:"DOMAIN_BLOB_SIDECAR" spec:"true" json:"DOMAIN_BLOB_SIDECAR"`                                     // DomainBlobSideCar defines the BLS signature domain for blob sidecar verification
	DomainBeaconBuilder               common.Bytes4 `json:"DOMAIN_BEACON_BUILDER"`                                                                          // DomainBeaconBuilder defines the BLS signature domain for beacon builder.
	DomainPtcAttester                 common.Bytes4 `json:"DOMAIN_PTC_ATTESTER"`                                                                            // DomainPtcAttester defines the BLS signature domain for proto-danksharding attestation verification.
	DomainProposerPreferences         common.Bytes4 `json:"DOMAIN_PROPOSER_PREFERENCES"`                                                                    // DomainProposerPreferences defines the BLS signature domain for proposer preferences.
	DomainBuilderDeposit              common.Bytes4 `json:"DOMAIN_BUILDER_DEPOSIT"`                                                                         // DomainBuilderDeposit defines the BLS signature domain for builder deposits.
	DomainOrbit                       common.Bytes4 `json:"DOMAIN_ORBIT"`

	// Slasher constants.
	PruneSlasherStoragePeriod uint64 `json:"-"` // PruneSlasherStoragePeriod defines the time period expressed in number of epochs were proof of stake network should prune attestation and block header store.

	// Slashing protection constants.
	SlashingProtectionPruningEpochs uint64 `json:"-"` // SlashingProtectionPruningEpochs defines a period after which all prior epochs are pruned in the validator database.

	// Fork-related values.
	GenesisForkVersion   ConfigForkVersion `yaml:"GENESIS_FORK_VERSION" spec:"true" json:"GENESIS_FORK_VERSION"`        // GenesisForkVersion is used to track fork version between state transitions.
	AltairForkVersion    ConfigForkVersion `yaml:"ALTAIR_FORK_VERSION" spec:"true" json:"ALTAIR_FORK_VERSION"`          // AltairForkVersion is used to represent the fork version for Altair.
	AltairForkEpoch      uint64            `yaml:"ALTAIR_FORK_EPOCH" spec:"true" json:"ALTAIR_FORK_EPOCH,string"`       // AltairForkEpoch is used to represent the assigned fork epoch for Altair.
	BellatrixForkVersion ConfigForkVersion `yaml:"BELLATRIX_FORK_VERSION" spec:"true" json:"BELLATRIX_FORK_VERSION"`    // BellatrixForkVersion is used to represent the fork version for Bellatrix.
	BellatrixForkEpoch   uint64            `yaml:"BELLATRIX_FORK_EPOCH" spec:"true" json:"BELLATRIX_FORK_EPOCH,string"` // BellatrixForkEpoch is used to represent the assigned fork epoch for Bellatrix.
	CapellaForkVersion   ConfigForkVersion `yaml:"CAPELLA_FORK_VERSION" spec:"true" json:"CAPELLA_FORK_VERSION"`        // CapellaForkVersion is used to represent the fork version for Capella.
	CapellaForkEpoch     uint64            `yaml:"CAPELLA_FORK_EPOCH" spec:"true" json:"CAPELLA_FORK_EPOCH,string"`     // CapellaForkEpoch is used to represent the assigned fork epoch for Capella.
	DenebForkVersion     ConfigForkVersion `yaml:"DENEB_FORK_VERSION" spec:"true" json:"DENEB_FORK_VERSION"`            // DenebForkVersion is used to represent the fork version for Deneb.
	DenebForkEpoch       uint64            `yaml:"DENEB_FORK_EPOCH" spec:"true" json:"DENEB_FORK_EPOCH,string"`         // DenebForkEpoch is used to represent the assigned fork epoch for Deneb.
	ElectraForkVersion   ConfigForkVersion `yaml:"ELECTRA_FORK_VERSION" spec:"true" json:"ELECTRA_FORK_VERSION"`        // ElectraForkVersion is used to represent the fork version for Electra.
	ElectraForkEpoch     uint64            `yaml:"ELECTRA_FORK_EPOCH" spec:"true" json:"ELECTRA_FORK_EPOCH,string"`     // ElectraForkEpoch is used to represent the assigned fork epoch for Electra.
	FuluForkVersion      ConfigForkVersion `yaml:"FULU_FORK_VERSION" spec:"true" json:"FULU_FORK_VERSION"`              // FuluForkVersion is used to represent the fork version for Fulu.
	FuluForkEpoch        uint64            `yaml:"FULU_FORK_EPOCH" spec:"true" json:"FULU_FORK_EPOCH,string"`           // FuluForkEpoch is used to represent the assigned fork epoch for Fulu.
	GloasForkVersion     ConfigForkVersion `yaml:"GLOAS_FORK_VERSION" spec:"true" json:"GLOAS_FORK_VERSION"`            // GloasForkVersion is used to represent the fork version for Gloas (Glamsterdam).
	GloasForkEpoch       uint64            `yaml:"GLOAS_FORK_EPOCH" spec:"true" json:"GLOAS_FORK_EPOCH,string"`         // GloasForkEpoch is used to represent the assigned fork epoch for Gloas (Glamsterdam).
	HezeForkVersion      ConfigForkVersion `yaml:"HEZE_FORK_VERSION" spec:"true" json:"HEZE_FORK_VERSION"`              // HezeForkVersion is used to represent the fork version for Heze.
	HezeForkEpoch        uint64            `yaml:"HEZE_FORK_EPOCH" spec:"true" json:"HEZE_FORK_EPOCH,string"`           // HezeForkEpoch is used to represent the assigned fork epoch for Heze.
	IzarForkVersion      ConfigForkVersion `yaml:"IZAR_FORK_VERSION" spec:"true" json:"IZAR_FORK_VERSION"`
	IzarForkEpoch        uint64            `yaml:"IZAR_FORK_EPOCH" spec:"true" json:"IZAR_FORK_EPOCH,string"`

	AttesterSlashingsDisabledEpoch uint64 `yaml:"ATTESTER_SLASHINGS_DISABLED_EPOCH" spec:"true" json:"ATTESTER_SLASHINGS_DISABLED_EPOCH,string"` // EIP-8560

	ForkVersionSchedule map[common.Bytes4]VersionScheduleEntry `json:"-"` // Schedule of fork epochs by version.

	// New values introduced in Altair hard fork 1.
	// Participation flag indices.
	TimelySourceFlagIndex uint8 `yaml:"TIMELY_SOURCE_FLAG_INDEX" spec:"true" json:"TIMELY_SOURCE_FLAG_INDEX,string"` // TimelySourceFlagIndex is the source flag position of the participation bits.
	TimelyTargetFlagIndex uint8 `yaml:"TIMELY_TARGET_FLAG_INDEX" spec:"true" json:"TIMELY_TARGET_FLAG_INDEX,string"` // TimelyTargetFlagIndex is the target flag position of the participation bits.
	TimelyHeadFlagIndex   uint8 `yaml:"TIMELY_HEAD_FLAG_INDEX" spec:"true" json:"TIMELY_HEAD_FLAG_INDEX,string"`     // TimelyHeadFlagIndex is the head flag position of the participation bits.

	// Incentivization weights.
	TimelySourceWeight uint64 `yaml:"TIMELY_SOURCE_WEIGHT" spec:"true" json:"TIMELY_SOURCE_WEIGHT,string"` // TimelySourceWeight is the factor of how much source rewards receives.
	TimelyTargetWeight uint64 `yaml:"TIMELY_TARGET_WEIGHT" spec:"true" json:"TIMELY_TARGET_WEIGHT,string"` // TimelyTargetWeight is the factor of how much target rewards receives.
	TimelyHeadWeight   uint64 `yaml:"TIMELY_HEAD_WEIGHT" spec:"true" json:"TIMELY_HEAD_WEIGHT,string"`     // TimelyHeadWeight is the factor of how much head rewards receives.
	SyncRewardWeight   uint64 `yaml:"SYNC_REWARD_WEIGHT" spec:"true" json:"SYNC_REWARD_WEIGHT,string"`     // SyncRewardWeight is the factor of how much sync committee rewards receives.
	WeightDenominator  uint64 `yaml:"WEIGHT_DENOMINATOR" spec:"true" json:"WEIGHT_DENOMINATOR,string"`     // WeightDenominator accounts for total rewards denomination.
	ProposerWeight     uint64 `yaml:"PROPOSER_WEIGHT" spec:"true" json:"PROPOSER_WEIGHT,string"`           // ProposerWeight is the factor of how much proposer rewards receives.

	// Validator related.
	TargetAggregatorsPerSyncSubcommittee uint64 `yaml:"TARGET_AGGREGATORS_PER_SYNC_SUBCOMMITTEE" spec:"true" json:"TARGET_AGGREGATORS_PER_SYNC_SUBCOMMITTEE,string"` // TargetAggregatorsPerSyncSubcommittee for aggregating in sync committee.
	SyncCommitteeSubnetCount             uint64 `yaml:"SYNC_COMMITTEE_SUBNET_COUNT" spec:"true" json:"SYNC_COMMITTEE_SUBNET_COUNT,string"`                           // SyncCommitteeSubnetCount for sync committee subnet count.

	// Misc.
	SyncCommitteeSize            uint64 `yaml:"SYNC_COMMITTEE_SIZE" spec:"true" json:"SYNC_COMMITTEE_SIZE,string"`                           // SyncCommitteeSize for light client sync committee size.
	InactivityScoreBias          uint64 `yaml:"INACTIVITY_SCORE_BIAS" spec:"true" json:"INACTIVITY_SCORE_BIAS,string"`                       // InactivityScoreBias for calculating score bias penalties during inactivity
	InactivityScoreRecoveryRate  uint64 `yaml:"INACTIVITY_SCORE_RECOVERY_RATE" spec:"true" json:"INACTIVITY_SCORE_RECOVERY_RATE,string"`     // InactivityScoreRecoveryRate for recovering score bias penalties during inactivity.
	EpochsPerSyncCommitteePeriod uint64 `yaml:"EPOCHS_PER_SYNC_COMMITTEE_PERIOD" spec:"true" json:"EPOCHS_PER_SYNC_COMMITTEE_PERIOD,string"` // EpochsPerSyncCommitteePeriod defines how many epochs per sync committee period.
	BytesPerLogsBloom            uint64 `yaml:"BYTES_PER_LOGS_BLOOM" spec:"true" json:"BYTES_PER_LOGS_BLOOM,string"`                         // BytesPerLogsBloom defines the number of bytes in the logs bloom filter.

	// Updated penalty values. This moves penalty parameters toward their final, maximum security values.
	// Note: We do not override previous configuration values but instead creates new values and replaces usage throughout.
	InactivityPenaltyQuotientAltair         uint64 `yaml:"INACTIVITY_PENALTY_QUOTIENT_ALTAIR" spec:"true" json:"INACTIVITY_PENALTY_QUOTIENT_ALTAIR,string"`                 // InactivityPenaltyQuotientAltair for penalties during inactivity post Altair hard fork.
	MinSlashingPenaltyQuotientAltair        uint64 `yaml:"MIN_SLASHING_PENALTY_QUOTIENT_ALTAIR" spec:"true" json:"MIN_SLASHING_PENALTY_QUOTIENT_ALTAIR,string"`             // MinSlashingPenaltyQuotientAltair for slashing penalties post Altair hard fork.
	ProportionalSlashingMultiplierAltair    uint64 `yaml:"PROPORTIONAL_SLASHING_MULTIPLIER_ALTAIR" spec:"true" json:"PROPORTIONAL_SLASHING_MULTIPLIER_ALTAIR,string"`       // ProportionalSlashingMultiplierAltair for slashing penalties' multiplier post Alair hard fork.
	MinSlashingPenaltyQuotientBellatrix     uint64 `yaml:"MIN_SLASHING_PENALTY_QUOTIENT_BELLATRIX" spec:"true" json:"MIN_SLASHING_PENALTY_QUOTIENT_BELLATRIX,string"`       // MinSlashingPenaltyQuotientBellatrix for slashing penalties post Bellatrix hard fork.
	ProportionalSlashingMultiplierBellatrix uint64 `yaml:"PROPORTIONAL_SLASHING_MULTIPLIER_BELLATRIX" spec:"true" json:"PROPORTIONAL_SLASHING_MULTIPLIER_BELLATRIX,string"` // ProportionalSlashingMultiplierBellatrix for slashing penalties' multiplier post Bellatrix hard fork.
	InactivityPenaltyQuotientBellatrix      uint64 `yaml:"INACTIVITY_PENALTY_QUOTIENT_BELLATRIX" spec:"true" json:"INACTIVITY_PENALTY_QUOTIENT_BELLATRIX,string"`           // InactivityPenaltyQuotientBellatrix for penalties during inactivity post Bellatrix hard fork.

	// Light client
	MinSyncCommitteeParticipants uint64 `yaml:"MIN_SYNC_COMMITTEE_PARTICIPANTS" spec:"true" json:"MIN_SYNC_COMMITTEE_PARTICIPANTS,string"` // MinSyncCommitteeParticipants defines the minimum amount of sync committee participants for which the light client acknowledges the signature.

	// Bellatrix
	TerminalBlockHash                common.Hash `yaml:"TERMINAL_BLOCK_HASH" spec:"true" json:"TERMINAL_BLOCK_HASH"`                                          // TerminalBlockHash of beacon chain.
	TerminalBlockHashActivationEpoch uint64      `yaml:"TERMINAL_BLOCK_HASH_ACTIVATION_EPOCH" spec:"true" json:"TERMINAL_BLOCK_HASH_ACTIVATION_EPOCH,string"` // TerminalBlockHashActivationEpoch of beacon chain.
	TerminalTotalDifficulty          string      `yaml:"TERMINAL_TOTAL_DIFFICULTY" spec:"true"  json:"TERMINAL_TOTAL_DIFFICULTY"`                             // TerminalTotalDifficulty is part of the experimental Bellatrix spec. This value is type is currently TBD.
	DefaultBuilderGasLimit           uint64      `json:"-"`                                                                                                   // DefaultBuilderGasLimit is the default used to set the gaslimit for the Builder APIs, typically at around 30M wei.

	// Mev-boost circuit breaker
	MaxBuilderConsecutiveMissedSlots uint64 `json:"-"` // MaxBuilderConsecutiveMissedSlots defines the number of consecutive skip slot to fallback from using relay/builder to local execution engine for block construction.
	MaxBuilderEpochMissedSlots       uint64 `json:"-"` // MaxBuilderEpochMissedSlots is defines the number of total skip slot (per epoch rolling windows) to fallback from using relay/builder to local execution engine for block construction.

	MaxBlobGasPerBlock     uint64 `yaml:"MAX_BLOB_GAS_PER_BLOCK" json:"MAX_BLOB_GAS_PER_BLOCK,string"`       // MaxBlobGasPerBlock defines the maximum gas limit for blob sidecar per block.
	MaxBlobsPerBlock       uint64 `yaml:"MAX_BLOBS_PER_BLOCK" json:"MAX_BLOBS_PER_BLOCK,string"`             // MaxBlobsPerBlock defines the maximum number of blobs per block.
	BlobSidecarSubnetCount uint64 `yaml:"BLOB_SIDECAR_SUBNET_COUNT" json:"BLOB_SIDECAR_SUBNET_COUNT,string"` // BlobSidecarSubnetCount defines the number of sidecars in the blob subnet.

	// Whisk
	WhiskEpochsPerShufflingPhase uint64 `yaml:"WHISK_EPOCHS_PER_SHUFFLING_PHASE" spec:"true" json:"WHISK_EPOCHS_PER_SHUFFLING_PHASE,string"` // WhiskEpochsPerShufflingPhase defines the number of epochs per shuffling phase.
	WhiskProposerSelectionGap    uint64 `yaml:"WHISK_PROPOSER_SELECTION_GAP" spec:"true" json:"WHISK_PROPOSER_SELECTION_GAP,string"`         // WhiskProposerSelectionGap defines the proposer selection gap.

	// EIP7594
	NumberOfColumns                        uint64 `yaml:"NUMBER_OF_COLUMNS" spec:"true" json:"NUMBER_OF_COLUMNS,string"`                                                       // NumberOfColumns defines the number of columns in the extended matrix.
	MaxCellsInExtendedMatrix               uint64 `yaml:"MAX_CELLS_IN_EXTENDED_MATRIX" spec:"true" json:"MAX_CELLS_IN_EXTENDED_MATRIX,string"`                                 // MaxCellsInExtendedMatrix defines the maximum number of cells in the extended matrix.
	DataColumnSidecarSubnetCount           uint64 `yaml:"DATA_COLUMN_SIDECAR_SUBNET_COUNT" spec:"true" json:"DATA_COLUMN_SIDECAR_SUBNET_COUNT,string"`                         // DataColumnSidecarSubnetCount defines the number of sidecars in the data column subnet.
	MaxRequestDataColumnSidecars           uint64 `yaml:"MAX_REQUEST_DATA_COLUMN_SIDECARS" spec:"true" json:"MAX_REQUEST_DATA_COLUMN_SIDECARS,string"`                         // MaxRequestDataColumnSidecars defines the maximum number of data column sidecars that can be requested.
	SamplesPerSlot                         uint64 `yaml:"SAMPLES_PER_SLOT" spec:"true" json:"SAMPLES_PER_SLOT,string"`                                                         // SamplesPerSlot defines the number of samples per slot.
	CustodyRequirement                     uint64 `yaml:"CUSTODY_REQUIREMENT" spec:"true" json:"CUSTODY_REQUIREMENT,string"`                                                   // CustodyRequirement defines the custody requirement.
	TargetNumberOfPeers                    uint64 `yaml:"TARGET_NUMBER_OF_PEERS" spec:"true" json:"TARGET_NUMBER_OF_PEERS,string"`                                             // TargetNumberOfPeers defines the target number of peers.
	NumberOfCustodyGroups                  uint64 `yaml:"NUMBER_OF_CUSTODY_GROUPS" spec:"true" json:"NUMBER_OF_CUSTODY_GROUPS,string"`                                         // NumberOfCustodyGroups defines the number of custody groups.
	MinEpochsForDataColumnSidecarsRequests uint64 `yaml:"MIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS" spec:"true" json:"MIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS,string"` // MinEpochsForDataColumnSidecarsRequests defines the minimum number of epochs for data column sidecars requests.

	// Electra
	MinPerEpochChurnLimitElectra                 uint64 `yaml:"MIN_PER_EPOCH_CHURN_LIMIT_ELECTRA" spec:"true" json:"MIN_PER_EPOCH_CHURN_LIMIT_ELECTRA,string"`                                   // MinPerEpochChurnLimitElectra defines the minimum per epoch churn limit for Electra.
	MaxPerEpochActivationExitChurnLimit          uint64 `yaml:"MAX_PER_EPOCH_ACTIVATION_EXIT_CHURN_LIMIT" spec:"true" json:"MAX_PER_EPOCH_ACTIVATION_EXIT_CHURN_LIMIT,string"`                   // MaxPerEpochActivationExitChurnLimit defines the maximum per epoch activation exit churn limit for Electra.
	MaxDepositRequestsPerPayload                 uint64 `yaml:"MAX_DEPOSIT_REQUESTS_PER_PAYLOAD" spec:"true" json:"MAX_DEPOSIT_REQUESTS_PER_PAYLOAD,string"`                                     // MaxDepositRequestsPerPayload defines the maximum number of deposit requests in a block.
	MaxWithdrawalRequestsPerPayload              uint64 `yaml:"MAX_WITHDRAWAL_REQUESTS_PER_PAYLOAD" spec:"true" json:"MAX_WITHDRAWAL_REQUESTS_PER_PAYLOAD,string"`                               // MaxWithdrawalRequestsPerPayload defines the maximum number of withdrawal requests in a block.
	MaxConsolidationRequestsPerPayload           uint64 `yaml:"MAX_CONSOLIDATION_REQUESTS_PER_PAYLOAD" spec:"true" json:"MAX_CONSOLIDATION_REQUESTS_PER_PAYLOAD,string"`                         // MaxConsolidationRequestsPerPayload defines the maximum number of consolidation requests in a block.
	MaxBuilderDepositRequestsPerPayload          uint64 `yaml:"MAX_BUILDER_DEPOSIT_REQUESTS_PER_PAYLOAD" spec:"true" json:"MAX_BUILDER_DEPOSIT_REQUESTS_PER_PAYLOAD,string"`                     // MaxBuilderDepositRequestsPerPayload defines the maximum number of builder deposit requests in a block.
	MaxBuilderExitRequestsPerPayload             uint64 `yaml:"MAX_BUILDER_EXIT_REQUESTS_PER_PAYLOAD" spec:"true" json:"MAX_BUILDER_EXIT_REQUESTS_PER_PAYLOAD,string"`                           // MaxBuilderExitRequestsPerPayload defines the maximum number of builder exit requests in a block.
	MaxValidatorPQRegistrationRequestsPerPayload uint64 `yaml:"MAX_VALIDATOR_PQ_REGISTRATION_REQUESTS_PER_PAYLOAD" spec:"true" json:"MAX_VALIDATOR_PQ_REGISTRATION_REQUESTS_PER_PAYLOAD,string"` // MaxValidatorPQRegistrationRequestsPerPayload defines the maximum number of validator PQ registration requests in a block.
	MaxBuilderPQRegistrationRequestsPerPayload   uint64 `yaml:"MAX_BUILDER_PQ_REGISTRATION_REQUESTS_PER_PAYLOAD" spec:"true" json:"MAX_BUILDER_PQ_REGISTRATION_REQUESTS_PER_PAYLOAD,string"`     // MaxBuilderPQRegistrationRequestsPerPayload defines the maximum number of builder PQ registration requests in a block.
	MinSlashingPenaltyQuotientElectra            uint64 `yaml:"MIN_SLASHING_PENALTY_QUOTIENT_ELECTRA" spec:"true" json:"MIN_SLASHING_PENALTY_QUOTIENT_ELECTRA,string"`                           // MinSlashingPenaltyQuotientElectra for slashing penalties post Electra hard fork.
	WhistleBlowerRewardQuotientElectra           uint64 `yaml:"WHISTLEBLOWER_REWARD_QUOTIENT_ELECTRA" spec:"true" json:"WHISTLEBLOWER_REWARD_QUOTIENT_ELECTRA,string"`                           // WhistleBlowerRewardQuotientElectra is used to calculate whistle blower reward post Electra hard fork.
	MaxPendingPartialsPerWithdrawalsSweep        uint64 `yaml:"MAX_PENDING_PARTIALS_PER_WITHDRAWALS_SWEEP" spec:"true" json:"MAX_PENDING_PARTIALS_PER_WITHDRAWALS_SWEEP,string"`                 // MaxPendingPartialsPerWithdrawalsSweep bounds the size of the sweep searching for pending partials per slot.
	MaxPendingDepositsPerEpoch                   uint64 `yaml:"MAX_PENDING_DEPOSITS_PER_EPOCH" spec:"true" json:"MAX_PENDING_DEPOSITS_PER_EPOCH,string"`                                         // MaxPendingDepositsPerEpoch defines the maximum number of pending deposits per epoch.
	PendingDepositLimits                         uint64 `yaml:"PENDING_DEPOSITS_LIMIT" spec:"true" json:"PENDING_DEPOSITS_LIMIT,string"`
	PendingPartialWithdrawalsLimit               uint64 `yaml:"PENDING_PARTIAL_WITHDRAWALS_LIMIT" spec:"true" json:"PENDING_PARTIAL_WITHDRAWALS_LIMIT,string"` // PendingPartialWithdrawalsLimit defines the maximum number of pending partial withdrawals.
	PendingConsolidationsLimit                   uint64 `yaml:"PENDING_CONSOLIDATIONS_LIMIT" spec:"true" json:"PENDING_CONSOLIDATIONS_LIMIT,string"`           // PendingConsolidationsLimit defines the maximum number of pending consolidations.
	MaxBlobsPerBlockElectra                      uint64 `yaml:"MAX_BLOBS_PER_BLOCK_ELECTRA" spec:"true" json:"MAX_BLOBS_PER_BLOCK_ELECTRA,string"`             // MaxBlobsPerBlockElectra defines the maximum number of blobs per block for Electra.
	BlobSidecarSubnetCountElectra                uint64 `yaml:"BLOB_SIDECAR_SUBNET_COUNT_ELECTRA" spec:"true" json:"BLOB_SIDECAR_SUBNET_COUNT_ELECTRA,string"` // BlobSidecarSubnetCountElectra defines the number of sidecars in the blob subnet for Electra.

	// Constants for the Electra fork.
	UnsetDepositRequestsStartIndex     uint64     `yaml:"UNSET_DEPOSIT_REQUESTS_START_INDEX" spec:"true" json:"UNSET_DEPOSIT_REQUESTS_START_INDEX,string"`  // UnsetDepositRequestsStartIndex defines the start index for unset deposit requests.
	FullExitRequestAmount              uint64     `yaml:"FULL_EXIT_REQUEST_AMOUNT" spec:"true" json:"FULL_EXIT_REQUEST_AMOUNT,string"`                      // FullExitRequestAmount defines the amount for a full exit request.
	CompoundingWithdrawalPrefix        ConfigByte `yaml:"COMPOUNDING_WITHDRAWAL_PREFIX" spec:"true" json:"COMPOUNDING_WITHDRAWAL_PREFIX"`                   // CompoundingWithdrawalPrefix is the prefix for compounding withdrawals.
	DepositRequestType                 ConfigByte `yaml:"DEPOSIT_REQUEST_TYPE" spec:"true" json:"DEPOSIT_REQUEST_TYPE"`                                     // DepositRequestType is the type for deposit requests.
	WithdrawalRequestType              ConfigByte `yaml:"WITHDRAWAL_REQUEST_TYPE" spec:"true" json:"WITHDRAWAL_REQUEST_TYPE"`                               // WithdrawalRequestType is the type for withdrawal requests.
	ConsolidationRequestType           ConfigByte `yaml:"CONSOLIDATION_REQUEST_TYPE" spec:"true" json:"CONSOLIDATION_REQUEST_TYPE"`                         // ConsolidationRequestType is the type for consolidation requests.
	BuilderDepositRequestType          ConfigByte `yaml:"BUILDER_DEPOSIT_REQUEST_TYPE" spec:"true" json:"BUILDER_DEPOSIT_REQUEST_TYPE"`                     // BuilderDepositRequestType is the type for builder deposit requests.
	BuilderExitRequestType             ConfigByte `yaml:"BUILDER_EXIT_REQUEST_TYPE" spec:"true" json:"BUILDER_EXIT_REQUEST_TYPE"`                           // BuilderExitRequestType is the type for builder exit requests.
	ValidatorPQRegistrationRequestType ConfigByte `yaml:"VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE" spec:"true" json:"VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE"` // ValidatorPQRegistrationRequestType is the type for validator PQ registration requests.
	BuilderPQRegistrationRequestType   ConfigByte `yaml:"BUILDER_PQ_REGISTRATION_REQUEST_TYPE" spec:"true" json:"BUILDER_PQ_REGISTRATION_REQUEST_TYPE"`     // BuilderPQRegistrationRequestType is the type for builder PQ registration requests.
	PayloadBuilderVersion              uint8      `yaml:"PAYLOAD_BUILDER_VERSION" spec:"true" json:"PAYLOAD_BUILDER_VERSION,string"`                        // PayloadBuilderVersion is the version for execution payload builders.

	// EIP7892 - Blob Schedule
	BlobSchedule []BlobParameters `yaml:"BLOB_SCHEDULE" spec:"true" json:"BLOB_SCHEDULE"` // Schedule of blob limits per epoch

	GasLimitSchedule []GasLimitScheduleEntry `yaml:"GAS_LIMIT_SCHEDULE" spec:"true" json:"GAS_LIMIT_SCHEDULE"`

	// Fulu
	ValidatorCustodyRequirement      uint64 `yaml:"VALIDATOR_CUSTODY_REQUIREMENT" spec:"true" json:"VALIDATOR_CUSTODY_REQUIREMENT,string"`               // ValidatorCustodyRequirement defines the custody requirement for validators.
	BalancePerAdditionalCustodyGroup uint64 `yaml:"BALANCE_PER_ADDITIONAL_CUSTODY_GROUP" spec:"true" json:"BALANCE_PER_ADDITIONAL_CUSTODY_GROUP,string"` // BalancePerAdditionalCustodyGroup defines the balance required per additional custody group.

	// Gloas
	ChurnLimitQuotientGloas              uint64     `yaml:"CHURN_LIMIT_QUOTIENT_GLOAS" spec:"true" json:"CHURN_LIMIT_QUOTIENT_GLOAS,string"`                                 // ChurnLimitQuotientGloas replaces ChurnLimitQuotient for balance churn calculation in GLOAS+.
	ConsolidationChurnLimitQuotient      uint64     `yaml:"CONSOLIDATION_CHURN_LIMIT_QUOTIENT" spec:"true" json:"CONSOLIDATION_CHURN_LIMIT_QUOTIENT,string"`                 // ConsolidationChurnLimitQuotient is the independent quotient for consolidation churn in GLOAS+.
	MaxPerEpochActivationChurnLimitGloas uint64     `yaml:"MAX_PER_EPOCH_ACTIVATION_CHURN_LIMIT_GLOAS" spec:"true" json:"MAX_PER_EPOCH_ACTIVATION_CHURN_LIMIT_GLOAS,string"` // MaxPerEpochActivationChurnLimitGloas caps activation churn per epoch in GLOAS+ (EIP8061).
	BuilderWithdrawalPrefix              ConfigByte `yaml:"-" json:"-"`
	PayloadDueBps                        uint64     `yaml:"PAYLOAD_DUE_BPS" spec:"true" json:"PAYLOAD_DUE_BPS,string"`
	PtcSize                              uint64     `yaml:"PTC_SIZE" spec:"true" json:"PTC_SIZE,string"`                                                     // PtcSize is the number of validators in the Payload Timeliness Committee (preset: 512 mainnet, 16 minimal).
	MaxPayloadAttestations               uint64     `yaml:"MAX_PAYLOAD_ATTESTATIONS" spec:"true" json:"MAX_PAYLOAD_ATTESTATIONS,string"`                     // MaxPayloadAttestations defines the maximum number of payload attestations in a block.
	BuilderRegistryLimit                 uint64     `yaml:"BUILDER_REGISTRY_LIMIT" spec:"true" json:"BUILDER_REGISTRY_LIMIT,string"`                         // BuilderRegistryLimit defines the upper bound of builders can participate in eth2.
	BuilderPendingWithdrawalsLimit       uint64     `yaml:"BUILDER_PENDING_WITHDRAWALS_LIMIT" spec:"true" json:"BUILDER_PENDING_WITHDRAWALS_LIMIT,string"`   // BuilderPendingWithdrawalsLimit defines the maximum number of pending withdrawals for builders.
	MaxBuildersPerWithdrawalsSweep       uint64     `yaml:"MAX_BUILDERS_PER_WITHDRAWALS_SWEEP" spec:"true" json:"MAX_BUILDERS_PER_WITHDRAWALS_SWEEP,string"` // MaxBuildersPerWithdrawalsSweep bounds the size of the sweep searching for builder withdrawals per slot.
	MinBuilderWithdrawabilityDelay       uint64     `yaml:"MIN_BUILDER_WITHDRAWABILITY_DELAY" spec:"true" json:"MIN_BUILDER_WITHDRAWABILITY_DELAY,string"`   // MinBuilderWithdrawabilityDelay is the shortest amount of time a builder has to wait to withdraw.

	// PQ
	UnregisteredValidatorWithdrawabilityDelay uint64 `yaml:"UNREGISTERED_VALIDATOR_WITHDRAWABILITY_DELAY" spec:"true" json:"UNREGISTERED_VALIDATOR_WITHDRAWABILITY_DELAY,string"`
	MaxEffectiveBalanceIzar                   uint64 `yaml:"MAX_EFFECTIVE_BALANCE_IZAR" spec:"true" json:"MAX_EFFECTIVE_BALANCE_IZAR,string"`
	PtcSizeIzar                               uint64 `yaml:"PTC_SIZE_IZAR" spec:"true" json:"PTC_SIZE_IZAR,string"`
	TimelySourceWeightIzar                    uint64 `yaml:"TIMELY_SOURCE_WEIGHT_IZAR" spec:"true" json:"TIMELY_SOURCE_WEIGHT_IZAR,string"`
	TimelyHeadWeightIzar                      uint64 `yaml:"TIMELY_HEAD_WEIGHT_IZAR" spec:"true" json:"TIMELY_HEAD_WEIGHT_IZAR,string"`
	CoreSize                                  uint64 `yaml:"CORE_SIZE" spec:"true" json:"CORE_SIZE,string"`
	OrbitSize                                 uint64 `yaml:"ORBIT_SIZE" spec:"true" json:"ORBIT_SIZE,string"`
	AttestingSetEpochs                        uint64 `yaml:"ATTESTING_SET_EPOCHS" spec:"true" json:"ATTESTING_SET_EPOCHS,string"`
	AttestingSetLimit                         uint64 `yaml:"ATTESTING_SET_LIMIT" spec:"true" json:"ATTESTING_SET_LIMIT,string"`
	SubnetsPerNodeIzar                        uint64 `yaml:"SUBNETS_PER_NODE_IZAR" spec:"true" json:"SUBNETS_PER_NODE_IZAR,string"`
}

// GetBlobParameters returns the blob parameters at a given epoch
func (b *BeaconChainConfig) GetBlobParameters(epoch uint64) BlobParameters {
	// Iterate through schedule in desc order
	for _, entry := range slices.Backward(b.BlobSchedule) {
		if epoch >= entry.Epoch {
			return entry
		}
	}

	// Default to Electra parameters if no matching schedule entry
	return BlobParameters{
		Epoch:            b.ElectraForkEpoch,
		MaxBlobsPerBlock: b.MaxBlobsPerBlockElectra,
	}
}

func (b *BeaconChainConfig) AttesterSlashingsDisabled(slot uint64) bool {
	epoch := slot / b.SlotsPerEpoch
	return epoch >= b.AttesterSlashingsDisabledEpoch && epoch < b.IzarForkEpoch
}

func (b *BeaconChainConfig) GetScheduledGasLimit(epoch uint64) (uint64, bool) {
	if epoch < b.GloasForkEpoch {
		return 0, false
	}
	for _, entry := range slices.Backward(b.GasLimitSchedule) {
		if epoch >= entry.Epoch {
			return entry.GasLimit, true
		}
	}
	return 0, false
}

func (b *BeaconChainConfig) RoundSlotToEpoch(slot uint64) uint64 {
	return slot - (slot % b.SlotsPerEpoch)
}

func (b *BeaconChainConfig) RoundSlotToSyncCommitteePeriod(slot uint64) uint64 {
	slotsPerSyncCommitteePeriod := b.SlotsPerEpoch * b.EpochsPerSyncCommitteePeriod
	return slot - (slot % slotsPerSyncCommitteePeriod)
}

func (b *BeaconChainConfig) SyncCommitteePeriod(slot uint64) uint64 {
	return slot / (b.SlotsPerEpoch * b.EpochsPerSyncCommitteePeriod)
}

// SyncCommitteeAggregationBitsSize returns the byte length of the aggregation bits
// in a sync committee Contribution: SyncCommitteeSize / SyncCommitteeSubnetCount / 8.
func (b *BeaconChainConfig) SyncCommitteeAggregationBitsSize() int {
	return int(b.SyncCommitteeSize) / int(b.SyncCommitteeSubnetCount) / 8
}

func (b *BeaconChainConfig) ValidateExecutionRequestTypeConstants() error {
	expected := []struct {
		name string
		got  ConfigByte
		want byte
		fork uint64
	}{
		{name: "DEPOSIT_REQUEST_TYPE", got: b.DepositRequestType, want: executiontypes.DepositRequestType, fork: b.ElectraForkEpoch},
		{name: "WITHDRAWAL_REQUEST_TYPE", got: b.WithdrawalRequestType, want: executiontypes.WithdrawalRequestType, fork: b.ElectraForkEpoch},
		{name: "CONSOLIDATION_REQUEST_TYPE", got: b.ConsolidationRequestType, want: executiontypes.ConsolidationRequestType, fork: b.ElectraForkEpoch},
		{name: "BUILDER_DEPOSIT_REQUEST_TYPE", got: b.BuilderDepositRequestType, want: executiontypes.BuilderDepositRequestType, fork: b.GloasForkEpoch},
		{name: "BUILDER_EXIT_REQUEST_TYPE", got: b.BuilderExitRequestType, want: executiontypes.BuilderExitRequestType, fork: b.GloasForkEpoch},
		{name: "VALIDATOR_PQ_REGISTRATION_REQUEST_TYPE", got: b.ValidatorPQRegistrationRequestType, want: executiontypes.ValidatorPQRegistrationRequestType, fork: b.HezeForkEpoch},
		{name: "BUILDER_PQ_REGISTRATION_REQUEST_TYPE", got: b.BuilderPQRegistrationRequestType, want: executiontypes.BuilderPQRegistrationRequestType, fork: b.HezeForkEpoch},
	}
	for _, item := range expected {
		active := item.fork != b.FarFutureEpoch
		if item.fork == b.ElectraForkEpoch && b.GloasForkEpoch != b.FarFutureEpoch {
			active = true
		}
		if !active {
			continue
		}
		if byte(item.got) != item.want {
			return fmt.Errorf("%s mismatch: beacon config has %#x, execution layer uses %#x", item.name, byte(item.got), item.want)
		}
	}
	return nil
}

func (b *BeaconChainConfig) RoundSlotToVotePeriod(slot uint64) uint64 {
	p := b.SlotsPerEpoch * b.EpochsPerEth1VotingPeriod
	return slot - (slot % p)
}

func (b *BeaconChainConfig) GetCurrentStateVersion(epoch uint64) StateVersion {
	forkEpochList := []uint64{
		b.AltairForkEpoch,
		b.BellatrixForkEpoch,
		b.CapellaForkEpoch,
		b.DenebForkEpoch,
		b.ElectraForkEpoch,
		b.FuluForkEpoch,
		b.GloasForkEpoch,
		b.HezeForkEpoch,
		b.IzarForkEpoch,
	}
	stateVersion := Phase0Version
	for _, forkEpoch := range forkEpochList {
		if forkEpoch > epoch || forkEpoch == math.MaxUint64 {
			return stateVersion
		}
		stateVersion++
	}
	return stateVersion
}

// ForkSchemaMatchesSlot reports whether an object decoded with decodedVersion is
// consistent with the fork implied by slot. A peer picks the response fork digest,
// so the two are independent inputs; Gloas and Heze changed which fields BeaconBody
// and DataColumnSidecar carry, so a disagreement reaches a field left unset.
func (b *BeaconChainConfig) ForkSchemaMatchesSlot(slot uint64, decodedVersion StateVersion) bool {
	if decodedVersion > HighestStateVersion {
		return false
	}
	return bodySchema(b.GetCurrentStateVersion(slot/b.SlotsPerEpoch)) == bodySchema(decodedVersion)
}

// bodySchema returns the first fork of the body layout that v uses.
func bodySchema(v StateVersion) StateVersion {
	switch {
	case v == IzarVersion:
		return IzarVersion
	case v.IsHezeLineage():
		return HezeVersion
	case v >= GloasVersion:
		return GloasVersion
	default:
		return Phase0Version
	}
}

// AttestationDueMs returns the attestation deadline in milliseconds from slot start.
func (b *BeaconChainConfig) AttestationDueMs(gloas bool) uint64 {
	if b == nil || b.SecondsPerSlot == 0 {
		return 0
	}
	if gloas {
		return b.BpsToMs(b.AttestationDueBpsGloas)
	}
	return b.BpsToMs(b.AttestationDueBps)
}

// BpsToMs converts a fraction of a slot in basis points to the nearest millisecond.
// A half millisecond rounds up.
func (b *BeaconChainConfig) BpsToMs(bps uint64) uint64 {
	return (b.SecondsPerSlot*bps*1000 + BpsFactor/2) / BpsFactor
}

// PayloadAttestationDueMs returns the Gloas PTC deadline in milliseconds from slot start.
func (b *BeaconChainConfig) PayloadAttestationDueMs() uint64 {
	return b.BpsToMs(b.PayloadAttestationDueBps)
}

// InitializeForkSchedule initializes the schedules forks baked into the config.
func (b *BeaconChainConfig) InitializeForkSchedule() {
	b.ForkVersionSchedule = configForkSchedule(b)
	// sort blob schedule by epoch in ascending order
	slices.SortFunc(b.BlobSchedule, func(a, b BlobParameters) int {
		return cmp.Compare(a.Epoch, b.Epoch)
	})
	slices.SortFunc(b.GasLimitSchedule, func(a, b GasLimitScheduleEntry) int {
		return cmp.Compare(a.Epoch, b.Epoch)
	})
}

func configForkSchedule(b *BeaconChainConfig) map[common.Bytes4]VersionScheduleEntry {
	fvs := map[common.Bytes4]VersionScheduleEntry{}
	add := func(version ConfigForkVersion, epoch uint64, stateVersion StateVersion) {
		key := utils.Uint32ToBytes4(uint32(version))
		// An unscheduled fork that reuses a fork version must not hide the fork that uses it.
		if _, ok := fvs[key]; ok && epoch == math.MaxUint64 {
			return
		}
		fvs[key] = VersionScheduleEntry{epoch, stateVersion}
	}
	add(b.GenesisForkVersion, b.GenesisSlot/b.SlotsPerEpoch, Phase0Version)
	add(b.AltairForkVersion, b.AltairForkEpoch, AltairVersion)
	add(b.BellatrixForkVersion, b.BellatrixForkEpoch, BellatrixVersion)
	add(b.CapellaForkVersion, b.CapellaForkEpoch, CapellaVersion)
	add(b.DenebForkVersion, b.DenebForkEpoch, DenebVersion)
	add(b.ElectraForkVersion, b.ElectraForkEpoch, ElectraVersion)
	add(b.FuluForkVersion, b.FuluForkEpoch, FuluVersion)
	add(b.GloasForkVersion, b.GloasForkEpoch, GloasVersion)
	add(b.HezeForkVersion, b.HezeForkEpoch, HezeVersion)
	add(b.IzarForkVersion, b.IzarForkEpoch, IzarVersion)
	return fvs
}

func (b *BeaconChainConfig) ParticipationWeights() []uint64 {
	return []uint64{
		b.TimelySourceWeight,
		b.TimelyTargetWeight,
		b.TimelyHeadWeight,
	}
}

func (b *BeaconChainConfig) ParticipationWeightsForVersion(version StateVersion) []uint64 {
	if version >= IzarVersion {
		return []uint64{
			b.TimelySourceWeightIzar,
			b.TimelyTargetWeight,
			b.TimelyHeadWeightIzar,
		}
	}
	return b.ParticipationWeights()
}

var MainnetBeaconConfig BeaconChainConfig = BeaconChainConfig{
	// Constants (Non-configurable)
	FarFutureEpoch:           math.MaxUint64,
	FarFutureSlot:            math.MaxUint64,
	BaseRewardsPerEpoch:      4,
	DepositContractTreeDepth: 32,
	GenesisDelay:             604800, // 1 week.

	// Misc constant.
	TargetCommitteeSize:              128,
	MaxValidatorsPerCommittee:        2048,
	MaxCommitteesPerSlot:             64,
	MinPerEpochChurnLimit:            4,
	ChurnLimitQuotient:               1 << 16,
	MaxPerEpochActivationChurnLimit:  8,
	ShuffleRoundCount:                90,
	MinGenesisActiveValidatorCount:   16384,
	MinGenesisTime:                   1606824000, // Dec 1, 2020, 12pm UTC.
	TargetAggregatorsPerCommittee:    16,
	HysteresisQuotient:               4,
	HysteresisDownwardMultiplier:     1,
	HysteresisUpwardMultiplier:       5,
	MinEpochsForBlobSidecarsRequests: 4096,
	FieldElementsPerBlob:             4096,
	MaxBytesPerTransaction:           MaxBytesPerTransactionDefault,
	MaxExtraDataBytes:                32,
	MaxRequestBlobSidecars:           768,
	MaxRequestBlobSidecarsElectra:    1152, // MAX_REQUEST_BLOCKS_DENEB * MAX_BLOBS_PER_BLOCK_ELECTRA
	MaxRequestBlocks:                 1024,
	MaxRequestBlocksDeneb:            128,
	MaxRequestPayloads:               128,
	MinTransactionGas:                4096,
	MaxTransactionsPerPayload:        MaxTransactionsPerPayloadDefault,
	SubnetsPerNode:                   2,
	SubnetsPerNodeIzar:               1,
	VersionedHashVersionKzg:          ConfigByte(1),

	// Gwei value constants.
	MinDepositAmount:           1 * 1e9,
	MaxEffectiveBalance:        32 * 1e9,
	MinActivationBalance:       32 * 1e9,
	MaxEffectiveBalanceElectra: 2048 * 1e9,
	EjectionBalance:            16 * 1e9,
	EffectiveBalanceIncrement:  1 * 1e9,

	// Initial value constants.
	BLSWithdrawalPrefixByte:         ConfigByte(0),
	ETH1AddressWithdrawalPrefixByte: ConfigByte(1),

	// Time parameter constants.
	MinAttestationInclusionDelay:     1,
	SecondsPerSlot:                   12,
	AttestationDueBps:                AttestationDueBps,
	AggregateDueBps:                  AggregateDueBps,
	SyncMessageDueBps:                SyncMessageDueBps,
	ContributionDueBps:               ContributionDueBps,
	AttestationDueBpsGloas:           AttestationDueBpsGloas,
	AggregateDueBpsGloas:             AggregateDueBpsGloas,
	SyncMessageDueBpsGloas:           SyncMessageDueBpsGloas,
	ContributionDueBpsGloas:          ContributionDueBpsGloas,
	PayloadAttestationDueBps:         PayloadAttestationDueBps,
	ReorgHeadWeightThreshold:         ReorgHeadWeightThreshold,
	SlotsPerEpoch:                    32,
	MinSeedLookahead:                 1,
	MaxSeedLookahead:                 4,
	EpochsPerEth1VotingPeriod:        64,
	SlotsPerHistoricalRoot:           8192,
	MinValidatorWithdrawabilityDelay: 256,
	ShardCommitteePeriod:             256,
	MinEpochsToInactivityPenalty:     4,
	Eth1FollowDistance:               2048,
	SafeSlotsToUpdateJustified:       8,

	// Fork choice algorithm constants.
	ProposerScoreBoost: 40,
	IntervalsPerSlot:   3,

	// Ethereum PoW parameters.
	DepositChainID:         1, // Chain ID of eth1 mainnet.
	DepositNetworkID:       1, // Network ID of eth1 mainnet.
	DepositContractAddress: "0x00000000219ab540356cBB839Cbe05303d7705Fa",

	// Validator params.
	RandomSubnetsPerValidator:         1 << 0,
	EpochsPerRandomSubnetSubscription: 1 << 8,

	// While eth1 mainnet block times are closer to 13s, we must conform with other clients in
	// order to vote on the correct eth1 blocks.
	//
	// Additional context: https://github.com/ethereum/consensus-specs/issues/2132
	// Bug prompting this change: https://github.com/prysmaticlabs/prysm/issues/7856
	// Future optimization: https://github.com/prysmaticlabs/prysm/issues/7739
	SecondsPerETH1Block: 14,

	// State list length constants.
	EpochsPerHistoricalVector: 65536,
	EpochsPerSlashingsVector:  8192,
	HistoricalRootsLimit:      16777216,
	ValidatorRegistryLimit:    1099511627776,

	// Reward and penalty quotients constants.
	BaseRewardFactor:               64,
	WhistleBlowerRewardQuotient:    512,
	ProposerRewardQuotient:         8,
	InactivityPenaltyQuotient:      67108864,
	MinSlashingPenaltyQuotient:     128,
	ProportionalSlashingMultiplier: 1,

	// Max operations per block constants.
	MaxProposerSlashings:                  16,
	MaxAttesterSlashings:                  2,
	MaxAttesterSlashingsElectra:           1,
	MaxAttesterSlashingsIzar:              64,
	MaxAttestations:                       128,
	MaxAttestationsElectra:                8,
	MaxAttestationsIzar:                   16,
	MaxAttestationSignaturesPerBlock:      1024,
	MaxAttesterSlashingSignaturesPerBlock: 128,
	MaxOrbitAttestationSignaturesPerBlock: 128,
	MaxDeposits:                           16,
	MaxVoluntaryExits:                     16,
	MaxWithdrawalsPerPayload:              16,
	MaxBlsToExecutionChanges:              16,
	MaxValidatorsPerWithdrawalsSweep:      16384,
	MaxBlobCommittmentsPerBlock:           4096,

	// BLS domain values.
	DomainBeaconProposer:              utils.Uint32ToBytes4(0x00000000),
	DomainBeaconAttester:              utils.Uint32ToBytes4(0x01000000),
	DomainRandao:                      utils.Uint32ToBytes4(0x02000000),
	DomainDeposit:                     utils.Uint32ToBytes4(0x03000000),
	DomainVoluntaryExit:               utils.Uint32ToBytes4(0x04000000),
	DomainSelectionProof:              utils.Uint32ToBytes4(0x05000000),
	DomainAggregateAndProof:           utils.Uint32ToBytes4(0x06000000),
	DomainSyncCommittee:               utils.Uint32ToBytes4(0x07000000),
	DomainSyncCommitteeSelectionProof: utils.Uint32ToBytes4(0x08000000),
	DomainContributionAndProof:        utils.Uint32ToBytes4(0x09000000),
	DomainApplicationMask:             utils.Uint32ToBytes4(0x00000001),
	DomainApplicationBuilder:          utils.Uint32ToBytes4(0x00000001),
	DomainBLSToExecutionChange:        utils.Uint32ToBytes4(0x0A000000),
	DomainBeaconBuilder:               utils.Uint32ToBytes4(0x0B000000),
	DomainPtcAttester:                 utils.Uint32ToBytes4(0x0C000000),
	DomainProposerPreferences:         utils.Uint32ToBytes4(0x0D000000),
	DomainBuilderDeposit:              utils.Uint32ToBytes4(0x0E000000),
	DomainOrbit:                       utils.Uint32ToBytes4(0x12000000),

	// Prysm constants.
	ConfigName: "mainnet",
	PresetBase: "mainnet",

	// Slasher related values.
	PruneSlasherStoragePeriod:       10,
	SlashingProtectionPruningEpochs: 512,

	// Fork related values.
	GenesisForkVersion:   0,
	AltairForkVersion:    0x01000000,
	AltairForkEpoch:      74240,
	BellatrixForkVersion: 0x02000000,
	BellatrixForkEpoch:   144896,
	CapellaForkVersion:   0x03000000,
	CapellaForkEpoch:     194048,
	DenebForkVersion:     0x04000000,
	DenebForkEpoch:       269568,
	ElectraForkVersion:   0x05000000,
	ElectraForkEpoch:     364032,
	FuluForkVersion:      0x06000000,
	FuluForkEpoch:        411392,
	GloasForkVersion:     0x07000000,
	GloasForkEpoch:       math.MaxUint64,
	HezeForkVersion:      0x08000000,
	HezeForkEpoch:        math.MaxUint64,
	IzarForkVersion:      0x09000000,
	IzarForkEpoch:        math.MaxUint64,

	AttesterSlashingsDisabledEpoch: math.MaxUint64,

	// New values introduced in Altair hard fork 1.
	// Participation flag indices.
	TimelySourceFlagIndex: 0,
	TimelyTargetFlagIndex: 1,
	TimelyHeadFlagIndex:   2,

	// Incentivization weight values.
	TimelySourceWeight: 14,
	TimelyTargetWeight: 26,
	TimelyHeadWeight:   14,
	SyncRewardWeight:   2,
	ProposerWeight:     8,
	WeightDenominator:  64,

	// Validator related values.
	TargetAggregatorsPerSyncSubcommittee: 16,
	SyncCommitteeSubnetCount:             4,

	// Misc values.
	SyncCommitteeSize:            512,
	InactivityScoreBias:          4,
	InactivityScoreRecoveryRate:  16,
	EpochsPerSyncCommitteePeriod: 256,
	BytesPerLogsBloom:            256,

	// Updated penalty values.
	InactivityPenaltyQuotientAltair:         3 * 1 << 24, //50331648
	MinSlashingPenaltyQuotientAltair:        64,
	ProportionalSlashingMultiplierAltair:    2,
	MinSlashingPenaltyQuotientBellatrix:     32,
	ProportionalSlashingMultiplierBellatrix: 3,
	InactivityPenaltyQuotientBellatrix:      1 << 24,

	// Light client
	MinSyncCommitteeParticipants: 1,

	// Bellatrix
	TerminalBlockHashActivationEpoch: 18446744073709551615,
	TerminalBlockHash:                [32]byte{},
	TerminalTotalDifficulty:          "58750000000000000000000", // Estimated: Sept 15, 2022
	DefaultBuilderGasLimit:           uint64(36000000),

	// Mevboost circuit breaker
	MaxBuilderConsecutiveMissedSlots: 3,
	MaxBuilderEpochMissedSlots:       8,

	MaxBlobGasPerBlock:     786432,
	MaxBlobsPerBlock:       6,
	BlobSidecarSubnetCount: 6,

	WhiskEpochsPerShufflingPhase: 256,
	WhiskProposerSelectionGap:    2,

	// EIP-7594
	NumberOfColumns:                        128,
	MaxCellsInExtendedMatrix:               768,
	DataColumnSidecarSubnetCount:           128,
	MaxRequestDataColumnSidecars:           16384, // MAX_REQUEST_BLOCKS_DENEB * NUMBER_OF_COLUMNS
	SamplesPerSlot:                         8,
	CustodyRequirement:                     4,
	TargetNumberOfPeers:                    70,
	NumberOfCustodyGroups:                  128,
	MinEpochsForDataColumnSidecarsRequests: 1 << 12, // 4096 epochs

	// Electra
	MinPerEpochChurnLimitElectra:                 128_000_000_000,
	MaxPerEpochActivationExitChurnLimit:          256_000_000_000,
	MaxDepositRequestsPerPayload:                 8192,
	MaxWithdrawalRequestsPerPayload:              16,
	MaxConsolidationRequestsPerPayload:           2,
	MaxBuilderDepositRequestsPerPayload:          64,
	MaxBuilderExitRequestsPerPayload:             16,
	MaxValidatorPQRegistrationRequestsPerPayload: 1024,
	MaxBuilderPQRegistrationRequestsPerPayload:   1024,
	MinSlashingPenaltyQuotientElectra:            4096,
	WhistleBlowerRewardQuotientElectra:           4096,
	MaxPendingPartialsPerWithdrawalsSweep:        8,
	MaxPendingDepositsPerEpoch:                   16,
	PendingDepositLimits:                         1 << 27,
	PendingPartialWithdrawalsLimit:               1 << 27,
	PendingConsolidationsLimit:                   1 << 18,
	MaxBlobsPerBlockElectra:                      9,
	BlobSidecarSubnetCountElectra:                9,
	// Electra constants.
	UnsetDepositRequestsStartIndex:     ^uint64(0), // 2**64 - 1
	FullExitRequestAmount:              0,
	CompoundingWithdrawalPrefix:        0x02,
	DepositRequestType:                 0x00,
	WithdrawalRequestType:              0x01,
	ConsolidationRequestType:           0x02,
	BuilderDepositRequestType:          0x03,
	BuilderExitRequestType:             0x04,
	ValidatorPQRegistrationRequestType: 0x05,
	BuilderPQRegistrationRequestType:   0x06,
	PayloadBuilderVersion:              0,

	// Fulu
	ValidatorCustodyRequirement:      8,
	BalancePerAdditionalCustodyGroup: 32_000_000_000,
	BlobSchedule: []BlobParameters{
		{412672, 15},
		{419072, 21},
	},
	GasLimitSchedule: []GasLimitScheduleEntry{},

	// Gloas
	ChurnLimitQuotientGloas:              1 << 15,
	ConsolidationChurnLimitQuotient:      1 << 16,
	MaxPerEpochActivationChurnLimitGloas: 256_000_000_000,
	BuilderWithdrawalPrefix:              0xB0,
	PayloadDueBps:                        5000,
	PtcSize:                              512,
	MaxPayloadAttestations:               4,
	BuilderRegistryLimit:                 1 << 40,
	BuilderPendingWithdrawalsLimit:       1 << 20,
	MaxBuildersPerWithdrawalsSweep:       1 << 14,
	MinBuilderWithdrawabilityDelay:       64,

	// PQ
	UnregisteredValidatorWithdrawabilityDelay: 1 << 14,
	MaxEffectiveBalanceIzar:                   8192 * 1e9,
	PtcSizeIzar:                               32,
	TimelySourceWeightIzar:                    15,
	TimelyHeadWeightIzar:                      15,
	CoreSize:                                  7168,
	OrbitSize:                                 1024,
	AttestingSetEpochs:                        3,
	AttestingSetLimit:                         16384,
}

func mainnetConfig() BeaconChainConfig {
	cfg := MainnetBeaconConfig
	cfg.AttesterSlashingsDisabledEpoch = 501248
	cfg.GloasForkEpoch = 505600
	cfg.GasLimitSchedule = []GasLimitScheduleEntry{
		{Epoch: cfg.GloasForkEpoch, GasLimit: 200_000_000},
	}
	cfg.InitializeForkSchedule()
	return cfg
}

const (
	MaxSecondsPerSlot  = 3600
	MaxEpochsPerTimer  = 100
	maxSecondsPerEpoch = uint64(math.MaxInt64/time.Second) / MaxEpochsPerTimer
)

func CustomConfig(configFile string) (BeaconChainConfig, NetworkConfig, error) {
	networkConfig, beaconCfg := GetConfigsByNetwork(chainspec.MainnetChainID)
	networkConfig.BootNodes = nil
	b, err := os.ReadFile(configFile) // just pass the file name
	if err != nil {
		return BeaconChainConfig{}, NetworkConfig{}, err
	}

	var rawCfg map[string]any
	if err := yaml.Unmarshal(b, &rawCfg); err != nil {
		return BeaconChainConfig{}, NetworkConfig{}, err
	}
	for _, key := range []string{"SECONDS_PER_SLOT", "SLOT_DURATION_MS", "SLOTS_PER_EPOCH", "SLOTS_PER_HISTORICAL_ROOT"} {
		value, ok := rawCfg[key]
		if _, isFloat := value.(float64); isFloat || ok && value == nil {
			return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("%s must be a non-null YAML integer in the uint64 range", key)
		}
	}

	// Detect PRESET_BASE to use the correct base config.
	// The minimal preset has different SSZ vector sizes, committee sizes, etc.
	var presetProbe struct {
		PresetBase     string  `yaml:"PRESET_BASE"`
		SlotDurationMs *uint64 `yaml:"SLOT_DURATION_MS"`
	}
	if err := yaml.Unmarshal(b, &presetProbe); err != nil {
		return BeaconChainConfig{}, NetworkConfig{}, err
	}
	if presetProbe.PresetBase == "minimal" {
		ApplyMinimalPreset(beaconCfg)
	}
	if ms := presetProbe.SlotDurationMs; ms != nil {
		if *ms%1000 != 0 {
			return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("SLOT_DURATION_MS is %d, want a multiple of 1000", *ms)
		}
		beaconCfg.SecondsPerSlot = *ms / 1000
	}

	// setup beacon chain config
	beaconCfg.GasLimitSchedule = nil
	beaconCfg.GloasForkEpoch = math.MaxUint64
	if err := yaml.Unmarshal(b, &beaconCfg); err != nil {
		return BeaconChainConfig{}, NetworkConfig{}, err
	}
	if beaconCfg.SlotsPerEpoch == 0 {
		return BeaconChainConfig{}, NetworkConfig{}, errors.New("SLOTS_PER_EPOCH must be positive")
	}
	if beaconCfg.SlotsPerEpoch > maxSecondsPerEpoch {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("SLOTS_PER_EPOCH is %d, want at most %d", beaconCfg.SlotsPerEpoch, maxSecondsPerEpoch)
	}
	if beaconCfg.SlotsPerHistoricalRoot/beaconCfg.SlotsPerEpoch < 2 || beaconCfg.SlotsPerHistoricalRoot%beaconCfg.SlotsPerEpoch != 0 {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("SLOTS_PER_HISTORICAL_ROOT is %d, want 2 or more whole epochs of %d slots", beaconCfg.SlotsPerHistoricalRoot, beaconCfg.SlotsPerEpoch)
	}
	if maxSeconds := min(MaxSecondsPerSlot, maxSecondsPerEpoch/beaconCfg.SlotsPerEpoch); beaconCfg.SecondsPerSlot == 0 || beaconCfg.SecondsPerSlot > maxSeconds {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("a slot has %d seconds, want 1 to %d: check SECONDS_PER_SLOT, SLOT_DURATION_MS and SLOTS_PER_EPOCH", beaconCfg.SecondsPerSlot, maxSeconds)
	}
	if ms := presetProbe.SlotDurationMs; ms != nil && *ms != beaconCfg.SecondsPerSlot*1000 {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("SLOT_DURATION_MS is %d, but SECONDS_PER_SLOT is %d", *ms, beaconCfg.SecondsPerSlot)
	}
	if beaconCfg.GasLimitSchedule == nil {
		beaconCfg.GasLimitSchedule = []GasLimitScheduleEntry{}
	}

	// Forks absent from a custom config are unscheduled (far-future), as in other
	// clients, rather than inheriting the mainnet base config's finite epochs.
	forkEpochs := []struct {
		key     string
		epoch   *uint64
		version ConfigForkVersion
	}{
		{"ALTAIR_FORK_EPOCH", &beaconCfg.AltairForkEpoch, beaconCfg.AltairForkVersion},
		{"BELLATRIX_FORK_EPOCH", &beaconCfg.BellatrixForkEpoch, beaconCfg.BellatrixForkVersion},
		{"CAPELLA_FORK_EPOCH", &beaconCfg.CapellaForkEpoch, beaconCfg.CapellaForkVersion},
		{"DENEB_FORK_EPOCH", &beaconCfg.DenebForkEpoch, beaconCfg.DenebForkVersion},
		{"ELECTRA_FORK_EPOCH", &beaconCfg.ElectraForkEpoch, beaconCfg.ElectraForkVersion},
		{"FULU_FORK_EPOCH", &beaconCfg.FuluForkEpoch, beaconCfg.FuluForkVersion},
		{"GLOAS_FORK_EPOCH", &beaconCfg.GloasForkEpoch, beaconCfg.GloasForkVersion},
		{"HEZE_FORK_EPOCH", &beaconCfg.HezeForkEpoch, beaconCfg.HezeForkVersion},
		{"IZAR_FORK_EPOCH", &beaconCfg.IzarForkEpoch, beaconCfg.IzarForkVersion},
	}
	prevKey, prevEpoch, unscheduledKey := "", uint64(0), ""
	type versionUse struct {
		key   string
		epoch uint64
	}
	versionUses := map[ConfigForkVersion]versionUse{beaconCfg.GenesisForkVersion: {"genesis", beaconCfg.GenesisSlot / beaconCfg.SlotsPerEpoch}}
	for _, fork := range forkEpochs {
		if _, ok := rawCfg[fork.key]; !ok {
			*fork.epoch = math.MaxUint64
		}
		if *fork.epoch == math.MaxUint64 {
			if unscheduledKey == "" {
				unscheduledKey = fork.key
			}
			continue
		}
		if unscheduledKey != "" && (fork.epoch == &beaconCfg.HezeForkEpoch || fork.epoch == &beaconCfg.IzarForkEpoch) {
			return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("%s requires %s", fork.key, unscheduledKey)
		}
		if *fork.epoch < prevEpoch {
			return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("%s %d is before %s %d", fork.key, *fork.epoch, prevKey, prevEpoch)
		}
		prevKey, prevEpoch = fork.key, *fork.epoch
		if other, ok := versionUses[fork.version]; ok && other.epoch != *fork.epoch {
			return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("%s and %s use the same fork version %#08x at different epochs", other.key, fork.key, uint32(fork.version))
		}
		versionUses[fork.version] = versionUse{fork.key, *fork.epoch}
	}

	// A network without the key disables attester slashings from Gloas, not from mainnet's epoch.
	if rawCfg["ATTESTER_SLASHINGS_DISABLED_EPOCH"] == nil {
		beaconCfg.AttesterSlashingsDisabledEpoch = beaconCfg.GloasForkEpoch
	}

	beaconCfg.InitializeForkSchedule()
	if err := beaconCfg.ValidateExecutionRequestTypeConstants(); err != nil {
		return BeaconChainConfig{}, NetworkConfig{}, err
	}
	if beaconCfg.MaxCommitteesPerSlot > MaxSupportedCommitteesPerSlot {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("MAX_COMMITTEES_PER_SLOT exceeds supported limit: %d > %d", beaconCfg.MaxCommitteesPerSlot, MaxSupportedCommitteesPerSlot)
	}
	if beaconCfg.MaxValidatorsPerCommittee > MaxSupportedValidatorsPerCommittee {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("MAX_VALIDATORS_PER_COMMITTEE exceeds supported limit: %d > %d", beaconCfg.MaxValidatorsPerCommittee, uint64(MaxSupportedValidatorsPerCommittee))
	}
	if beaconCfg.AttestingSetEpochs != 3 {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("ATTESTING_SET_EPOCHS is %d, only 3 is supported", beaconCfg.AttestingSetEpochs)
	}
	limit := beaconCfg.AttestingSetLimit
	if limit != 16384 {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("ATTESTING_SET_LIMIT is %d, only 16384 is supported", limit)
	}
	if beaconCfg.CoreSize > limit || beaconCfg.OrbitSize > limit-beaconCfg.CoreSize {
		return BeaconChainConfig{}, NetworkConfig{}, fmt.Errorf("CORE_SIZE %d plus ORBIT_SIZE %d exceeds ATTESTING_SET_LIMIT %d", beaconCfg.CoreSize, beaconCfg.OrbitSize, limit)
	}

	// setup network config
	if err := yaml.Unmarshal(b, &networkConfig); err != nil {
		return BeaconChainConfig{}, NetworkConfig{}, err
	}
	return *beaconCfg, *networkConfig, nil
}

// ApplyMinimalPreset overrides the mainnet base config with values from the
// Ethereum consensus-specs "minimal" preset. Only fields that differ from
// mainnet are changed. Reference:
// https://github.com/ethereum/consensus-specs/tree/dev/presets/minimal
func ApplyMinimalPreset(cfg *BeaconChainConfig) {
	cfg.PresetBase = "minimal"

	// Phase0 preset differences
	cfg.SecondsPerSlot = 6
	cfg.TargetCommitteeSize = 4
	cfg.MaxCommitteesPerSlot = 4
	cfg.ShuffleRoundCount = 10
	cfg.MinGenesisActiveValidatorCount = 64
	cfg.Eth1FollowDistance = 16
	cfg.SlotsPerEpoch = 8
	cfg.SlotsPerHistoricalRoot = 64
	cfg.EpochsPerHistoricalVector = 64
	cfg.EpochsPerSlashingsVector = 64
	cfg.EpochsPerEth1VotingPeriod = 4
	cfg.GenesisDelay = 300

	// Altair preset differences
	cfg.SyncCommitteeSize = 32
	cfg.EpochsPerSyncCommitteePeriod = 8

	// Capella preset differences
	cfg.MaxWithdrawalsPerPayload = 4
	cfg.MaxValidatorsPerWithdrawalsSweep = 16

	// Electra preset differences
	cfg.PendingPartialWithdrawalsLimit = 64
	cfg.PendingConsolidationsLimit = 64
	cfg.MaxPendingPartialsPerWithdrawalsSweep = 2

	// Electra preset differences
	cfg.PendingPartialWithdrawalsLimit = 64
	cfg.PendingConsolidationsLimit = 64
	cfg.MaxPendingPartialsPerWithdrawalsSweep = 2

	// Phase0 preset differences (rewards/penalties that differ from mainnet)
	cfg.InactivityPenaltyQuotient = 33554432
	cfg.MinSlashingPenaltyQuotient = 64
	cfg.ProportionalSlashingMultiplier = 2

	// Gloas preset differences
	cfg.PtcSize = 16
	cfg.MaxBuildersPerWithdrawalsSweep = 16

	// Izar preset differences
	cfg.PtcSizeIzar = 8
	cfg.MaxAttestationSignaturesPerBlock = 128
	cfg.MaxAttesterSlashingSignaturesPerBlock = 64
	cfg.MaxOrbitAttestationSignaturesPerBlock = 16
	cfg.MaxAttesterSlashingsIzar = 32
}

func sepoliaConfig() BeaconChainConfig {
	cfg := MainnetBeaconConfig
	cfg.AttesterSlashingsDisabledEpoch = 373880
	cfg.MinGenesisTime = 1655647200
	cfg.GenesisDelay = 86400
	cfg.MinGenesisActiveValidatorCount = 1300
	cfg.ConfigName = "sepolia"

	cfg.GenesisForkVersion = 0x90000069
	cfg.SecondsPerETH1Block = 14
	cfg.DepositChainID = chainspec.SepoliaChainID
	cfg.DepositNetworkID = chainspec.SepoliaChainID
	cfg.AltairForkEpoch = 50
	cfg.AltairForkVersion = 0x90000070
	cfg.BellatrixForkEpoch = 100
	cfg.BellatrixForkVersion = 0x90000071
	cfg.CapellaForkEpoch = 56832
	cfg.CapellaForkVersion = 0x90000072
	cfg.DenebForkEpoch = 132608
	cfg.DenebForkVersion = 0x90000073
	cfg.ElectraForkEpoch = 222464
	cfg.ElectraForkVersion = 0x90000074
	cfg.FuluForkEpoch = 272640
	cfg.FuluForkVersion = 0x90000075
	cfg.GloasForkEpoch = 353024
	cfg.GloasForkVersion = 0x90000076
	cfg.TerminalTotalDifficulty = "17000000000000000"
	cfg.DepositContractAddress = "0x7f02C3E3c98b133055B8B348B2Ac625669Ed295D"

	cfg.BlobSchedule = []BlobParameters{
		{274176, 15},
		{275712, 21},
	}
	cfg.GasLimitSchedule = []GasLimitScheduleEntry{
		{Epoch: 353024, GasLimit: 200_000_000},
	}

	cfg.InitializeForkSchedule()
	return cfg
}

func hoodiConfig() BeaconChainConfig {
	cfg := MainnetBeaconConfig
	cfg.AttesterSlashingsDisabledEpoch = 148672
	cfg.ConfigName = "hoodi"
	cfg.MinGenesisActiveValidatorCount = 16384
	cfg.MinGenesisTime = 1742212800
	cfg.GenesisForkVersion = 0x10000910
	cfg.GenesisDelay = 600

	// Time parameters
	cfg.SecondsPerSlot = 12
	cfg.SecondsPerETH1Block = 12
	cfg.Eth1FollowDistance = 2048

	// Forking
	cfg.AltairForkEpoch = 0
	cfg.AltairForkVersion = 0x20000910
	cfg.BellatrixForkEpoch = 0
	cfg.BellatrixForkVersion = 0x30000910
	cfg.CapellaForkEpoch = 0
	cfg.CapellaForkVersion = 0x40000910
	cfg.DenebForkEpoch = 0
	cfg.DenebForkVersion = 0x50000910
	cfg.ElectraForkEpoch = 2048
	cfg.ElectraForkVersion = 0x60000910
	cfg.FuluForkEpoch = 50688
	cfg.FuluForkVersion = 0x70000910
	cfg.GloasForkEpoch = 143616
	cfg.GloasForkVersion = 0x80000910
	cfg.TerminalTotalDifficulty = "0"
	cfg.TerminalBlockHash = [32]byte{}
	cfg.TerminalBlockHashActivationEpoch = math.MaxUint64

	// Deposit contract
	cfg.DepositContractAddress = "0x00000000219ab540356cBB839Cbe05303d7705Fa"
	cfg.DepositChainID = chainspec.HoodiChainID
	cfg.DepositNetworkID = chainspec.HoodiChainID

	cfg.MaxBlobsPerBlockElectra = 9
	cfg.BlobSidecarSubnetCountElectra = 9

	cfg.SlotsPerEpoch = 32
	cfg.EpochsPerSyncCommitteePeriod = 256
	cfg.MinPerEpochChurnLimit = 4

	cfg.BlobSchedule = []BlobParameters{
		{52480, 15},
		{54016, 21},
	}
	cfg.GasLimitSchedule = []GasLimitScheduleEntry{
		{Epoch: cfg.GloasForkEpoch, GasLimit: 200_000_000},
	}

	cfg.InitializeForkSchedule()
	return cfg
}

func bloatnetConfig() BeaconChainConfig {
	cfg := MainnetBeaconConfig
	cfg.ConfigName = "testnet"
	cfg.MinGenesisActiveValidatorCount = 500
	cfg.MinGenesisTime = 1771423200 // 2026-Feb-19 02:00:00 AM UTC
	cfg.GenesisForkVersion = 0x10364469
	cfg.GenesisDelay = 60

	// Time parameters
	cfg.SecondsPerSlot = 12
	cfg.SecondsPerETH1Block = 12
	cfg.Eth1FollowDistance = 2048
	cfg.MinValidatorWithdrawabilityDelay = 2
	cfg.ShardCommitteePeriod = 256

	// Validator cycle
	cfg.InactivityScoreBias = 4
	cfg.InactivityScoreRecoveryRate = 16
	cfg.EjectionBalance = 16000000000
	cfg.MinPerEpochChurnLimit = 4
	cfg.ChurnLimitQuotient = 128
	cfg.MaxPerEpochActivationChurnLimit = 8

	// Forking - all forks at epoch 0 except Fulu
	cfg.AltairForkEpoch = 0
	cfg.AltairForkVersion = 0x20364469
	cfg.BellatrixForkEpoch = 0
	cfg.BellatrixForkVersion = 0x30364469
	cfg.CapellaForkEpoch = 0
	cfg.CapellaForkVersion = 0x40364469
	cfg.DenebForkEpoch = 0
	cfg.DenebForkVersion = 0x50364469
	cfg.ElectraForkEpoch = 0
	cfg.ElectraForkVersion = 0x60364469
	cfg.FuluForkEpoch = math.MaxUint64
	cfg.FuluForkVersion = 0x70000000
	cfg.TerminalTotalDifficulty = "58750000000000000000000"
	cfg.TerminalBlockHash = [32]byte{}
	cfg.TerminalBlockHashActivationEpoch = math.MaxUint64

	// Deposit contract (same as mainnet)
	cfg.DepositContractAddress = "0x00000000219ab540356cBB839Cbe05303d7705Fa"
	cfg.DepositChainID = chainspec.MainnetChainID
	cfg.DepositNetworkID = chainspec.MainnetChainID

	// Blob parameters
	cfg.MaxBlobsPerBlock = 6
	cfg.MaxBlobsPerBlockElectra = 9
	cfg.BlobSidecarSubnetCountElectra = 9

	// Clear BlobSchedule since Fulu/Osaka is disabled on bloatnet
	cfg.BlobSchedule = []BlobParameters{}

	cfg.InitializeForkSchedule()
	return cfg
}

func gnosisConfig() BeaconChainConfig {
	cfg := MainnetBeaconConfig
	cfg.PresetBase = "gnosis"
	cfg.MinGenesisTime = 1638968400
	cfg.MinGenesisActiveValidatorCount = 4096
	cfg.GenesisDelay = 6000
	cfg.SecondsPerSlot = 5
	cfg.Eth1FollowDistance = 1024
	cfg.ConfigName = "gnosis"
	cfg.ChurnLimitQuotient = 1 << 12
	cfg.MinEpochsForBlockRequestsConfig = 33_024
	cfg.GenesisForkVersion = 0x00000064
	cfg.SecondsPerETH1Block = 6
	cfg.DepositChainID = chainspec.GnosisChainID
	cfg.DepositNetworkID = chainspec.GnosisChainID
	cfg.AltairForkEpoch = 512
	cfg.AltairForkVersion = 0x01000064
	cfg.BellatrixForkEpoch = 385536
	cfg.BellatrixForkVersion = 0x02000064
	cfg.CapellaForkEpoch = 648704
	cfg.CapellaForkVersion = 0x03000064
	cfg.DenebForkEpoch = 889856
	cfg.DenebForkVersion = 0x04000064
	cfg.ElectraForkEpoch = 1337856
	cfg.ElectraForkVersion = 0x05000064
	cfg.FuluForkEpoch = 1714688
	cfg.FuluForkVersion = 0x06000064
	cfg.TerminalTotalDifficulty = "8626000000000000000000058750000000000000000000"
	cfg.DepositContractAddress = "0x0B98057eA310F4d31F2a452B414647007d1645d9"
	cfg.BaseRewardFactor = 25
	cfg.SlotsPerEpoch = 16
	cfg.EpochsPerSyncCommitteePeriod = 512
	cfg.InactivityScoreRecoveryRate = 16
	cfg.InactivityScoreBias = 4
	cfg.MaxWithdrawalsPerPayload = 8
	cfg.MaxValidatorsPerWithdrawalsSweep = 8192
	cfg.MaxBlobsPerBlock = 2
	cfg.MaxBlobsPerBlockElectra = 2
	cfg.BlobSidecarSubnetCountElectra = 2
	cfg.MinEpochsForBlobSidecarsRequests = 16384
	cfg.MinEpochsForDataColumnSidecarsRequests = 16384
	cfg.MaxPerEpochActivationChurnLimit = 2
	cfg.MaxPerEpochActivationExitChurnLimit = 64_000_000_000
	cfg.MaxRequestBlobSidecarsElectra = 256
	cfg.MaxPendingPartialsPerWithdrawalsSweep = 6
	cfg.BlobSchedule = []BlobParameters{}
	cfg.InitializeForkSchedule()
	return cfg
}

func chiadoConfig() BeaconChainConfig {
	cfg := MainnetBeaconConfig
	cfg.PresetBase = "gnosis"
	cfg.MaxPendingPartialsPerWithdrawalsSweep = 6
	cfg.MinGenesisTime = 1665396000
	cfg.MinGenesisActiveValidatorCount = 6000
	cfg.GenesisDelay = 300
	cfg.SecondsPerSlot = 5
	cfg.Eth1FollowDistance = 1024
	cfg.ConfigName = "chiado"
	cfg.ChurnLimitQuotient = 1 << 12
	cfg.MinEpochsForBlockRequestsConfig = 33_024
	cfg.GenesisForkVersion = 0x0000006f
	cfg.SecondsPerETH1Block = 6
	cfg.DepositChainID = chainspec.ChiadoChainID
	cfg.DepositNetworkID = chainspec.ChiadoChainID
	cfg.AltairForkEpoch = 90
	cfg.AltairForkVersion = 0x0100006f
	cfg.BellatrixForkEpoch = 180
	cfg.BellatrixForkVersion = 0x0200006f
	cfg.CapellaForkEpoch = 244224
	cfg.CapellaForkVersion = 0x0300006f
	cfg.DenebForkEpoch = 516608
	cfg.DenebForkVersion = 0x0400006f
	cfg.ElectraForkEpoch = 948224
	cfg.ElectraForkVersion = 0x0500006f
	cfg.FuluForkEpoch = 1353216
	cfg.FuluForkVersion = 0x0600006f
	cfg.TerminalTotalDifficulty = "231707791542740786049188744689299064356246512"
	cfg.DepositContractAddress = "0xb97036A26259B7147018913bD58a774cf91acf25"
	cfg.BaseRewardFactor = 25
	cfg.SlotsPerEpoch = 16
	cfg.EpochsPerSyncCommitteePeriod = 512
	cfg.MaxWithdrawalsPerPayload = 8
	cfg.MaxValidatorsPerWithdrawalsSweep = 8192
	cfg.MaxBlobsPerBlock = 2
	cfg.MaxBlobsPerBlockElectra = 2
	cfg.BlobSidecarSubnetCountElectra = 2
	cfg.MinEpochsForBlobSidecarsRequests = 16384
	cfg.MinEpochsForDataColumnSidecarsRequests = 16384
	cfg.MaxPerEpochActivationChurnLimit = 2
	cfg.MaxPerEpochActivationExitChurnLimit = 64_000_000_000
	cfg.MaxRequestBlobSidecarsElectra = 256
	cfg.BlobSchedule = []BlobParameters{}
	cfg.InitializeForkSchedule()
	return cfg
}

func (b *BeaconChainConfig) GetMinSlashingPenaltyQuotient(version StateVersion) uint64 {
	switch version {
	case Phase0Version:
		return b.MinSlashingPenaltyQuotient
	case AltairVersion:
		return b.MinSlashingPenaltyQuotientAltair
	case BellatrixVersion:
		return b.MinSlashingPenaltyQuotientBellatrix
	case CapellaVersion:
		return b.MinSlashingPenaltyQuotientBellatrix
	case DenebVersion:
		return b.MinSlashingPenaltyQuotientBellatrix
	case ElectraVersion, FuluVersion, GloasVersion, HezeVersion, IzarVersion:
		return b.MinSlashingPenaltyQuotientElectra
	default:
		panic("not implemented")
	}
}

func (b *BeaconChainConfig) GetWhistleBlowerRewardQuotient(version StateVersion) uint64 {
	if version >= ElectraVersion {
		return b.WhistleBlowerRewardQuotientElectra
	}
	return b.WhistleBlowerRewardQuotient
}

func (b *BeaconChainConfig) GetProportionalSlashingMultiplier(version StateVersion) uint64 {
	switch version {
	case Phase0Version:
		return b.ProportionalSlashingMultiplier
	case AltairVersion:
		return b.ProportionalSlashingMultiplierAltair
	case BellatrixVersion, CapellaVersion, DenebVersion, ElectraVersion, FuluVersion, GloasVersion, HezeVersion, IzarVersion:
		return b.ProportionalSlashingMultiplierBellatrix
	default:
		panic("not implemented")
	}
}

func (b *BeaconChainConfig) GetPenaltyQuotient(version StateVersion) uint64 {
	switch version {
	case Phase0Version:
		return b.InactivityPenaltyQuotient
	case AltairVersion:
		return b.InactivityPenaltyQuotientAltair
	case BellatrixVersion:
		return b.InactivityPenaltyQuotientBellatrix
	case CapellaVersion:
		return b.InactivityPenaltyQuotientBellatrix
	case DenebVersion:
		return b.InactivityPenaltyQuotientBellatrix
	case ElectraVersion, FuluVersion, GloasVersion, HezeVersion, IzarVersion:
		return b.InactivityPenaltyQuotientBellatrix
	default:
		panic("not implemented")
	}
}

// Beacon configs
var BeaconConfigs map[NetworkType]BeaconChainConfig = map[NetworkType]BeaconChainConfig{
	chainspec.MainnetChainID:    mainnetConfig(),
	chainspec.SepoliaChainID:    sepoliaConfig(),
	chainspec.HoodiChainID:      hoodiConfig(),
	chainspec.GnosisChainID:     gnosisConfig(),
	chainspec.ChiadoChainID:     chiadoConfig(),
	chainspec.BloatnetNetworkID: bloatnetConfig(),
}

// Eth1DataVotesLength returns the maximum length of the votes on the Eth1 data,
// computed from the parameters in BeaconChainConfig.
func (b *BeaconChainConfig) Eth1DataVotesLength() uint64 {
	return b.EpochsPerEth1VotingPeriod * b.SlotsPerEpoch
}

// PreviousEpochAttestationsLength returns the maximum length of the pending
// attestation list for the previous epoch, computed from the parameters in
// BeaconChainConfig.
func (b *BeaconChainConfig) PreviousEpochAttestationsLength() uint64 {
	return b.SlotsPerEpoch * b.MaxAttestations
}

// CurrentEpochAttestationsLength returns the maximum length of the pending
// attestation list for the current epoch, computed from the parameters in
// BeaconChainConfig.
func (b *BeaconChainConfig) CurrentEpochAttestationsLength() uint64 {
	return b.SlotsPerEpoch * b.MaxAttestations
}

func (b *BeaconChainConfig) PtcSizeForVersion(version StateVersion) uint64 {
	if version >= IzarVersion {
		return b.PtcSizeIzar
	}
	return b.PtcSize
}

func (b *BeaconChainConfig) SubnetsPerNodeForVersion(version StateVersion) uint64 {
	if version >= IzarVersion {
		if b.SubnetsPerNodeIzar != 0 {
			return b.SubnetsPerNodeIzar
		}
		return 1
	}
	return b.SubnetsPerNode
}

func (b *BeaconChainConfig) MaxEffectiveBalanceForVersion(version StateVersion) uint64 {
	switch version {
	case Phase0Version, AltairVersion, BellatrixVersion, CapellaVersion, DenebVersion:
		return b.MaxEffectiveBalance
	case ElectraVersion, FuluVersion, GloasVersion, HezeVersion:
		return b.MaxEffectiveBalanceElectra
	case IzarVersion:
		return b.MaxEffectiveBalanceIzar
	default:
		panic("invalid version")
	}
}

func (b *BeaconChainConfig) MaxBlobsPerBlockByVersion(v StateVersion) uint64 {
	switch v {
	case Phase0Version, AltairVersion, BellatrixVersion, CapellaVersion, DenebVersion:
		return b.MaxBlobsPerBlock
	case ElectraVersion, FuluVersion, GloasVersion, HezeVersion, IzarVersion:
		return b.MaxBlobsPerBlockElectra
	}
	panic("invalid version")
}

// MaxBlobsPerBlockUpperBound returns the largest blobs-per-block limit across every fork
// and BPO schedule entry, so it safely upper-bounds the blob count of any block.
func (b *BeaconChainConfig) MaxBlobsPerBlockUpperBound() uint64 {
	m := max(b.MaxBlobsPerBlock, b.MaxBlobsPerBlockElectra)
	for _, p := range b.BlobSchedule {
		m = max(m, p.MaxBlobsPerBlock)
	}
	return m
}

func (b *BeaconChainConfig) MaxRequestBlobSidecarsByVersion(v StateVersion) int {
	if v >= ElectraVersion {
		return int(b.MaxRequestBlobSidecarsElectra)
	}
	if v == DenebVersion {
		return int(b.MaxRequestBlobSidecars)
	}
	panic("invalid version")
}

func (b *BeaconChainConfig) BlobSidecarSubnetCountByVersion(v StateVersion) uint64 {
	switch v {
	case Phase0Version, AltairVersion, BellatrixVersion, CapellaVersion, DenebVersion:
		return b.BlobSidecarSubnetCount
	case ElectraVersion, FuluVersion, GloasVersion, HezeVersion, IzarVersion:
		return b.BlobSidecarSubnetCountElectra
	}
	panic("invalid version")
}

func (b *BeaconChainConfig) GetForkVersionByVersion(v StateVersion) uint32 {
	switch v {
	case Phase0Version:
		return uint32(b.GenesisForkVersion)
	case AltairVersion:
		return uint32(b.AltairForkVersion)
	case BellatrixVersion:
		return uint32(b.BellatrixForkVersion)
	case CapellaVersion:
		return uint32(b.CapellaForkVersion)
	case DenebVersion:
		return uint32(b.DenebForkVersion)
	case ElectraVersion:
		return uint32(b.ElectraForkVersion)
	case FuluVersion:
		return uint32(b.FuluForkVersion)
	case GloasVersion:
		return uint32(b.GloasForkVersion)
	case HezeVersion:
		return uint32(b.HezeForkVersion)
	case IzarVersion:
		return uint32(b.IzarForkVersion)
	}
	panic("invalid version")
}

func (b *BeaconChainConfig) GetForkEpochByVersion(v StateVersion) uint64 {
	switch v {
	case Phase0Version:
		return 0
	case AltairVersion:
		return b.AltairForkEpoch
	case BellatrixVersion:
		return b.BellatrixForkEpoch
	case CapellaVersion:
		return b.CapellaForkEpoch
	case DenebVersion:
		return b.DenebForkEpoch
	case ElectraVersion:
		return b.ElectraForkEpoch
	case FuluVersion:
		return b.FuluForkEpoch
	case GloasVersion:
		return b.GloasForkEpoch
	case HezeVersion:
		return b.HezeForkEpoch
	case IzarVersion:
		return b.IzarForkEpoch
	}
	panic("invalid version")
}

func GetConfigsByNetwork(net NetworkType) (*NetworkConfig, *BeaconChainConfig) {
	networkConfig := NetworkConfigs[net]
	beaconConfig := BeaconConfigs[net]
	return &networkConfig, &beaconConfig
}

func GetConfigsByNetworkName(net string) (*NetworkConfig, *BeaconChainConfig, NetworkType, error) {
	switch net {
	case networkname.Mainnet:
		networkCfg, beaconCfg := GetConfigsByNetwork(chainspec.MainnetChainID)
		return networkCfg, beaconCfg, chainspec.MainnetChainID, nil
	case networkname.Sepolia:
		networkCfg, beaconCfg := GetConfigsByNetwork(chainspec.SepoliaChainID)
		return networkCfg, beaconCfg, chainspec.SepoliaChainID, nil
	case networkname.Gnosis:
		networkCfg, beaconCfg := GetConfigsByNetwork(chainspec.GnosisChainID)
		return networkCfg, beaconCfg, chainspec.GnosisChainID, nil
	case networkname.Chiado:
		networkCfg, beaconCfg := GetConfigsByNetwork(chainspec.ChiadoChainID)
		return networkCfg, beaconCfg, chainspec.ChiadoChainID, nil
	case networkname.Hoodi:
		networkCfg, beaconCfg := GetConfigsByNetwork(chainspec.HoodiChainID)
		return networkCfg, beaconCfg, chainspec.HoodiChainID, nil
	case networkname.Bloatnet:
		// Bloatnet shares mainnet's chain ID but has its own genesis and fork schedule.
		networkCfg, beaconCfg := GetConfigsByNetwork(chainspec.BloatnetNetworkID)
		return networkCfg, beaconCfg, chainspec.BloatnetNetworkID, nil
	default:
		return nil, nil, chainspec.MainnetChainID, errors.New("chain not found")
	}
}

func GetAllCheckpointSyncEndpoints(net NetworkType) []string {
	shuffle := func(urls []string) []string {
		if len(urls) <= 1 {
			return urls
		}
		retUrls := make([]string, len(urls))
		perm := mathrand.Perm(len(urls))
		for i, v := range perm {
			retUrls[v] = urls[i]
		}
		return retUrls
	}
	// shuffle the list of URLs to avoid always using the same one
	// order: custom URLs -> default URLs
	urls := []string{}
	urls = append(urls, shuffle(ConfigurableCheckpointsURLs)...)
	if len(ConfigurableCheckpointsURLs) > 0 {
		return urls
	}
	if checkpoints, ok := CheckpointSyncEndpoints[net]; ok {
		urls = append(urls, shuffle(checkpoints)...)
	}
	return urls
}

// Check if chain with a specific ID is supported or not
//
// note: the following code uses chainID constants because they are usually the same as the network ID,
// but the context of usage is they are checked against network ID. Shadowforks like bloatnet make
// this evident (same chainID as mainnet, but different network ID))
func EmbeddedSupported(networkId uint64) bool {
	return networkId == chainspec.MainnetChainID ||
		networkId == chainspec.SepoliaChainID ||
		networkId == chainspec.GnosisChainID ||
		networkId == chainspec.ChiadoChainID ||
		networkId == chainspec.HoodiChainID ||
		networkId == chainspec.BloatnetNetworkID
}

func SupportBackfilling(networkId uint64) bool {
	return EmbeddedSupported(networkId)
}
