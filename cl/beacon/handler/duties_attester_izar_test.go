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

package handler

import (
	_ "embed"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
)

// A mainnet-preset Heze state at slot 320 with registered, unregistered and consolidating validators.
//
//go:embed test_data/izar_upgrade_pre.ssz_snappy
var izarDutiesHeadState []byte

// The epoch 11 duties of every validator, from the pyspec Heze state processed to epoch 11 and upgraded to Izar.
var izarForkEpochDuties = []attesterDutyResponse{
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f")), ValidatorIndex: 15, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 352},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010261026102610261026102610261026102610261026102610261026102610261026102610261026")), ValidatorIndex: 38, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 352},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010191019101910191019101910191019101910191019101910191019101910191019101910191019")), ValidatorIndex: 25, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 353},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010381038103810381038103810381038103810381038103810381038103810381038103810381038")), ValidatorIndex: 56, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 353},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010111011101110111011101110111011101110111011101110111011101110111011101110111011")), ValidatorIndex: 17, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 353},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010331033103310331033103310331033103310331033103310331033103310331033103310331033")), ValidatorIndex: 51, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 354},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c")), ValidatorIndex: 28, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 354},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010561056105610561056105610561056105610561056105610561056105610561056105610561056")), ValidatorIndex: 86, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 354},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010531053105310531053105310531053105310531053105310531053105310531053105310531053")), ValidatorIndex: 83, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 355},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b")), ValidatorIndex: 27, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 355},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b")), ValidatorIndex: 11, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 356},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010311031103110311031103110311031103110311031103110311031103110311031103110311031")), ValidatorIndex: 49, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 356},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c")), ValidatorIndex: 92, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 356},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a")), ValidatorIndex: 42, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 357},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010401040104010401040104010401040104010401040104010401040104010401040104010401040")), ValidatorIndex: 64, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 357},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010141014101410141014101410141014101410141014101410141014101410141014101410141014")), ValidatorIndex: 20, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 357},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010301030103010301030103010301030103010301030103010301030103010301030103010301030")), ValidatorIndex: 48, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 358},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a")), ValidatorIndex: 26, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 358},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010591059105910591059105910591059105910591059105910591059105910591059105910591059")), ValidatorIndex: 89, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 358},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b")), ValidatorIndex: 75, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 359},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c")), ValidatorIndex: 76, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 359},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c")), ValidatorIndex: 44, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 360},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010431043104310431043104310431043104310431043104310431043104310431043104310431043")), ValidatorIndex: 67, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 360},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010201020102010201020102010201020102010201020102010201020102010201020102010201020")), ValidatorIndex: 32, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 360},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f")), ValidatorIndex: 31, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 361},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103c103c103c103c103c103c103c103c103c103c103c103c103c103c103c103c103c103c103c103c")), ValidatorIndex: 60, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 361},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 361},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d")), ValidatorIndex: 29, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 362},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d")), ValidatorIndex: 61, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 362},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010251025102510251025102510251025102510251025102510251025102510251025102510251025")), ValidatorIndex: 37, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 363},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010391039103910391039103910391039103910391039103910391039103910391039103910391039")), ValidatorIndex: 57, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 363},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010101010101010101010101010101010101010101010101010101010101010101010101010101010")), ValidatorIndex: 16, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 363},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010461046104610461046104610461046104610461046104610461046104610461046104610461046")), ValidatorIndex: 70, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 364},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f")), ValidatorIndex: 79, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 364},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f")), ValidatorIndex: 63, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 364},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010321032103210321032103210321032103210321032103210321032103210321032103210321032")), ValidatorIndex: 50, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 365},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x00000000000000004d84ce458be514cd5bcdc1f1fe3b4e8c18d96f61355f80a5d3f1d4c915b8e5000000000000000000")), ValidatorIndex: 7, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 365},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010211021102110211021102110211021102110211021102110211021102110211021102110211021")), ValidatorIndex: 33, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 365},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a")), ValidatorIndex: 58, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 366},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010001000100010001000100010001000100010001000100010001000100010001000100010001000")), ValidatorIndex: 0, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 366},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010361036103610361036103610361036103610361036103610361036103610361036103610361036")), ValidatorIndex: 54, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 367},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010371037103710371037103710371037103710371037103710371037103710371037103710371037")), ValidatorIndex: 55, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 367},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010471047104710471047104710471047104710471047104710471047104710471047104710471047")), ValidatorIndex: 71, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 367},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010551055105510551055105510551055105510551055105510551055105510551055105510551055")), ValidatorIndex: 85, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 368},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f")), ValidatorIndex: 95, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 368},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010221022102210221022102210221022102210221022102210221022102210221022102210221022")), ValidatorIndex: 34, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 368},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e")), ValidatorIndex: 78, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 369},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010231023102310231023102310231023102310231023102310231023102310231023102310231023")), ValidatorIndex: 35, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 369},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010241024102410241024102410241024102410241024102410241024102410241024102410241024")), ValidatorIndex: 36, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 370},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010581058105810581058105810581058105810581058105810581058105810581058105810581058")), ValidatorIndex: 88, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 370},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010501050105010501050105010501050105010501050105010501050105010501050105010501050")), ValidatorIndex: 80, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 370},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010151015101510151015101510151015101510151015101510151015101510151015101510151015")), ValidatorIndex: 21, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 371},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d")), ValidatorIndex: 93, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 371},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b")), ValidatorIndex: 43, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 371},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a")), ValidatorIndex: 90, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 372},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010341034103410341034103410341034103410341034103410341034103410341034103410341034")), ValidatorIndex: 52, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 372},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010161016101610161016101610161016101610161016101610161016101610161016101610161016")), ValidatorIndex: 22, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 372},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010571057105710571057105710571057105710571057105710571057105710571057105710571057")), ValidatorIndex: 87, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 373},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a")), ValidatorIndex: 74, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 373},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010441044104410441044104410441044104410441044104410441044104410441044104410441044")), ValidatorIndex: 68, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 374},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e")), ValidatorIndex: 46, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 374},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010511051105110511051105110511051105110511051105110511051105110511051105110511051")), ValidatorIndex: 81, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 374},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010121012101210121012101210121012101210121012101210121012101210121012101210121012")), ValidatorIndex: 18, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 375},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e")), ValidatorIndex: 94, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 375},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f")), ValidatorIndex: 47, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 375},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010131013101310131013101310131013101310131013101310131013101310131013101310131013")), ValidatorIndex: 19, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 376},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010271027102710271027102710271027102710271027102710271027102710271027102710271027")), ValidatorIndex: 39, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 376},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010411041104110411041104110411041104110411041104110411041104110411041104110411041")), ValidatorIndex: 65, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 377},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c")), ValidatorIndex: 12, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 377},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e")), ValidatorIndex: 62, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 377},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b")), ValidatorIndex: 91, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 378},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b")), ValidatorIndex: 59, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 378},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010491049104910491049104910491049104910491049104910491049104910491049104910491049")), ValidatorIndex: 73, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 378},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010521052105210521052105210521052105210521052105210521052105210521052105210521052")), ValidatorIndex: 82, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 379},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010351035103510351035103510351035103510351035103510351035103510351035103510351035")), ValidatorIndex: 53, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 379},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010171017101710171017101710171017101710171017101710171017101710171017101710171017")), ValidatorIndex: 23, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 379},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010481048104810481048104810481048104810481048104810481048104810481048104810481048")), ValidatorIndex: 72, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 380},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010291029102910291029102910291029102910291029102910291029102910291029102910291029")), ValidatorIndex: 41, CommitteeIndex: 0, CommitteeLength: 2, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 380},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010541054105410541054105410541054105410541054105410541054105410541054105410541054")), ValidatorIndex: 84, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 381},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010421042104210421042104210421042104210421042104210421042104210421042104210421042")), ValidatorIndex: 66, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 381},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e")), ValidatorIndex: 30, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 381},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010181018101810181018101810181018101810181018101810181018101810181018101810181018")), ValidatorIndex: 24, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 382},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010281028102810281028102810281028102810281028102810281028102810281028102810281028")), ValidatorIndex: 40, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 382},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d")), ValidatorIndex: 45, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 382},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d")), ValidatorIndex: 77, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 0, CommitteesAtSlot: 1, Slot: 383},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010011001100110011001100110011001100110011001100110011001100110011001100110011001")), ValidatorIndex: 1, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 1, CommitteesAtSlot: 1, Slot: 383},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010451045104510451045104510451045104510451045104510451045104510451045104510451045")), ValidatorIndex: 69, CommitteeIndex: 0, CommitteeLength: 3, ValidatorCommitteeIndex: 2, CommitteesAtSlot: 1, Slot: 383},
}

// The proposers of epoch 11 from the pyspec lookahead after the upgrade: index, slot and key.
var izarForkEpochProposers = []proposerDuties{
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010361036103610361036103610361036103610361036103610361036103610361036103610361036")), ValidatorIndex: 54, Slot: 352},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 353},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010191019101910191019101910191019101910191019101910191019101910191019101910191019")), ValidatorIndex: 25, Slot: 354},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 355},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 356},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010121012101210121012101210121012101210121012101210121012101210121012101210121012")), ValidatorIndex: 18, Slot: 357},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010431043104310431043104310431043104310431043104310431043104310431043104310431043")), ValidatorIndex: 67, Slot: 358},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010351035103510351035103510351035103510351035103510351035103510351035103510351035")), ValidatorIndex: 53, Slot: 359},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 360},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010201020102010201020102010201020102010201020102010201020102010201020102010201020")), ValidatorIndex: 32, Slot: 361},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 362},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010481048104810481048104810481048104810481048104810481048104810481048104810481048")), ValidatorIndex: 72, Slot: 363},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 364},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 365},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b")), ValidatorIndex: 91, Slot: 366},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f")), ValidatorIndex: 15, Slot: 367},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010011001100110011001100110011001100110011001100110011001100110011001100110011001")), ValidatorIndex: 1, Slot: 368},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 369},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010191019101910191019101910191019101910191019101910191019101910191019101910191019")), ValidatorIndex: 25, Slot: 370},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b")), ValidatorIndex: 91, Slot: 371},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 372},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 373},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d")), ValidatorIndex: 93, Slot: 374},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010151015101510151015101510151015101510151015101510151015101510151015101510151015")), ValidatorIndex: 21, Slot: 375},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010241024102410241024102410241024102410241024102410241024102410241024102410241024")), ValidatorIndex: 36, Slot: 376},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 377},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e")), ValidatorIndex: 94, Slot: 378},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 379},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 380},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b")), ValidatorIndex: 11, Slot: 381},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 382},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b")), ValidatorIndex: 59, Slot: 383},
}

const izarDutiesEpoch = 11

// newIzarDutiesFixture serves a head in epoch 10, the epoch before the Izar fork.
func newIzarDutiesFixture(t *testing.T) (*attesterDutiesFixture, *state.CachingBeaconState) {
	_, _, _, _, _, handler, _, syncedValue, _, _ := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), true)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0
	cfg.HezeForkEpoch, cfg.IzarForkEpoch = 4, izarDutiesEpoch
	cfg.InitializeForkSchedule()
	head := state.New(&cfg)
	require.NoError(t, utils.DecodeSSZSnappy(head, izarDutiesHeadState, int(clparams.HezeVersion)))
	f := newAttesterDutiesFixtureForState(t, handler, syncedValue, &cfg, head)
	require.Equal(t, uint64(izarDutiesEpoch-1), state.Epoch(head))
	setDutiesClockEpoch(f.h, izarDutiesEpoch)
	return f, head
}

func TestGetProposerDutiesAtIzarForkEpochUseTheUpgradedState(t *testing.T) {
	f, _ := newIzarDutiesFixture(t)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/validator/duties/proposer/"+strconv.Itoa(izarDutiesEpoch), nil)
	recorder := httptest.NewRecorder()
	f.h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var response struct {
		Data []proposerDuties `json:"data"`
	}
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.Equal(t, izarForkEpochProposers, response.Data)
}

func TestGetAttesterDutiesAtIzarForkEpochUseTheUpgradedState(t *testing.T) {
	f, head := newIzarDutiesFixture(t)
	const epoch = izarDutiesEpoch

	body := make([]string, head.ValidatorLength())
	for i := range body {
		body[i] = `"` + strconv.Itoa(i) + `"`
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/attester/"+strconv.Itoa(epoch), strings.NewReader("["+strings.Join(body, ",")+"]"))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	f.h.mux.ServeHTTP(recorder, req)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var response struct {
		Data []attesterDutyResponse `json:"data"`
	}
	require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
	require.ElementsMatch(t, izarForkEpochDuties, response.Data)
}

// countingNextEpochStates counts the states that get_head_state stores.
type countingNextEpochStates struct {
	synced_data.NextEpochStates
	sets atomic.Int32
}

func (c *countingNextEpochStates) SetNextEpochState(parentRoot common.Hash, s *state.CachingBeaconState) bool {
	c.sets.Add(1)
	return c.NextEpochStates.SetNextEpochState(parentRoot, s)
}

func TestGetAttesterDutiesAfterTheIzarForkEpochStartFromTheUpgradedState(t *testing.T) {
	f, head := newIzarDutiesFixture(t)
	states := &countingNextEpochStates{NextEpochStates: f.graph}
	f.manager.SetNextEpochStates(states)
	const epoch = izarDutiesEpoch + 1

	expectedState, err := head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(expectedState, epoch*f.h.beaconChainCfg.SlotsPerEpoch))
	var expected []attesterDutyResponse
	committeesAtSlot := expectedState.CommitteeCount(epoch)
	for slot := epoch * f.h.beaconChainCfg.SlotsPerEpoch; slot < (epoch+1)*f.h.beaconChainCfg.SlotsPerEpoch; slot++ {
		for committeeIndex := range committeesAtSlot {
			committee, err := expectedState.GetBeaconCommitee(slot, committeeIndex)
			require.NoError(t, err)
			for position, index := range committee {
				pubkey, err := expectedState.ValidatorPublicKey(int(index))
				require.NoError(t, err)
				expected = append(expected, attesterDutyResponse{
					Pubkey: validatorPubkey(pubkey), ValidatorIndex: uint64(index), CommitteeIndex: committeeIndex,
					CommitteeLength: uint64(len(committee)), ValidatorCommitteeIndex: uint64(position),
					CommitteesAtSlot: committeesAtSlot, Slot: slot,
				})
			}
		}
	}

	body := make([]string, head.ValidatorLength())
	for i := range body {
		body[i] = `"` + strconv.Itoa(i) + `"`
	}
	for range 2 {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/attester/"+strconv.Itoa(epoch), strings.NewReader("["+strings.Join(body, ",")+"]"))
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		f.h.mux.ServeHTTP(recorder, req)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var response struct {
			Data []attesterDutyResponse `json:"data"`
		}
		require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
		require.ElementsMatch(t, expected, response.Data)
	}
	require.Equal(t, int32(1), states.sets.Load())
}

// The block root of the Heze head at slot 320, from pyspec. block_roots[319] of the fixture is zero.
var izarDutiesHeadRoot = common.HexToHash("0x40b39f60fdd113bfbb1235552daeabe26406c61fd91ee9a989085d397b6ec54d")

func TestDutiesDependentRootAtIzarForkEpochIsTheLastBlockBeforeTheFork(t *testing.T) {
	f, _ := newIzarDutiesFixture(t)
	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodPost, "/eth/v1/validator/duties/attester/", `["0"]`},
		{http.MethodGet, "/eth/v1/validator/duties/proposer/", ""},
		{http.MethodGet, "/eth/v2/validator/duties/proposer/", ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path+strconv.Itoa(izarDutiesEpoch), strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			f.h.mux.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			var response struct {
				DependentRoot common.Hash `json:"dependent_root"`
			}
			require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
			require.Equal(t, izarDutiesHeadRoot, response.DependentRoot)
		})
	}
}

// headSwitchingSyncedData publishes another head before the first ViewHeadStateForEpoch, like a head update that
// lands between two head reads of a handler.
type headSwitchingSyncedData struct {
	synced_data.SyncedData
	switchHead sync.Once
	publish    func()
}

func (h *headSwitchingSyncedData) ViewHeadStateForEpoch(epoch uint64, fn synced_data.ViewHeadStateWithIdentityFn) error {
	h.switchHead.Do(h.publish)
	return h.SyncedData.ViewHeadStateForEpoch(epoch, fn)
}

func TestDutiesDependentRootAtIzarForkEpochComesFromTheHeadOfTheDuties(t *testing.T) {
	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodPost, "/eth/v1/validator/duties/attester/", `["0"]`},
		{http.MethodGet, "/eth/v1/validator/duties/proposer/", ""},
		{http.MethodGet, "/eth/v2/validator/duties/proposer/", ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			f, head := newIzarDutiesFixture(t)
			newHead, err := head.Copy()
			require.NoError(t, err)
			newHeadRoot := common.Hash{0x99}
			f.h.syncedData = &headSwitchingSyncedData{SyncedData: f.h.syncedData, publish: func() {
				require.NoError(t, f.manager.OnHeadStateWithBlockRoot(newHead, newHeadRoot))
			}}

			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path+strconv.Itoa(izarDutiesEpoch), strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			f.h.mux.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			var response struct {
				DependentRoot common.Hash `json:"dependent_root"`
			}
			require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
			require.Equal(t, newHeadRoot, response.DependentRoot)
		})
	}
}

// The PTC duties of epoch 11 for every validator, from the pyspec Heze state processed to epoch 11 and upgraded to
// Izar. The upgrade draws the window of the fork epoch again, so it differs from the window of the Heze state.
var izarForkEpochPtcDuties = []ptcDutyResponse{
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010261026102610261026102610261026102610261026102610261026102610261026102610261026")), ValidatorIndex: 38, Slot: 352},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f100f")), ValidatorIndex: 15, Slot: 352},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010111011101110111011101110111011101110111011101110111011101110111011101110111011")), ValidatorIndex: 17, Slot: 353},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010381038103810381038103810381038103810381038103810381038103810381038103810381038")), ValidatorIndex: 56, Slot: 353},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010191019101910191019101910191019101910191019101910191019101910191019101910191019")), ValidatorIndex: 25, Slot: 353},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010331033103310331033103310331033103310331033103310331033103310331033103310331033")), ValidatorIndex: 51, Slot: 354},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c101c")), ValidatorIndex: 28, Slot: 354},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010561056105610561056105610561056105610561056105610561056105610561056105610561056")), ValidatorIndex: 86, Slot: 354},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b101b")), ValidatorIndex: 27, Slot: 355},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010531053105310531053105310531053105310531053105310531053105310531053105310531053")), ValidatorIndex: 83, Slot: 355},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b100b")), ValidatorIndex: 11, Slot: 356},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010311031103110311031103110311031103110311031103110311031103110311031103110311031")), ValidatorIndex: 49, Slot: 356},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c105c")), ValidatorIndex: 92, Slot: 356},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a102a")), ValidatorIndex: 42, Slot: 357},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010401040104010401040104010401040104010401040104010401040104010401040104010401040")), ValidatorIndex: 64, Slot: 357},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010141014101410141014101410141014101410141014101410141014101410141014101410141014")), ValidatorIndex: 20, Slot: 357},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010301030103010301030103010301030103010301030103010301030103010301030103010301030")), ValidatorIndex: 48, Slot: 358},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010591059105910591059105910591059105910591059105910591059105910591059105910591059")), ValidatorIndex: 89, Slot: 358},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a101a")), ValidatorIndex: 26, Slot: 358},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b104b")), ValidatorIndex: 75, Slot: 359},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c104c")), ValidatorIndex: 76, Slot: 359},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010201020102010201020102010201020102010201020102010201020102010201020102010201020")), ValidatorIndex: 32, Slot: 360},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010431043104310431043104310431043104310431043104310431043104310431043104310431043")), ValidatorIndex: 67, Slot: 360},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c102c")), ValidatorIndex: 44, Slot: 360},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f101f")), ValidatorIndex: 31, Slot: 361},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010091009100910091009100910091009100910091009100910091009100910091009100910091009")), ValidatorIndex: 9, Slot: 361},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d103d")), ValidatorIndex: 61, Slot: 362},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d101d")), ValidatorIndex: 29, Slot: 362},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010251025102510251025102510251025102510251025102510251025102510251025102510251025")), ValidatorIndex: 37, Slot: 363},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010391039103910391039103910391039103910391039103910391039103910391039103910391039")), ValidatorIndex: 57, Slot: 363},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010101010101010101010101010101010101010101010101010101010101010101010101010101010")), ValidatorIndex: 16, Slot: 363},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f104f")), ValidatorIndex: 79, Slot: 364},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f103f")), ValidatorIndex: 63, Slot: 364},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010461046104610461046104610461046104610461046104610461046104610461046104610461046")), ValidatorIndex: 70, Slot: 364},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010211021102110211021102110211021102110211021102110211021102110211021102110211021")), ValidatorIndex: 33, Slot: 365},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x00000000000000004d84ce458be514cd5bcdc1f1fe3b4e8c18d96f61355f80a5d3f1d4c915b8e5000000000000000000")), ValidatorIndex: 7, Slot: 365},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010321032103210321032103210321032103210321032103210321032103210321032103210321032")), ValidatorIndex: 50, Slot: 365},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a103a")), ValidatorIndex: 58, Slot: 366},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010001000100010001000100010001000100010001000100010001000100010001000100010001000")), ValidatorIndex: 0, Slot: 366},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010471047104710471047104710471047104710471047104710471047104710471047104710471047")), ValidatorIndex: 71, Slot: 367},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010361036103610361036103610361036103610361036103610361036103610361036103610361036")), ValidatorIndex: 54, Slot: 367},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010371037103710371037103710371037103710371037103710371037103710371037103710371037")), ValidatorIndex: 55, Slot: 367},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010551055105510551055105510551055105510551055105510551055105510551055105510551055")), ValidatorIndex: 85, Slot: 368},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010221022102210221022102210221022102210221022102210221022102210221022102210221022")), ValidatorIndex: 34, Slot: 368},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f105f")), ValidatorIndex: 95, Slot: 368},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010231023102310231023102310231023102310231023102310231023102310231023102310231023")), ValidatorIndex: 35, Slot: 369},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e104e")), ValidatorIndex: 78, Slot: 369},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010581058105810581058105810581058105810581058105810581058105810581058105810581058")), ValidatorIndex: 88, Slot: 370},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010501050105010501050105010501050105010501050105010501050105010501050105010501050")), ValidatorIndex: 80, Slot: 370},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010241024102410241024102410241024102410241024102410241024102410241024102410241024")), ValidatorIndex: 36, Slot: 370},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b102b")), ValidatorIndex: 43, Slot: 371},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d105d")), ValidatorIndex: 93, Slot: 371},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010151015101510151015101510151015101510151015101510151015101510151015101510151015")), ValidatorIndex: 21, Slot: 371},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a105a")), ValidatorIndex: 90, Slot: 372},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010161016101610161016101610161016101610161016101610161016101610161016101610161016")), ValidatorIndex: 22, Slot: 372},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010341034103410341034103410341034103410341034103410341034103410341034103410341034")), ValidatorIndex: 52, Slot: 372},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010571057105710571057105710571057105710571057105710571057105710571057105710571057")), ValidatorIndex: 87, Slot: 373},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a104a")), ValidatorIndex: 74, Slot: 373},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010511051105110511051105110511051105110511051105110511051105110511051105110511051")), ValidatorIndex: 81, Slot: 374},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e102e")), ValidatorIndex: 46, Slot: 374},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010441044104410441044104410441044104410441044104410441044104410441044104410441044")), ValidatorIndex: 68, Slot: 374},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f102f")), ValidatorIndex: 47, Slot: 375},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e105e")), ValidatorIndex: 94, Slot: 375},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010121012101210121012101210121012101210121012101210121012101210121012101210121012")), ValidatorIndex: 18, Slot: 375},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010131013101310131013101310131013101310131013101310131013101310131013101310131013")), ValidatorIndex: 19, Slot: 376},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010271027102710271027102710271027102710271027102710271027102710271027102710271027")), ValidatorIndex: 39, Slot: 376},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e103e")), ValidatorIndex: 62, Slot: 377},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c100c")), ValidatorIndex: 12, Slot: 377},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010411041104110411041104110411041104110411041104110411041104110411041104110411041")), ValidatorIndex: 65, Slot: 377},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010491049104910491049104910491049104910491049104910491049104910491049104910491049")), ValidatorIndex: 73, Slot: 378},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b103b")), ValidatorIndex: 59, Slot: 378},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b105b")), ValidatorIndex: 91, Slot: 378},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010521052105210521052105210521052105210521052105210521052105210521052105210521052")), ValidatorIndex: 82, Slot: 379},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010351035103510351035103510351035103510351035103510351035103510351035103510351035")), ValidatorIndex: 53, Slot: 379},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010171017101710171017101710171017101710171017101710171017101710171017101710171017")), ValidatorIndex: 23, Slot: 379},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010291029102910291029102910291029102910291029102910291029102910291029102910291029")), ValidatorIndex: 41, Slot: 380},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010481048104810481048104810481048104810481048104810481048104810481048104810481048")), ValidatorIndex: 72, Slot: 380},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e101e")), ValidatorIndex: 30, Slot: 381},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010421042104210421042104210421042104210421042104210421042104210421042104210421042")), ValidatorIndex: 66, Slot: 381},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010541054105410541054105410541054105410541054105410541054105410541054105410541054")), ValidatorIndex: 84, Slot: 381},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010181018101810181018101810181018101810181018101810181018101810181018101810181018")), ValidatorIndex: 24, Slot: 382},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d102d")), ValidatorIndex: 45, Slot: 382},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010281028102810281028102810281028102810281028102810281028102810281028102810281028")), ValidatorIndex: 40, Slot: 382},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010011001100110011001100110011001100110011001100110011001100110011001100110011001")), ValidatorIndex: 1, Slot: 383},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x000000000000000010451045104510451045104510451045104510451045104510451045104510451045104510451045")), ValidatorIndex: 69, Slot: 383},
	{Pubkey: validatorPubkey(hexutil.MustDecode("0x0000000000000000104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d104d")), ValidatorIndex: 77, Slot: 383},
}

func TestGetPtcDutiesAtIzarForkEpochUseTheUpgradedState(t *testing.T) {
	for _, clockEpoch := range []uint64{izarDutiesEpoch - 1, izarDutiesEpoch} {
		t.Run(strconv.FormatUint(clockEpoch, 10), func(t *testing.T) {
			f, head := newIzarDutiesFixture(t)
			setDutiesClockEpoch(f.h, clockEpoch)

			body := make([]string, head.ValidatorLength())
			for i := range body {
				body[i] = `"` + strconv.Itoa(i) + `"`
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/eth/v1/validator/duties/ptc/"+strconv.Itoa(izarDutiesEpoch), strings.NewReader("["+strings.Join(body, ",")+"]"))
			req.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			f.h.mux.ServeHTTP(recorder, req)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

			var response struct {
				Data          []ptcDutyResponse `json:"data"`
				DependentRoot common.Hash       `json:"dependent_root"`
			}
			require.NoError(t, json.NewDecoder(recorder.Body).Decode(&response))
			require.Equal(t, izarForkEpochPtcDuties, response.Data)
			require.Equal(t, izarDutiesHeadRoot, response.DependentRoot)
		})
	}
}
