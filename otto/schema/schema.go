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

// Package schema declares the Arrow streams maps read. It imports no erigon package, so that a map
// built on it links none.
package schema

import "github.com/apache/arrow-go/v18/arrow"

var (
	hash    = &arrow.FixedSizeBinaryType{ByteWidth: 32}
	address = &arrow.FixedSizeBinaryType{ByteWidth: 20}
	u256    = &arrow.FixedSizeBinaryType{ByteWidth: 32} // big-endian: no Arrow number type holds 2^256-1

	logType = arrow.StructOf(
		arrow.Field{Name: "index", Type: arrow.PrimitiveTypes.Uint32},
		arrow.Field{Name: "address", Type: address},
		arrow.Field{Name: "topics", Type: arrow.ListOf(hash)},
		arrow.Field{Name: "data", Type: arrow.BinaryTypes.Binary},
	)
	txType = arrow.StructOf(
		arrow.Field{Name: "hash", Type: hash},
		arrow.Field{Name: "index", Type: arrow.PrimitiveTypes.Uint32},
		arrow.Field{Name: "type", Type: arrow.PrimitiveTypes.Uint8},
		arrow.Field{Name: "from", Type: address},
		arrow.Field{Name: "to", Type: address, Nullable: true},
		arrow.Field{Name: "value", Type: u256},
		arrow.Field{Name: "input", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "gas_limit", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "max_fee_per_gas", Type: u256},
		arrow.Field{Name: "max_priority_fee_per_gas", Type: u256},
		arrow.Field{Name: "status", Type: arrow.PrimitiveTypes.Uint8},
		arrow.Field{Name: "gas_used", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "cumulative_gas_used", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "blob_gas_used", Type: arrow.PrimitiveTypes.Uint64},
		arrow.Field{Name: "contract_address", Type: address, Nullable: true},
		arrow.Field{Name: "logs", Type: arrow.ListOf(logType)},
	)
)

// Bundle is one row per block, its transactions with their receipts nested in it.
var Bundle = arrow.NewSchema([]arrow.Field{
	{Name: "number", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "hash", Type: hash},
	{Name: "parent_hash", Type: hash},
	{Name: "timestamp", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "gas_limit", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "gas_used", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "base_fee_per_gas", Type: u256, Nullable: true},
	{Name: "miner", Type: address},
	{Name: "transactions", Type: arrow.ListOf(txType)},
}, &bundleMetadata)

var bundleMetadata = arrow.NewMetadata([]string{"otto.bundle.version"}, []string{"1"})
