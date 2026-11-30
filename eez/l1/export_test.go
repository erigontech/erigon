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
package l1

import (
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

// MapRPCError exposes mapError to the external tests.
var MapRPCError = mapError

// RegistrationReads exposes registrationReads to the external tests.
const RegistrationReads = registrationReads

// NewRemoteHeads returns a Remote that only reads the head events of
// backend, resubscribing after pause.
func NewRemoteHeads(backend remoteproto.ETHBACKENDClient, pause time.Duration) *Remote {
	return &Remote{backend: backend, logger: log.New(), headRetry: pause}
}

// SetGrace sets how long w's polls may fail before they log at error level.
func (w *Watcher) SetGrace(d time.Duration) { w.grace = d }
