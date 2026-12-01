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

package ucan

import "strings"

// RootCommand confers every command.
const RootCommand = "/"

// CommandCovers reports whether holding held is enough to do wanted.
//
// Commands are paths and authority only ever narrows along them, so a holder
// of /snapshot may advertise but an advertiser may not do everything under
// /snapshot. The match is by segment: holding /snapshot must not confer
// /snapshotting, which a plain string prefix would allow.
func CommandCovers(held, wanted string) bool {
	if held == wanted || held == RootCommand {
		return true
	}
	return strings.HasPrefix(wanted, held+"/")
}
