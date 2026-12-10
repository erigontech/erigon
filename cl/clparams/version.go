// Copyright 2024 The Erigon Authors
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

import "fmt"

type StateVersion uint8

const (
	Phase0Version    StateVersion = 0
	AltairVersion    StateVersion = 1
	BellatrixVersion StateVersion = 2
	CapellaVersion   StateVersion = 3
	DenebVersion     StateVersion = 4
	ElectraVersion   StateVersion = 5
	FuluVersion      StateVersion = 6
	GloasVersion     StateVersion = 7
	HezeVersion      StateVersion = 8
	EIP8483Version   StateVersion = 9
	PQVersion        StateVersion = 10

	HighestStateVersion            = PQVersion
	HighestImplementedStateVersion = HezeVersion
)

func (v StateVersion) IsHezeLineage() bool {
	return v == HezeVersion
}

func (v StateVersion) String() string {
	switch v {
	case Phase0Version:
		return "phase0"
	case AltairVersion:
		return "altair"
	case BellatrixVersion:
		return "bellatrix"
	case CapellaVersion:
		return "capella"
	case DenebVersion:
		return "deneb"
	case ElectraVersion:
		return "electra"
	case FuluVersion:
		return "fulu"
	case GloasVersion:
		return "gloas"
	case HezeVersion:
		return "heze"
	case EIP8483Version:
		return "eip8483"
	case PQVersion:
		return "pq"
	default:
		panic("unsupported fork version")
	}
}

func (v StateVersion) Before(other StateVersion) bool {
	return v < other
}

func (v StateVersion) After(other StateVersion) bool {
	return v > other
}

func (v StateVersion) Equal(other StateVersion) bool {
	return v == other
}

func (v StateVersion) BeforeOrEqual(other StateVersion) bool {
	return v <= other
}

func (v StateVersion) AfterOrEqual(other StateVersion) bool {
	return v >= other
}

// stringToClVersion converts the string to the current state version.
func StringToClVersion(s string) (StateVersion, error) {
	switch s {
	case "phase0":
		return Phase0Version, nil
	case "altair":
		return AltairVersion, nil
	case "bellatrix":
		return BellatrixVersion, nil
	case "capella":
		return CapellaVersion, nil
	case "deneb":
		return DenebVersion, nil
	case "electra":
		return ElectraVersion, nil
	case "fulu":
		return FuluVersion, nil
	case "gloas":
		return GloasVersion, nil
	case "heze":
		return HezeVersion, nil
	case "eip8483":
		return EIP8483Version, nil
	case "pq":
		return PQVersion, nil
	default:
		return 0, fmt.Errorf("unsupported fork version %s", s)
	}
}

func StringToImplementedClVersion(s string) (StateVersion, error) {
	version, err := StringToClVersion(s)
	if err != nil {
		return 0, err
	}
	if version > HighestImplementedStateVersion {
		return 0, fmt.Errorf("unsupported fork version %s", s)
	}
	return version, nil
}

func ClVersionToString(s StateVersion) string {
	return s.String()
}

func (v StateVersion) HasSyncCommittee() bool {
	return v >= AltairVersion
}

func (v StateVersion) HasLightClient() bool {
	return v >= AltairVersion
}
