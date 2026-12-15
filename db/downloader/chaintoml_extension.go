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

package downloader

import (
	"bytes"
	"fmt"
	"regexp"
	"time"

	"github.com/pelletier/go-toml/v2"
)

// ChainExtensionBaseName prefixes every extension document. It is deliberately
// not under chain.v2, which names the core manifest a consumer must understand
// to follow the chain.
const ChainExtensionBaseName = "chain.ext"

// namespacePattern is a namespace's shape. For a type that groups with
// nothing the namespace is the file-name token itself, and those contain
// hyphens (`transactions-to-block`). A dot is excluded because it separates
// the segments of the name the namespace sits in.
const namespacePattern = `[a-z0-9]+(?:-[a-z0-9]+)*`

// chainExtensionNameRE matches chain.ext.<namespace>.<enr-fp>.<genID>.toml.
var chainExtensionNameRE = regexp.MustCompile(
	`^chain\.ext\.(` + namespacePattern + `)\.([0-9a-f]{16})\.([0-9a-f]{16})\.toml$`)

// namespaceRE matches a namespace on its own.
var namespaceRE = regexp.MustCompile(`^` + namespacePattern + `$`)

// ExtensionTomlVersion is the only version this build writes or accepts.
const ExtensionTomlVersion = 1

// spec:Lookup.the_namespace_names_the_document
// spec:Lookup.two_namespaces_do_not_share_a_document
//
// ExtensionToml is one namespace's carriage. One document per namespace: a
// reader that knows one namespace is never handed another's schema to
// understand, and a reader that knows none still reads the core manifest.
type ExtensionToml struct {
	Version int `toml:"version"`

	// Namespace is the capability segment this document travels under. A grant
	// of /snapshot/advertise/<namespace> is authority over exactly this
	// document, and over every type in it.
	Namespace string `toml:"namespace"`

	// DerivedFrom is the namespace this one reads its data from. An extension
	// is an optimization, so it always reads something: a consumer needs it to
	// tell what else the files are worth having, and a holder needs it to tell
	// whether it could rebuild them.
	DerivedFrom string `toml:"derived_from"`

	// AvailableUntil is when this offer ends. Absent is the offer with no end,
	// which is what every holding was before a window could be expressed.
	AvailableUntil *time.Time `toml:"available_until,omitempty"`

	Files []ExtensionFileEntry `toml:"files,omitempty"`
}

// spec:Lookup.Window
// spec:Lookup.offerStands
// spec:Lookup.an_offer_without_a_window_never_lapses
// spec:Lookup.a_window_stands_exactly_until_its_deadline
//
// OfferStands reports whether this document's offer still stands. A lapsed
// window withdraws the offer and says nothing about whether the coordinates
// exist, so a read past it answers unreadable rather than absent.
func (d *ExtensionToml) OfferStands(now time.Time) bool {
	return d.AvailableUntil == nil || !now.After(*d.AvailableUntil)
}

// ChainExtensionFileName formats an extension document's filename:
// chain.ext.<namespace>.<enr-fp>.<genID>.toml. It refuses a namespace it could
// not read back, so the builder cannot emit a name its own parser rejects.
func ChainExtensionFileName(ns, enrFP, genID string) (string, error) {
	if !namespaceRE.MatchString(ns) {
		return "", fmt.Errorf("%q is not a namespace", ns)
	}
	name := fmt.Sprintf("%s.%s.%s.%s.toml", ChainExtensionBaseName, ns, enrFP, genID)
	if _, _, _, ok := ParseChainExtensionFileName(name); !ok {
		return "", fmt.Errorf("namespace %q, fingerprint %q or generation %q does not name a document", ns, enrFP, genID)
	}
	return name, nil
}

// ParseChainExtensionFileName extracts the namespace, ENR fingerprint and
// generation ID from an extension document's filename. ok=false for any other
// shape, including a core manifest.
func ParseChainExtensionFileName(name string) (ns, enrFP, genID string, ok bool) {
	m := chainExtensionNameRE.FindStringSubmatch(name)
	if m == nil {
		return "", "", "", false
	}
	return m[1], m[2], m[3], true
}

// ParseExtensionToml decodes an extension document. Strict, for the same
// reason the core manifest is: every document is ours, so a key we do not
// recognise is a producer we do not control or a version skew.
func ParseExtensionToml(data []byte) (*ExtensionToml, error) {
	var doc ExtensionToml
	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parsing extension document: %w", err)
	}
	if doc.Version != ExtensionTomlVersion {
		return nil, fmt.Errorf("extension document version %d is not %d", doc.Version, ExtensionTomlVersion)
	}
	if doc.Namespace == "" {
		return nil, fmt.Errorf("extension document names no namespace")
	}
	if doc.DerivedFrom == "" {
		return nil, fmt.Errorf("extension document %q says nothing about what it reads", doc.Namespace)
	}
	return &doc, nil
}
