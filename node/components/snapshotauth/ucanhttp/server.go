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
package ucanhttp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

const (
	HeaderProofs      = "ucans"
	HeaderLogs        = "ucan-logs"
	HeaderCacheExpiry = "ucan-cache-expiry"
)

// Authorized is an invocation a server accepted, with the chain that proved it.
type Authorized struct {
	Invocation *ucan.Invocation
	Chain      []*ucan.Delegation
	Raw        []byte
}

// Server gates handlers on UCAN invocations addressed to Self.
type Server struct {
	Self string
	// Resolve answers for identities the server knows without being told, such
	// as its trust roots.
	Resolve snapshotauth.LogResolver
	// Permit decides whether authority rooted where this invocation's is may
	// use the route.
	Permit      func(*Authorized) bool
	Revoked     *snapshotauth.RevocationStore
	MaxLifetime time.Duration
	Cache       *Cache
	Now         func() time.Time
}

// Require admits a request only if it carries an invocation of command that
// the server accepts.
func (s *Server) Require(command string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := s.Now()
		raw, err := bearer(r)
		if err != nil {
			unauthorized(w, err)
			return
		}
		proofs, err := requestProofs(r)
		if err != nil {
			unauthorized(w, err)
			return
		}
		logs, err := requestLogs(r)
		if err != nil {
			unauthorized(w, err)
			return
		}
		lookup := func(cid string) ([]byte, bool) {
			if p, ok := proofs[cid]; ok {
				return p, true
			}
			return s.Cache.proof(cid, now)
		}
		inv, chain, err := snapshotauth.VerifyInvocation(raw, lookup, snapshotauth.InvocationClaim{
			Audience: s.Self, Command: command, At: now, MaxLifetime: s.MaxLifetime,
		}, s.resolver(logs, now), s.Revoked)
		var missing *snapshotauth.MissingProofsError
		switch {
		case errors.As(err, &missing):
			// The bearer spec has the proofs sent alongside count as held, so
			// that a retry sends only what is listed. The invocation's
			// signature has been checked, so they are held under its issuer.
			issuer := mustIssuer(raw)
			expires := s.Cache.keep(issuer, proofs, nil, now)
			w.Header().Set(HeaderCacheExpiry, strconv.FormatInt(expires.Unix(), 10))
			writeJSON(w, http.StatusNotExtended, map[string][]string{"prf": missing.CIDs})
			return
		case errors.Is(err, snapshotauth.ErrInsufficientAuthority):
			writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
			return
		case err != nil:
			unauthorized(w, err)
			return
		}
		a := &Authorized{Invocation: inv, Chain: chain, Raw: raw}
		if !s.Permit(a) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": fmt.Sprintf("authority rooted at %s is not accepted here", inv.Subject)})
			return
		}
		expires := s.Cache.keep(inv.Issuer, proofs, logsOnChain(logs, a), now)
		w.Header().Set(HeaderCacheExpiry, strconv.FormatInt(expires.Unix(), 10))
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, a)))
	})
}

func FromContext(ctx context.Context) (*Authorized, bool) {
	a, ok := ctx.Value(ctxKey{}).(*Authorized)
	return a, ok
}

type ctxKey struct{}

// resolver answers with the longest log known for an identity, whoever
// supplied it, so a caller cannot hide a rotation by sending an older log.
func (s *Server) resolver(carried map[string][]map[string]any, now time.Time) snapshotauth.LogResolver {
	return func(id string) ([]map[string]any, error) {
		best := carried[id]
		if held := s.Cache.log(id, now); len(held) > len(best) {
			best = held
		}
		if s.Resolve != nil {
			if known, err := s.Resolve(id); err == nil && len(known) > len(best) {
				best = known
			}
		}
		if best == nil {
			return nil, fmt.Errorf("resolve %s: no log known or sent", id)
		}
		return best, nil
	}
}

func logsOnChain(logs map[string][]map[string]any, a *Authorized) map[string][]map[string]any {
	kept := map[string][]map[string]any{}
	add := func(did string) {
		if id, ok := scid.ParseDID(did); ok && logs[id] != nil {
			kept[id] = logs[id]
		}
	}
	add(a.Invocation.Issuer)
	for _, d := range a.Chain {
		add(d.Issuer)
		add(d.Audience)
	}
	return kept
}

func bearer(r *http.Request) ([]byte, error) {
	h := r.Header.Get("Authorization")
	if h == "" {
		return nil, errors.New("no Authorization header")
	}
	token, ok := strings.CutPrefix(h, "Bearer ")
	if !ok {
		return nil, errors.New("the Authorization scheme is not Bearer")
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(token))
	if err != nil {
		return nil, fmt.Errorf("bearer: %w", err)
	}
	return raw, nil
}

// requestProofs keys the proofs sent by CIDs the server computes itself, so a
// token can never be filed under a CID that is not its own.
func requestProofs(r *http.Request) (map[string][]byte, error) {
	values := r.Header.Values(HeaderProofs)
	if len(values) > 1 {
		return nil, fmt.Errorf("more than one %s header", HeaderProofs)
	}
	proofs := map[string][]byte{}
	if len(values) == 0 {
		return proofs, nil
	}
	tokens, err := DecodeContainer(values[0])
	if err != nil {
		return nil, err
	}
	for _, t := range tokens {
		cid, err := ucan.CID(t)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", HeaderProofs, err)
		}
		proofs[cid] = t
	}
	return proofs, nil
}

func requestLogs(r *http.Request) (map[string][]map[string]any, error) {
	logs := map[string][]map[string]any{}
	for _, v := range r.Header.Values(HeaderLogs) {
		for item := range strings.SplitSeq(v, ",") {
			raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(item))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", HeaderLogs, err)
			}
			entries, err := scid.ParseLog(raw)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", HeaderLogs, err)
			}
			state, err := scid.VerifyLog(entries)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", HeaderLogs, err)
			}
			logs[state.SCID] = entries
		}
	}
	return logs, nil
}

// Attach sets the headers a client sends: the invocation as the bearer, and
// whatever proofs and logs the server may not hold yet.
func Attach(r *http.Request, invocation []byte, proofs, logs [][]byte) error {
	r.Header.Set("Authorization", "Bearer "+base64.RawURLEncoding.EncodeToString(invocation))
	if len(proofs) > 0 {
		c, err := EncodeContainer(proofs)
		if err != nil {
			return err
		}
		r.Header.Set(HeaderProofs, c)
	}
	if len(logs) > 0 {
		items := make([]string, len(logs))
		for i, l := range logs {
			items[i] = base64.RawURLEncoding.EncodeToString(l)
		}
		r.Header.Set(HeaderLogs, strings.Join(items, ","))
	}
	return nil
}

func mustIssuer(raw []byte) string {
	inv, err := ucan.DecodeInvocation(raw)
	if err != nil {
		return ""
	}
	return inv.Issuer
}

func unauthorized(w http.ResponseWriter, err error) {
	w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		return
	}
}
