Written for: the varsig maintainers (ChainAgnostic / ucan-wg), as an upstream
issue. Not for internal readers — the context it gives is deliberately
self-contained.

---

# Request: a composite (PQ-hybrid) construction in the varsig algorithm registry

## What is missing

Varsig v1 names one algorithm per header. A PQ-hybrid signature — a classical
signature and a post-quantum signature over the same payload, both required —
has no form in the registry, so there is no interoperable way to say "this is
ECDSA/secp256k1 **and** ML-DSA-44, and a verifier must check both".

The adjacent registries have settled on one identifier per combination:
[composite ML-DSA for X.509](https://lamps-wg.github.io/draft-composite-sigs/draft-ietf-lamps-pq-composite-sigs.html)
registers an algorithm identifier per pairing rather than composing two
existing ones at the structural level. Varsig has no equivalent.

## Why it matters for varsig specifically

Hybrids are the migration path most deployments will take, because they are the
only option that stays secure if either half is broken. Without a registered
construction, every implementation invents its own tag, and a UCAN envelope's
`h` field stops being decodable by anyone who did not write the signer. That is
the property varsig exists to provide.

## What we are asking for

A construction, not a single code — a rule for identifying composites, so the
pairings people actually deploy can be allocated without a separate debate
each time. Concretely, for each registered composite:

1. **One discriminant** standing for the pair, as the single algorithm segment,
   consistent with how ML-DSA-44 (no sub-codes) is already encoded.
2. **A defined component order** on the wire. A verifier splitting a
   concatenated signature needs to know which half is which without
   out-of-band knowledge.
3. **Per-component lengths fixed by the discriminant**, so the split is
   computable from the header alone. Both of our halves are
   fixed-length (64 + 2420 bytes for secp256k1 + ML-DSA-44), and we would
   expect that to be the general case for the pairings worth registering.
4. **"Both required" stated normatively.** A hybrid where a verifier may accept
   one half is not a hybrid, and leaving it implicit invites exactly that.

The first pairing we need is **ECDSA/secp256k1 + ML-DSA-44**, signatures
concatenated classical-first, over SHA2-256, DAG-CBOR payload.

## What we are doing meanwhile

Using `0x300001` as the algorithm discriminant: a value from
[multicodec's private-use range](https://github.com/multiformats/multicodec)
`0x300000`–`0x3FFFFF`, which the specification will never assign meaning to. We
chose that range rather than an unallocated low value precisely so the
placeholder cannot collide with anything the registry later hands out, and we
will replace it with a registered discriminant when there is one.

## Context

Erigon (an Ethereum execution client) uses UCAN delegations to authorise which
publishers may speak for a chain's snapshot set. The authority chain is
content-addressed and long-lived, which is why the hybrid matters more than the
grants: a grant expires, but the identity log it chains to does not, so
breaking the classical signature retroactively forks the log under the same
identifier.
