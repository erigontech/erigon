# Composition

What a name confers on the object behind it.

The third spec class, beside the archival model and the file format. The
archival model says what a population of nodes owes each other; the format says
what bytes mean; this says what it means for a running thing to *be* a
component, and what follows when a name says one thing and the construction
says another.

## Registration confers nothing

A runtime object can be registered under a name, live in the directory the name
belongs to, and be named by a switch, while having been allocated by hand. None
of that gives it anything. An id, a cancellable context, a labelled logger, a
rule tracer, a place in the dependency order and a lifecycle state machine come
from being built by `node/app/component`, and from nowhere else.

The first instance to surface was the rule tracer. `--spec.trace` and
`SPEC_TRACE_COMPONENTS` name components, and the tracer is built inside
`NewComponent` — so while every provider was allocated bare, the switch
configured a tracer that nothing could reach, and a component reading it got
silence. Silence is indistinguishable from a component with nothing to report,
which is the shape worth watching for: not an error, an answer that is quietly
short.

## The fault is the disagreement, not either side of it

A name that promises faculties the object does not carry is wrong read either
way. So the rule states the invariant and leaves open which side moves: build
the object by the framework, or stop handing out the name. Both repairs remove
the disagreement, and the fault alone does not say which is right.

## An identity has to distinguish

Conferring the faculties is not enough if two members carry the same id. Every
answer is then addressed to both, and a question about one of them has two
answers, which is not an answer.

This one bites by default. `NewComponent` derives an unset id from the type
suffix, and in a codebase where each component's type is named `Provider` that
is the part they all have in common — so the default collides for every member
at once, and collides silently. The registry passes an explicit id for each
member instead.

## Lean

`spec/lean/Composition/Faculties.lean`.
