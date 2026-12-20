# The component framework has no production caller

Sequenced to be picked up **while a soak is running**, not ahead of the
commitment blocker.

## The finding

`node/app/component` is imported by nothing outside itself. A tree-wide search
for the import path returns four files, all its own tests:

```
node/app/component/component_test.go
node/app/component/hierarchy_test.go
node/app/component/event_flow_test.go
node/app/component/fuzz_test.go
```

Every runtime component is allocated bare and initialised by hand.
`nodebuilder.New` returns `&downloadercomp.Provider{}` and
`&storagecomp.Provider{}`; `BuildDownloader` and `BuildStorage` call
`Configure`/`Initialize` directly. The package doc is candid that it is a
staging area — "a clear inventory of what has been componentized vs what
remains in backend.go" — but nothing has graduated.

## What that costs

A component built by the framework carries an id, a cancellable context, a
labelled logger, a rule tracer, a dependency graph with ordering, a lifecycle
state machine driven by a serialising actor, and CLI flags. A provider built
outside it carries none of them, while still being registered in a component
registry, living under `node/components/`, and being named by the component
switch. Every consumer that asks *which component am I in* gets a wrong answer,
silently.

The first instance to surface: `--spec.trace` and `SPEC_TRACE_COMPONENTS` named
components that could never report, because the tracer is built inside the
framework and no component object exists at runtime. The storage Provider now
reads the switch directly, which is a local answer to a general problem.

## The rule

A name must confer what it promises. The fault is the disagreement between the
name and the properties, so the rule states the invariant and leaves open which
side changes. This belongs to the composition spec class, which does not exist
yet — distinct from the archival model and from the file format.

## Shape of the work

- Red: every provider the registry holds was built by the framework. Fails
  today for both, so it lands with its Green, not before.
- Green: route `nodebuilder` through `node/app/component`. This is backend.go
  work — construction order, dependency declaration, and lifecycle handover for
  two providers whose `Initialize` signatures differ.
- Then the per-component tracer comes from the framework again and the
  storage Provider's direct read of the switch can go.

## Not in scope

The commitment `empty child record` blocker. It is first and it is unrelated.

## What landed

The identity slice. `nodebuilder.New` builds both registry members through
`component.NewComponent`, so each carries an id, a context, a labelled logger
and a rule tracer; `Builder.Registered` is the non-generic view the registry can
ask of every member. The storage Provider takes its tracer from the context its
component gave it instead of constructing one.

Two things the sizing changed from the sketch above:

- The framework **probes** each lifecycle interface rather than requiring it, and
  `NewComponent` stops at `Instantiated`. Identity and the tracer were therefore
  available without reshaping a single provider signature, so the Red did not
  have to land with the full migration.
- `NewComponent` derives an unset id from the type suffix, which is `Provider`
  for every component in the tree — so the default collides for every member at
  once, silently. The registry passes an explicit id. The framework default is
  still wrong for the next caller.

Rules: `spec/lean/Composition/Faculties.lean`, doc `spec/lean/COMPOSITION.md`.

## Still open

- Lifecycle handover: the providers' `Configure`/`Initialize`/`Activate` are
  still driven by backend.go, and `Close` has not become `Deactivate`.
- Dependency ordering is not declared. It buys nothing until the framework
  drives the lifecycle, which is why it is not in this slice.
- `sentryProvider` and the manifest-exchange Provider are allocated bare in
  backend.go and are not in the registry at all, so they confer nothing either.
- `NewComponent`'s colliding default id.
