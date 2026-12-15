/-
  Long operations: work a caller asks for that outlives the request asking
  for it.

  An unwind can run for half an hour. The request cannot, so the node owns the
  work and the caller owns only its interest in the answer. That split is the
  subject of this file: what the node holds, what a caller must do to keep it
  held, and what it means when the caller stops.

  The failure this rules out is a zombie — work still running for a caller that
  stopped caring. A held-open connection is not evidence of interest: a client
  that gives up drops the socket without saying so, and one that is merely slow
  looks identical. So interest is asserted rather than inferred, and the
  assertion expires.

  Two things follow, and they are the two halves of the protocol. A caller
  asserts interest by *asking again* under a name it chose, which means an
  operation with no name has nothing to assert with; and an assertion that
  expires must outlast the gap between the node telling the caller to ask again
  and the caller doing so, or the protocol drops the work it just promised.
-/
namespace Rpc

/-- What a caller calls an operation so that it can ask about it again. An
    operation the caller did not name is `none`: there is nothing to ask with. -/
abbrev Name := Option Nat

/-- The terms a caller asks on: how long it will hold the connection waiting for
    the answer, and how long the node should hold the operation without hearing
    from the caller again. A lease of zero is not a declared lease. -/
structure Attachment where
  wait  : Nat
  lease : Nat
  deriving DecidableEq, Repr

/-! ## 1. The lease a caller actually gets

  A caller names two bounds and they are not independent. The wait ends with
  the node telling the caller to ask again; the lease must still be standing
  when it does, or the node drops the work in the gap between promising it and
  being asked for it. The wait is therefore a floor on the lease, not a
  separate knob. -/

/-- The lease the caller asked for, or the default when it asked for none. -/
def declaredOr (a : Attachment) (fallback : Nat) : Nat :=
  if a.lease = 0 then fallback else a.lease

/-- A lease no longer than the wait is raised clear of it. -/
def clearOfWait (wait asked : Nat) : Nat :=
  if asked ≤ wait then 2 * wait else asked

/-- The lease the node holds the operation under. -/
def honouredLease (a : Attachment) (fallback : Nat) : Nat :=
  clearOfWait a.wait (declaredOr a fallback)

theorem a_lease_outlasts_the_wait_it_answers
    (a : Attachment) (fallback : Nat) (hw : 0 < a.wait) :
    a.wait < honouredLease a fallback := by
  unfold honouredLease clearOfWait
  split <;> omega

theorem a_declared_lease_is_honoured
    (a : Attachment) (fallback : Nat)
    (hdeclared : a.lease ≠ 0) (hroom : a.wait < a.lease) :
    honouredLease a fallback = a.lease := by
  have hd : declaredOr a fallback = a.lease := by simp [declaredOr, hdeclared]
  unfold honouredLease clearOfWait
  rw [hd]
  split <;> omega

theorem no_declared_lease_falls_back
    (a : Attachment) (fallback : Nat)
    (hnone : a.lease = 0) (hroom : a.wait < fallback) :
    honouredLease a fallback = fallback := by
  have hd : declaredOr a fallback = fallback := by simp [declaredOr, hnone]
  unfold honouredLease clearOfWait
  rw [hd]
  split <;> omega

/-! ## 2. What keeps an operation alive

  A named operation is kept alive by being asked about. An unnamed one cannot
  be asked about at all, so the only sign of interest it can ever have is the
  connection that asked for it. These are not two policies but one: liveness
  follows from whether the caller can name the thing. -/

/-- What the node reads a caller's interest from. -/
inductive Liveness where
  | connection
  | lease
  deriving DecidableEq, Repr

def livenessOf : Name → Liveness
  | none   => Liveness.connection
  | some _ => Liveness.lease

theorem only_a_named_operation_outlives_its_caller (k : Nat) :
    livenessOf none = Liveness.connection ∧
    livenessOf (some k) = Liveness.lease := by
  constructor <;> rfl

/-- Whether to accept the terms a caller asked on. A lease is a promise to
    renew, and renewal goes by name, so a lease on an unnamed operation is a
    promise the caller has no way to keep. Refusing it says so; honouring it
    would hold work nobody can claim, and ignoring it would drop work the
    caller believes is held. -/
def admissible (n : Name) (declaredLease : Option Nat) : Bool :=
  match n, declaredLease with
  | none, some _ => false
  | _,    _      => true

theorem a_lease_without_a_name_is_refused (d : Nat) :
    admissible none (some d) = false := by rfl

theorem a_lease_with_a_name_is_admitted (k : Nat) (d : Nat) :
    admissible (some k) (some d) = true := by rfl

theorem an_unnamed_operation_without_a_lease_is_admitted :
    admissible none none = true := by rfl

/-! ## 3. Holding, dropping, answering

  Three outcomes, and every operation is in exactly one of them. A finished
  operation keeps its answer for a while, because the caller that asked for it
  is precisely the one whose reply may have been lost. -/

/-- An operation the node owns. `finished` is when it answered, if it has. -/
structure Operation where
  work     : Nat
  deadline : Nat
  finished : Option Nat
  deriving Repr

inductive Disposition where
  | held
  | dropped
  | answered
  deriving DecidableEq, Repr

/-- Hold a running operation while its lease stands; hold a finished one's
    answer for the retention window; drop either once that has passed. -/
def disposition (o : Operation) (now : Nat) (ttl : Nat) : Disposition :=
  match o.finished with
  | some answeredAt =>
      if now ≤ answeredAt + ttl then Disposition.answered else Disposition.dropped
  | none =>
      if o.deadline < now then Disposition.dropped else Disposition.held

/-- Asking again moves the deadline out by a fresh lease. -/
def renew (now : Nat) (a : Attachment) (fallback : Nat) : Nat :=
  now + honouredLease a fallback

/-- A renewal always lands past the moment it was asked for, which is what
    makes asking again a way of keeping the operation rather than a race. -/
theorem a_renewal_outruns_the_asking
    (now : Nat) (a : Attachment) (fallback : Nat) (hw : 0 < a.wait) :
    now < renew now a fallback := by
  have := a_lease_outlasts_the_wait_it_answers a fallback hw
  unfold renew
  omega

theorem a_standing_lease_keeps_the_operation
    (o : Operation) (now : Nat) (ttl : Nat)
    (hrunning : o.finished = none) (hstanding : now ≤ o.deadline) :
    disposition o now ttl = Disposition.held := by
  simp [disposition, hrunning, Nat.not_lt.mpr hstanding]

theorem a_lapsed_lease_drops_the_operation
    (o : Operation) (now : Nat) (ttl : Nat)
    (hrunning : o.finished = none) (hlapsed : o.deadline < now) :
    disposition o now ttl = Disposition.dropped := by
  simp [disposition, hrunning, hlapsed]

theorem a_finished_operation_keeps_its_answer
    (o : Operation) (answeredAt now : Nat) (ttl : Nat)
    (hfinished : o.finished = some answeredAt) (hfresh : now ≤ answeredAt + ttl) :
    disposition o now ttl = Disposition.answered := by
  simp [disposition, hfinished, hfresh]

/-- A finished operation is never dropped for a lapsed lease: once there is an
    answer to collect, the window that matters is the retention one. A caller
    whose reply was lost is exactly the caller that stopped renewing. -/
theorem a_lease_does_not_expire_an_answer
    (o : Operation) (answeredAt now : Nat) (ttl : Nat)
    (hfinished : o.finished = some answeredAt) (_hlapsed : o.deadline < now)
    (hfresh : now ≤ answeredAt + ttl) :
    disposition o now ttl = Disposition.answered := by
  simp [disposition, hfinished, hfresh]

/-! ## 4. A name is one operation

  The point of naming an operation is to ask about the same one again. A name
  that could start a second operation would make a retry indistinguishable from
  a duplicate request, which for an unwind means two of them. -/

abbrev Registry := Nat → Option Operation

/-- What attaching under a name does. -/
inductive AttachResult where
  | started  (r : Registry)
  | existing (o : Operation)
  | rejected

/-- Attach `work` under name `k`. A name already carrying other work is
    rejected rather than reused: the whole point of the name is that asking
    again reaches the same operation, so a name that answered for two of them
    would make a retry and a different request indistinguishable. -/
def attach (r : Registry) (k : Nat) (fresh : Operation) : AttachResult :=
  match r k with
  | some o => if o.work = fresh.work then AttachResult.existing o else AttachResult.rejected
  | none   => AttachResult.started (fun j => if j = k then some fresh else r j)

theorem asking_again_is_not_a_second_operation
    (r : Registry) (k : Nat) (o fresh : Operation)
    (h : r k = some o) (hsame : o.work = fresh.work) :
    attach r k fresh = AttachResult.existing o := by
  simp [attach, h, hsame]

theorem a_name_in_use_by_other_work_is_rejected
    (r : Registry) (k : Nat) (o fresh : Operation)
    (h : r k = some o) (hother : o.work ≠ fresh.work) :
    attach r k fresh = AttachResult.rejected := by
  simp [attach, h, hother]

theorem a_free_name_starts_one_operation
    (r : Registry) (k : Nat) (fresh : Operation) (h : r k = none) :
    ∃ r', attach r k fresh = AttachResult.started r' ∧ r' k = some fresh := by
  refine ⟨fun j => if j = k then some fresh else r j, ?_, ?_⟩
  · simp [attach, h]
  · simp

end Rpc
