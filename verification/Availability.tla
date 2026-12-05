--------------------------- MODULE Availability ----------------------------
EXTENDS Naturals

CONSTANTS Candidates, MaxRevision, MaxAvailabilityChanges
VARIABLES available, availabilityChange, visible, revision, binding, withdrawn, pending, call, nested

vars == <<available, availabilityChange, visible, revision, binding, withdrawn, pending, call, nested>>
Revisions == 0..MaxRevision
Components == {"healthy", "provider", "consumer"}
Dependent == {"provider", "consumer"}
Idle == [base |-> 0, phase |-> "idle", wantsProvider |-> FALSE,
         needsProvider |-> FALSE, observed |-> 0]

Init ==
    /\ available = TRUE
    /\ availabilityChange = 0
    /\ visible = Components
    /\ revision = 1
    /\ binding = 1
    /\ withdrawn = {}
    /\ pending = [id \in Candidates |-> Idle]
    /\ call = 0
    /\ nested = FALSE

Report(nowAvailable) ==
    /\ nowAvailable # available
    /\ availabilityChange < MaxAvailabilityChanges
    /\ (nowAvailable \/ visible \cap Dependent = {} \/ revision < MaxRevision)
    /\ available' = nowAvailable
    /\ availabilityChange' = availabilityChange + 1
    /\ visible' = IF nowAvailable THEN visible ELSE visible \ Dependent
    /\ revision' = IF visible' = visible THEN revision ELSE revision + 1
    /\ withdrawn' = IF nowAvailable THEN withdrawn ELSE 1..revision
    /\ UNCHANGED <<binding, pending, call, nested>>

Prepare(id, wantsProvider) ==
    /\ pending[id].phase = "idle"
    /\ pending' = [pending EXCEPT ![id] =
          [base |-> revision, phase |-> "preparing", wantsProvider |-> wantsProvider,
           needsProvider |-> wantsProvider /\ available, observed |-> availabilityChange]]
    /\ UNCHANGED <<available, availabilityChange, visible, revision, binding, withdrawn, call, nested>>

AvailabilityStillCurrent(id) ==
    ~pending[id].wantsProvider \/ pending[id].observed = availabilityChange

Ready(id) ==
    /\ pending[id].phase = "preparing"
    /\ AvailabilityStillCurrent(id)
    /\ pending' = [pending EXCEPT ![id].phase = "ready"]
    /\ UNCHANGED <<available, availabilityChange, visible, revision, binding, withdrawn, call, nested>>

Discard(id) ==
    /\ pending[id].phase # "idle"
    /\ pending' = [pending EXCEPT ![id] = Idle]
    /\ UNCHANGED <<available, availabilityChange, visible, revision, binding, withdrawn, call, nested>>

Commit(id) ==
    /\ pending[id].phase = "ready"
    /\ pending[id].base = revision
    /\ (~pending[id].needsProvider \/ available)
    /\ AvailabilityStillCurrent(id)
    /\ revision < MaxRevision
    /\ revision' = revision + 1
    /\ visible' = IF pending[id].needsProvider THEN Components ELSE {"healthy"}
    /\ binding' = revision'
    /\ pending' = [pending EXCEPT ![id] = Idle]
    /\ UNCHANGED <<available, availabilityChange, withdrawn, call, nested>>

Admit ==
    /\ call = 0
    /\ "consumer" \in visible
    /\ call' = binding
    /\ UNCHANGED <<available, availabilityChange, visible, revision, binding, withdrawn, pending, nested>>

EnterDependency ==
    /\ call # 0
    /\ call \notin withdrawn
    /\ ~nested
    /\ nested' = TRUE
    /\ UNCHANGED <<available, availabilityChange, visible, revision, binding, withdrawn, pending, call>>

Finish ==
    /\ call # 0
    /\ call' = 0
    /\ nested' = FALSE
    /\ UNCHANGED <<available, availabilityChange, visible, revision, binding, withdrawn, pending>>

Next ==
    \/ \E nowAvailable \in BOOLEAN : Report(nowAvailable)
    \/ \E id \in Candidates :
          (\E wantsProvider \in BOOLEAN : Prepare(id, wantsProvider))
          \/ Ready(id) \/ Discard(id) \/ Commit(id)
    \/ Admit \/ EnterDependency \/ Finish
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ available \in BOOLEAN
    /\ availabilityChange \in 0..MaxAvailabilityChanges
    /\ visible \subseteq Components
    /\ revision \in 1..MaxRevision
    /\ binding \in 1..revision
    /\ withdrawn \subseteq 1..revision
    /\ pending \in [Candidates ->
          [base : Revisions, phase : {"idle", "preparing", "ready"}, wantsProvider : BOOLEAN,
           needsProvider : BOOLEAN, observed : 0..availabilityChange]]
    /\ call \in 0..revision
    /\ nested \in BOOLEAN

VisibilityTracksAvailability ==
    /\ "healthy" \in visible
    /\ ("consumer" \in visible) = ("provider" \in visible)
    /\ "provider" \in visible => (available /\ binding \notin withdrawn)

NewDependencyCallsRequireLiveBindings ==
    [] [ (~nested /\ nested') => (available /\ call \notin withdrawn) ]_vars

PublishingUsesCurrentAvailability ==
    [] [ \A id \in Candidates :
        binding' # binding /\ pending[id].phase = "ready" /\ pending'[id] = Idle
        => /\ AvailabilityStillCurrent(id)
           /\ (pending[id].wantsProvider => pending[id].needsProvider = available)
    ]_vars

=============================================================================
