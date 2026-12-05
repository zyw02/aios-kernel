------------------------- MODULE ExclusiveResources -------------------------
EXTENDS Naturals

CONSTANT MaxFailure
VARIABLES phase, owner, pinned, failed, failureNumber, observed

vars == <<phase, owner, pinned, failed, failureNumber, observed>>
Slots == 1..3
Resources == {"capture", "journal"}
Phases == {"empty", "reserved", "starting", "live", "retired", "cleaning"}
Requirements(slot) ==
    CASE slot = 1 -> Resources
      [] slot = 2 -> {"capture"}
      [] OTHER -> {"journal"}

Init ==
    /\ phase = [s \in Slots |-> "empty"]
    /\ owner = [r \in Resources |-> 0]
    /\ pinned = [s \in Slots |-> FALSE]
    /\ failed = [r \in Resources |-> 0]
    /\ failureNumber = 0
    /\ observed = [r \in Resources |-> {}]

Reserve(slot) ==
    /\ phase[slot] = "empty"
    /\ \A r \in Requirements(slot) : owner[r] = 0 /\ failed[r] = 0
    /\ owner' = [r \in Resources |-> IF r \in Requirements(slot) THEN slot ELSE owner[r]]
    /\ phase' = [phase EXCEPT ![slot] = "reserved"]
    /\ UNCHANGED <<pinned, failed, failureNumber, observed>>

DiscardUnstarted(slot) ==
    /\ phase[slot] = "reserved"
    /\ phase' = [phase EXCEPT ![slot] = "empty"]
    /\ owner' = [r \in Resources |-> IF owner[r] = slot THEN 0 ELSE owner[r]]
    /\ UNCHANGED <<pinned, failed, failureNumber, observed>>

Start(slot) ==
    /\ phase[slot] = "reserved"
    /\ phase' = [phase EXCEPT ![slot] = "starting"]
    /\ UNCHANGED <<owner, pinned, failed, failureNumber, observed>>

Publish(slot) ==
    /\ phase[slot] = "starting"
    /\ phase' = [phase EXCEPT ![slot] = "live"]
    /\ UNCHANGED <<owner, pinned, failed, failureNumber, observed>>

Pin(slot) ==
    /\ phase[slot] = "live"
    /\ ~pinned[slot]
    /\ pinned' = [pinned EXCEPT ![slot] = TRUE]
    /\ UNCHANGED <<phase, owner, failed, failureNumber, observed>>

Unpin(slot) ==
    /\ pinned[slot]
    /\ pinned' = [pinned EXCEPT ![slot] = FALSE]
    /\ UNCHANGED <<phase, owner, failed, failureNumber, observed>>

Retire(slot) ==
    /\ phase[slot] \in {"starting", "live"}
    /\ phase' = [phase EXCEPT ![slot] = "retired"]
    /\ UNCHANGED <<owner, pinned, failed, failureNumber, observed>>

BeginCleanup(slot) ==
    /\ phase[slot] = "retired"
    /\ ~pinned[slot]
    /\ phase' = [phase EXCEPT ![slot] = "cleaning"]
    /\ UNCHANGED <<owner, pinned, failed, failureNumber, observed>>

FinishCleanup(slot, failedCleanup) ==
    /\ phase[slot] = "cleaning"
    /\ failedCleanup => failureNumber < MaxFailure
    /\ failureNumber' = IF failedCleanup THEN failureNumber + 1 ELSE failureNumber
    /\ phase' = [phase EXCEPT ![slot] = "empty"]
    /\ owner' = [r \in Resources |-> IF owner[r] = slot THEN 0 ELSE owner[r]]
    /\ failed' = [r \in Resources |->
        IF failedCleanup /\ owner[r] = slot THEN failureNumber' ELSE failed[r]]
    /\ UNCHANGED <<pinned, observed>>

Observe(resource) ==
    /\ failed[resource] # 0
    /\ observed' = [observed EXCEPT ![resource] = @ \cup {failed[resource]}]
    /\ UNCHANGED <<phase, owner, pinned, failed, failureNumber>>

Recover(resource, observedFailure) ==
    /\ observedFailure \in observed[resource]
    /\ observed' = [observed EXCEPT ![resource] = @ \ {observedFailure}]
    /\ failed' = IF failed[resource] = observedFailure
                 THEN [failed EXCEPT ![resource] = 0]
                 ELSE failed
    /\ UNCHANGED <<phase, owner, pinned, failureNumber>>

Next ==
    \/ \E s \in Slots :
        \/ Reserve(s) \/ DiscardUnstarted(s)
        \/ Start(s) \/ Publish(s) \/ Pin(s) \/ Unpin(s)
        \/ Retire(s) \/ BeginCleanup(s)
        \/ \E failedCleanup \in BOOLEAN : FinishCleanup(s, failedCleanup)
    \/ \E r \in Resources :
        Observe(r) \/ \E f \in 1..MaxFailure : Recover(r, f)
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ phase \in [Slots -> Phases]
    /\ owner \in [Resources -> Slots \cup {0}]
    /\ pinned \in [Slots -> BOOLEAN]
    /\ failureNumber \in 0..MaxFailure
    /\ failed \in [Resources -> 0..failureNumber]
    /\ observed \in [Resources -> SUBSET (1..failureNumber)]

ReservationCoversEveryInstance ==
    \A s \in Slots :
        phase[s] # "empty" =>
            \A r \in Requirements(s) : owner[r] = s /\ failed[r] = 0

PinsKeepTheResource ==
    \A s \in Slots : pinned[s] => phase[s] \in {"live", "retired"}

FailedResourcesRemainUnassigned ==
    \A r \in Resources : failed[r] # 0 => owner[r] = 0

ReleaseFollowsCleanup ==
    [] [ \A r \in Resources :
        owner[r] # 0 /\ owner'[r] # owner[r] =>
            phase[owner[r]] = "reserved"
            \/ (phase[owner[r]] = "cleaning" /\ ~pinned[owner[r]]) ]_vars

RecoveryUsesTheCurrentFailure ==
    [] [ \A r \in Resources :
        failed[r] # 0 /\ failed'[r] # failed[r] =>
            failed'[r] = 0
            /\ failed[r] \in observed[r]
            /\ observed'[r] = observed[r] \ {failed[r]} ]_vars

=============================================================================
