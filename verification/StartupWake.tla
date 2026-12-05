-------------------------- MODULE StartupWake -------------------------------
EXTENDS Naturals

CONSTANTS First, Second, Main, Peer, MaxChanges, MaxRevision
VARIABLES scopes, attempts, secondScope, changes

vars == <<scopes, attempts, secondScope, changes>>
Candidates == {First, Second}
Scopes == {Main, Peer}
Starting == {"scheduled", "polling", "waiting"}
Phases == Starting \cup {"unused", "ready", "cleaning", "released"}
Notices == {"none", "registered", "queued", "delivered"}
Unused == [phase |-> "unused", revision |-> 0, epoch |-> 0,
           cancelled |-> FALSE, notice |-> "none"]

ScopeOf(id) == IF id = First THEN Main ELSE secondScope
View(id) == scopes[ScopeOf(id)]
Current(id) ==
    /\ ~attempts[id].cancelled
    /\ ~View(id).closed
    /\ attempts[id].revision = View(id).revision
    /\ attempts[id].epoch = View(id).epochs[id]

Init ==
    /\ scopes = [scope \in Scopes |->
          [closed |-> FALSE, revision |-> 0, epochs |-> [id \in Candidates |-> 0]]]
    /\ attempts = [id \in Candidates |-> Unused]
    /\ secondScope \in Scopes
    /\ changes = 0

Begin(id) ==
    /\ attempts[id].phase = "unused"
    /\ ~View(id).closed
    /\ attempts' = [attempts EXCEPT ![id] =
          [Unused EXCEPT !.phase = "scheduled",
                         !.revision = View(id).revision, !.epoch = View(id).epochs[id]]]
    /\ UNCHANGED <<scopes, secondScope, changes>>

\* The eligibility check and registration share one critical section.
Poll(id) ==
    /\ attempts[id].phase = "scheduled"
    /\ attempts' = [attempts EXCEPT
          ![id].phase = IF Current(id) THEN "polling" ELSE "cleaning",
          ![id].notice = IF Current(id) THEN "registered" ELSE "none"]
    /\ UNCHANGED <<scopes, secondScope, changes>>

Yield(id) ==
    /\ attempts[id].phase = "polling"
    /\ attempts' = [attempts EXCEPT
          ![id].phase = IF attempts[id].notice = "delivered" THEN "scheduled" ELSE "waiting",
          ![id].notice = IF @ = "delivered" THEN "none" ELSE @]
    /\ UNCHANGED <<scopes, secondScope, changes>>

Disarm(attempt, phase) ==
    [attempt EXCEPT !.phase = phase, !.notice = IF @ = "queued" THEN @ ELSE "none"]

FinishPoll(id) ==
    /\ attempts[id].phase = "polling"
    /\ attempts' = [attempts EXCEPT ![id] =
          Disarm(@, IF Current(id) THEN "ready" ELSE "cleaning")]
    /\ UNCHANGED <<scopes, secondScope, changes>>

Queue(attempt) == [attempt EXCEPT !.notice = IF @ = "registered" THEN "queued" ELSE @]

Cancel(id) ==
    /\ attempts[id].phase \in Starting \cup {"ready"}
    /\ ~attempts[id].cancelled
    /\ attempts' = [attempts EXCEPT ![id] = [Queue(@) EXCEPT !.cancelled = TRUE]]
    /\ UNCHANGED <<scopes, secondScope, changes>>

Invalidate(scope, view, affected) ==
    /\ ~scopes[scope].closed
    /\ changes < MaxChanges
    /\ scopes' = [scopes EXCEPT ![scope] = view]
    /\ attempts' = [id \in Candidates |->
          IF ScopeOf(id) = scope /\ id \in affected THEN Queue(attempts[id]) ELSE attempts[id]]
    /\ changes' = changes + 1
    /\ UNCHANGED secondScope

Close(scope) ==
    Invalidate(scope, [scopes[scope] EXCEPT !.closed = TRUE], Candidates)

Advance(scope) ==
    /\ scopes[scope].revision < MaxRevision
    /\ Invalidate(scope, [scopes[scope] EXCEPT !.revision = @ + 1], Candidates)

Report(scope, target) ==
    Invalidate(scope, [scopes[scope] EXCEPT !.epochs[target] = @ + 1], {target})

\* Wake delivery runs outside the scope lock and may precede or follow Yield.
Deliver(id) ==
    /\ attempts[id].notice = "queued"
    /\ attempts' = [attempts EXCEPT
          ![id].phase = IF @ = "waiting" THEN "scheduled" ELSE @,
          ![id].notice = IF attempts[id].phase = "polling" THEN "delivered" ELSE "none"]
    /\ UNCHANGED <<scopes, secondScope, changes>>

Discard(id) ==
    /\ attempts[id].phase \in {"scheduled", "waiting", "ready"}
    /\ attempts' = [attempts EXCEPT ![id] = Disarm(@, "cleaning")]
    /\ UNCHANGED <<scopes, secondScope, changes>>

Release(id) ==
    /\ attempts[id].phase = "cleaning"
    /\ attempts' = [attempts EXCEPT ![id] =
          [Unused EXCEPT !.phase = "released", !.notice = attempts[id].notice]]
    /\ UNCHANGED <<scopes, secondScope, changes>>

Next ==
    \/ \E id \in Candidates : Begin(id) \/ Poll(id) \/ Yield(id) \/ FinishPoll(id)
                              \/ Cancel(id) \/ Deliver(id) \/ Discard(id) \/ Release(id)
    \/ \E scope \in Scopes : Close(scope) \/ Advance(scope)
                             \/ (\E target \in Candidates : Report(scope, target))
    \/ UNCHANGED vars

\* An entered poll returns, wake delivery and executor dispatch run, and cleanup completes.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A id \in Candidates :
          /\ WF_vars(Yield(id) \/ FinishPoll(id))
          /\ WF_vars(Deliver(id))
          /\ WF_vars(Poll(id))
          /\ WF_vars(Release(id))

TypeOK ==
    /\ scopes \in [Scopes -> [closed : BOOLEAN, revision : 0..MaxRevision,
                               epochs : [Candidates -> 0..MaxChanges]]]
    /\ attempts \in [Candidates -> [phase : Phases, revision : 0..MaxRevision,
                                     epoch : 0..MaxChanges, cancelled : BOOLEAN, notice : Notices]]
    /\ secondScope \in Scopes
    /\ changes \in 0..MaxChanges

RegisteredPollIsCurrent ==
    \A id \in Candidates : attempts[id].notice = "registered" =>
        attempts[id].phase \in {"polling", "waiting"} /\ Current(id)

OnlyInvalidStartupIsWoken ==
    \A id \in Candidates : attempts[id].phase \in Starting
        /\ attempts[id].notice \in {"queued", "delivered"} => ~Current(id)

InvalidWaitHasQueuedWake ==
    \A id \in Candidates : attempts[id].phase = "waiting" /\ ~Current(id) =>
        attempts[id].notice = "queued"

InvalidStartupReleases ==
    \A id \in Candidates :
        (attempts[id].phase \in Starting /\ ~Current(id)) ~> (attempts[id].phase = "released")

=============================================================================
