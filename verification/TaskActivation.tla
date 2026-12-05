------------------------- MODULE TaskActivation -----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Candidates, PrimaryScope, SecondaryScope, SecondaryCandidates,
          NoCurrent, ScopeTaskLimit, KernelTaskLimit, MaxRevision
VARIABLES views, entries

vars == <<views, entries>>
Scopes == {PrimaryScope, SecondaryScope}
Phases == {"idle", "starting", "prepared", "active", "aborting", "retiring", "reaped"}
Jobs == {"empty", "reserved", "parked", "ready", "running", "stopping"}
Revisions == 0..MaxRevision
Closing == {"aborting", "retiring"}
ScopeOf(id) == IF id \in SecondaryCandidates THEN SecondaryScope ELSE PrimaryScope
ViewOf(id) == views[ScopeOf(id)]
Tasks == {id \in Candidates : entries[id].job # "empty"}
ScopeTasks(scope) == {id \in Tasks : ScopeOf(id) = scope}

Init ==
    /\ views = [scope \in Scopes |-> [revision |-> 0, current |-> NoCurrent]]
    /\ entries = [id \in Candidates |-> [phase |-> "idle", base |-> 0, job |-> "empty"]]

Begin(id) ==
    /\ entries[id].phase = "idle"
    /\ entries' = [entries EXCEPT ![id].phase = "starting", ![id].base = ViewOf(id).revision]
    /\ UNCHANGED views

Reserve(id) ==
    /\ entries[id].phase = "starting"
    /\ entries[id].job = "empty"
    /\ Cardinality(ScopeTasks(ScopeOf(id))) < ScopeTaskLimit
    /\ Cardinality(Tasks) < KernelTaskLimit
    /\ entries' = [entries EXCEPT ![id].job = "reserved"]
    /\ UNCHANGED views

Park(id) ==
    /\ entries[id].phase = "starting"
    /\ entries[id].job = "reserved"
    /\ entries' = [entries EXCEPT ![id].phase = "prepared", ![id].job = "parked"]
    /\ UNCHANGED views

Retire(entry) ==
    [entry EXCEPT !.phase = "retiring", !.job = IF @ = "empty" THEN @ ELSE "stopping"]

Publish(id) ==
    LET scope == ScopeOf(id)
        old == views[scope]
    IN /\ entries[id].phase = "prepared"
       /\ entries[id].base = old.revision
       /\ old.revision < MaxRevision
       /\ views' = [views EXCEPT ![scope] = [revision |-> old.revision + 1, current |-> id]]
       /\ entries' = [owner \in Candidates |->
           IF owner = id THEN [entries[id] EXCEPT !.phase = "active"]
           ELSE IF owner = old.current THEN Retire(entries[owner])
           ELSE entries[owner]]

Abort(id) ==
    /\ entries[id].phase \in {"starting", "prepared"}
    /\ entries' = [entries EXCEPT ![id].phase = "aborting"]
    /\ UNCHANGED views

Withdraw(scope) ==
    LET old == views[scope]
    IN /\ old.current # NoCurrent
       /\ old.revision < MaxRevision
       /\ entries' = [entries EXCEPT ![old.current] = Retire(@)]
       /\ views' = [views EXCEPT ![scope] = [revision |-> old.revision + 1, current |-> NoCurrent]]

\* Signaling the waiting worker and admission are separate from publication.
Signal(id) ==
    /\ id = ViewOf(id).current
    /\ entries[id].job = "parked"
    /\ entries' = [entries EXCEPT ![id].job = "ready"]
    /\ UNCHANGED views

Admit(id) ==
    /\ id = ViewOf(id).current
    /\ entries[id].job = "ready"
    /\ entries' = [entries EXCEPT ![id].job = "running"]
    /\ UNCHANGED views

ReturnTask(id) ==
    /\ \/ entries[id].job \in {"running", "stopping"}
       \/ /\ entries[id].phase = "aborting"
          /\ entries[id].job \in {"reserved", "parked"}
    /\ entries' = [entries EXCEPT ![id].job = "empty"]
    /\ UNCHANGED views

Reap(id) ==
    /\ entries[id].phase \in Closing
    /\ entries[id].job = "empty"
    /\ entries' = [entries EXCEPT ![id].phase = "reaped"]
    /\ UNCHANGED views

Next ==
    \/ \E id \in Candidates :
        Begin(id) \/ Reserve(id) \/ Park(id) \/ Publish(id) \/ Abort(id)
        \/ Signal(id) \/ Admit(id) \/ ReturnTask(id) \/ Reap(id)
    \/ \E scope \in Scopes : Withdraw(scope)
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ views \in [Scopes -> [revision : Revisions, current : Candidates \cup {NoCurrent}]]
    /\ entries \in [Candidates -> [phase : Phases, base : Revisions, job : Jobs]]
    /\ \A scope \in Scopes : views[scope].current # NoCurrent => ScopeOf(views[scope].current) = scope
    /\ \A id \in Candidates : (entries[id].phase = "active") = (id = ViewOf(id).current)

RespectsSharedBudget ==
    /\ Cardinality(Tasks) <= KernelTaskLimit
    /\ \A scope \in Scopes : Cardinality(ScopeTasks(scope)) <= ScopeTaskLimit

PublicationIsScopeLocal ==
    [] [ \A scope \in Scopes :
        views'[scope] # views[scope] =>
            /\ \A other \in Scopes \ {scope} : views'[other] = views[other]
            /\ \A id \in Candidates : ScopeOf(id) # scope => entries'[id] = entries[id]
    ]_vars

ActiveAdmission ==
    [] [ \A id \in Candidates :
        (entries'[id].job = "running" /\ entries[id].job # "running") =>
            /\ id = ViewOf(id).current
            /\ entries[id].phase = "active"
            /\ entries[id].job = "ready" ]_vars

PublishUsesCurrentBasis ==
    [] [ \A id \in Candidates :
        (entries'[id].phase = "active" /\ entries[id].phase # "active") =>
            /\ entries[id].phase = "prepared"
            /\ entries[id].base = ViewOf(id).revision ]_vars

CancellationKeepsInstanceIdentity ==
    [] [ \A id \in Candidates :
        (entries'[id].job = "stopping" /\ entries[id].job # "stopping") =>
            /\ id = ViewOf(id).current
            /\ entries'[id].phase = "retiring" ]_vars

ReapedHasNoTask ==
    \A id \in Candidates : entries[id].phase = "reaped" => entries[id].job = "empty"

DrainedInstanceCanBeReaped ==
    \A id \in Candidates :
        (entries[id].phase \in Closing /\ entries[id].job = "empty") => ENABLED Reap(id)

=============================================================================
