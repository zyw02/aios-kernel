------------------------- MODULE TaskActivation -----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Candidates, NoCurrent, TaskLimit, MaxRevision
VARIABLES revision, current, entries

vars == <<revision, current, entries>>
Phases == {"idle", "starting", "prepared", "active", "aborting", "retiring", "reaped"}
Jobs == {"empty", "reserved", "parked", "ready", "running", "stopping"}
Revisions == 0..MaxRevision
Closing == {"aborting", "retiring"}
TaskCount == Cardinality({id \in Candidates : entries[id].job # "empty"})

Init ==
    /\ revision = 0
    /\ current = NoCurrent
    /\ entries = [id \in Candidates |-> [phase |-> "idle", base |-> 0, job |-> "empty"]]

Begin(id) ==
    /\ entries[id].phase = "idle"
    /\ entries' = [entries EXCEPT ![id].phase = "starting", ![id].base = revision]
    /\ UNCHANGED <<revision, current>>

Reserve(id) ==
    /\ entries[id].phase = "starting"
    /\ entries[id].job = "empty"
    /\ TaskCount < TaskLimit
    /\ entries' = [entries EXCEPT ![id].job = "reserved"]
    /\ UNCHANGED <<revision, current>>

Park(id) ==
    /\ entries[id].phase = "starting"
    /\ entries[id].job = "reserved"
    /\ entries' = [entries EXCEPT ![id].phase = "prepared", ![id].job = "parked"]
    /\ UNCHANGED <<revision, current>>

Retire(entry) ==
    [entry EXCEPT !.phase = "retiring", !.job = IF @ = "empty" THEN @ ELSE "stopping"]

Publish(id) ==
    /\ entries[id].phase = "prepared"
    /\ entries[id].base = revision
    /\ revision < MaxRevision
    /\ revision' = revision + 1
    /\ current' = id
    /\ entries' = [owner \in Candidates |->
        IF owner = id THEN [entries[id] EXCEPT !.phase = "active"]
        ELSE IF owner = current THEN Retire(entries[owner])
        ELSE entries[owner]]

Abort(id) ==
    /\ entries[id].phase \in {"starting", "prepared"}
    /\ entries' = [entries EXCEPT ![id].phase = "aborting"]
    /\ UNCHANGED <<revision, current>>

Withdraw ==
    /\ current # NoCurrent
    /\ revision < MaxRevision
    /\ entries' = [entries EXCEPT ![current] = Retire(@)]
    /\ revision' = revision + 1
    /\ current' = NoCurrent

\* Signaling the waiting worker and admission are separate from publication.
Signal(id) ==
    /\ id = current
    /\ entries[id].job = "parked"
    /\ entries' = [entries EXCEPT ![id].job = "ready"]
    /\ UNCHANGED <<revision, current>>

Admit(id) ==
    /\ id = current
    /\ entries[id].job = "ready"
    /\ entries' = [entries EXCEPT ![id].job = "running"]
    /\ UNCHANGED <<revision, current>>

ReturnTask(id) ==
    /\ \/ entries[id].job \in {"running", "stopping"}
       \/ /\ entries[id].phase = "aborting"
          /\ entries[id].job \in {"reserved", "parked"}
    /\ entries' = [entries EXCEPT ![id].job = "empty"]
    /\ UNCHANGED <<revision, current>>

Reap(id) ==
    /\ entries[id].phase \in Closing
    /\ entries[id].job = "empty"
    /\ entries' = [entries EXCEPT ![id].phase = "reaped"]
    /\ UNCHANGED <<revision, current>>

Next ==
    \/ \E id \in Candidates :
        Begin(id) \/ Reserve(id) \/ Park(id) \/ Publish(id) \/ Abort(id)
        \/ Signal(id) \/ Admit(id) \/ ReturnTask(id) \/ Reap(id)
    \/ Withdraw
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ revision \in Revisions
    /\ current \in Candidates \cup {NoCurrent}
    /\ entries \in [Candidates -> [phase : Phases, base : Revisions, job : Jobs]]
    /\ \A id \in Candidates : (entries[id].phase = "active") = (id = current)

RespectsSharedBudget == TaskCount <= TaskLimit

ActiveAdmission ==
    [] [ \A id \in Candidates :
        (entries'[id].job = "running" /\ entries[id].job # "running") =>
            /\ id = current
            /\ entries[id].phase = "active"
            /\ entries[id].job = "ready" ]_vars

PublishUsesCurrentBasis ==
    [] [ \A id \in Candidates :
        (entries'[id].phase = "active" /\ entries[id].phase # "active") =>
            /\ entries[id].phase = "prepared"
            /\ entries[id].base = revision ]_vars

CancellationKeepsInstanceIdentity ==
    [] [ \A id \in Candidates :
        (entries'[id].job = "stopping" /\ entries[id].job # "stopping") =>
            /\ id = current
            /\ entries'[id].phase = "retiring" ]_vars

ReapedHasNoTask ==
    \A id \in Candidates : entries[id].phase = "reaped" => entries[id].job = "empty"

DrainedInstanceCanBeReaped ==
    \A id \in Candidates :
        (entries[id].phase \in Closing /\ entries[id].job = "empty") => ENABLED Reap(id)

=============================================================================
