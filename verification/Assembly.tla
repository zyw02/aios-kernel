----------------------------- MODULE Assembly -----------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Clients, Candidates, MaxRevision, NoticeCapacity, RetirementLimit, StartupStages

VARIABLES active, candidates, handles, calls, tasks, retiring, cleaned, notices, commitBases

vars == <<active, candidates, handles, calls, tasks, retiring, cleaned, notices, commitBases>>
Idle == [phase |-> "idle", base |-> 0, started |-> 0, cancelled |-> FALSE]
Revisions == 0..MaxRevision

Init ==
    /\ active = 0
    /\ candidates = [candidate \in Candidates |-> Idle]
    /\ handles = [client \in Clients |-> 0]
    /\ calls = [client \in Clients |-> 0]
    /\ tasks = [client \in Clients |-> 0]
    /\ retiring = {}
    /\ cleaned = {}
    /\ notices = <<>>
    /\ commitBases = <<>>

Prepare(candidate) ==
    /\ active < MaxRevision
    /\ candidates[candidate].phase = "idle"
    /\ candidates' = [candidates EXCEPT ![candidate] =
        [phase |-> "preparing", base |-> active, started |-> 0, cancelled |-> FALSE]]
    /\ UNCHANGED <<active, handles, calls, tasks, retiring, cleaned, notices, commitBases>>

StartStage(candidate) ==
    /\ candidates[candidate].phase = "preparing"
    /\ ~candidates[candidate].cancelled
    /\ candidates[candidate].base = active
    /\ candidates[candidate].started < StartupStages
    /\ candidates' = [candidates EXCEPT ![candidate].started = @ + 1]
    /\ UNCHANGED <<active, handles, calls, tasks, retiring, cleaned, notices, commitBases>>

Ready(candidate) ==
    /\ candidates[candidate].phase = "preparing"
    /\ ~candidates[candidate].cancelled
    /\ candidates[candidate].base = active
    /\ candidates[candidate].started = StartupStages
    /\ candidates' = [candidates EXCEPT ![candidate].phase = "ready"]
    /\ UNCHANGED <<active, handles, calls, tasks, retiring, cleaned, notices, commitBases>>

Cancel(candidate) ==
    /\ candidates[candidate].phase \in {"preparing", "ready"}
    /\ ~candidates[candidate].cancelled
    /\ candidates' = [candidates EXCEPT ![candidate].cancelled = TRUE]
    /\ UNCHANGED <<active, handles, calls, tasks, retiring, cleaned, notices, commitBases>>

Reject(candidate) ==
    /\ (candidates[candidate].phase = "preparing"
        \/ (candidates[candidate].phase = "ready"
            /\ (candidates[candidate].cancelled \/ candidates[candidate].base # active
                \/ Cardinality(retiring) = RetirementLimit)))
    /\ candidates' = [candidates EXCEPT ![candidate] = Idle]
    /\ UNCHANGED <<active, handles, calls, tasks, retiring, cleaned, notices, commitBases>>

Commit(candidate) ==
    /\ candidates[candidate].phase = "ready"
    /\ ~candidates[candidate].cancelled
    /\ candidates[candidate].base = active
    /\ active < MaxRevision
    /\ Cardinality(retiring) < RetirementLimit
    /\ active' = active + 1
    /\ candidates' = [candidates EXCEPT ![candidate] = Idle]
    /\ retiring' = IF active = 0 THEN retiring ELSE retiring \cup {active}
    /\ notices' = Append(IF Len(notices) = NoticeCapacity THEN Tail(notices) ELSE notices, active')
    /\ commitBases' = Append(commitBases, candidates[candidate].base)
    /\ UNCHANGED <<handles, calls, tasks, cleaned>>

FindService(client) ==
    /\ active > 0
    /\ handles' = [handles EXCEPT ![client] = active]
    /\ UNCHANGED <<active, candidates, calls, tasks, retiring, cleaned, notices, commitBases>>

AdmitCall(client) ==
    /\ calls[client] = 0
    /\ handles[client] > 0 /\ handles[client] = active
    /\ calls' = [calls EXCEPT ![client] = handles[client]]
    /\ UNCHANGED <<active, candidates, handles, tasks, retiring, cleaned, notices, commitBases>>

FinishCall(client) ==
    /\ calls[client] > 0
    /\ calls' = [calls EXCEPT ![client] = 0]
    /\ UNCHANGED <<active, candidates, handles, tasks, retiring, cleaned, notices, commitBases>>

StartTask(client) ==
    /\ tasks[client] = 0
    /\ calls[client] > 0 /\ calls[client] = active
    /\ tasks' = [tasks EXCEPT ![client] = calls[client]]
    /\ UNCHANGED <<active, candidates, handles, calls, retiring, cleaned, notices, commitBases>>

FinishTask(client) ==
    /\ tasks[client] > 0
    /\ tasks' = [tasks EXCEPT ![client] = 0]
    /\ UNCHANGED <<active, candidates, handles, calls, retiring, cleaned, notices, commitBases>>

Reap(revision) ==
    /\ revision \in retiring
    /\ \A client \in Clients : calls[client] # revision /\ tasks[client] # revision
    /\ retiring' = retiring \ {revision}
    /\ cleaned' = cleaned \cup {revision}
    /\ UNCHANGED <<active, candidates, handles, calls, tasks, notices, commitBases>>

Next ==
    \/ \E candidate \in Candidates :
        Prepare(candidate) \/ StartStage(candidate) \/ Ready(candidate)
        \/ Cancel(candidate) \/ Reject(candidate) \/ Commit(candidate)
    \/ \E client \in Clients : FindService(client) \/ AdmitCall(client) \/ FinishCall(client) \/ StartTask(client) \/ FinishTask(client)
    \/ \E revision \in 1..MaxRevision : Reap(revision)
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ active \in Revisions
    /\ candidates \in [Candidates -> [phase : {"idle", "preparing", "ready"},
                                      base : Revisions, started : 0..StartupStages,
                                      cancelled : BOOLEAN]]
    /\ handles \in [Clients -> Revisions]
    /\ calls \in [Clients -> Revisions]
    /\ tasks \in [Clients -> Revisions]
    /\ retiring \subseteq 1..MaxRevision
    /\ cleaned \subseteq 1..MaxRevision
    /\ notices \in Seq(Revisions)
    /\ commitBases \in Seq(Revisions)

RevisionPartition ==
    /\ retiring \cup cleaned = 1..(active - 1)
    /\ retiring \cap cleaned = {}

CurrentBaseOnly ==
    /\ Len(commitBases) = active
    /\ \A revision \in 1..active : commitBases[revision] = revision - 1

NoReapWhileBusy ==
    \A client \in Clients : calls[client] \notin cleaned /\ tasks[client] \notin cleaned

RetirementIsBounded == Cardinality(retiring) <= RetirementLimit

NoticesFollowCommit ==
    /\ Len(notices) = (IF active < NoticeCapacity THEN active ELSE NoticeCapacity)
    /\ \A index \in 1..Len(notices) : notices[index] = active - Len(notices) + index

AdmissionUsesCurrent ==
    [] [\A client \in Clients :
        /\ (calls[client] = 0 /\ calls'[client] # 0) => calls'[client] = active
        /\ (tasks[client] = 0 /\ tasks'[client] # 0) => tasks'[client] = active
    ]_vars

StartupUsesCurrent ==
    [] [ \A candidate \in Candidates :
        /\ candidates'[candidate].started > candidates[candidate].started =>
            /\ candidates[candidate].phase = "preparing"
            /\ candidates[candidate].base = active
        /\ (candidates'[candidate].phase = "ready" /\ candidates[candidate].phase # "ready") =>
            /\ candidates[candidate].base = active
            /\ candidates[candidate].started = StartupStages
    ]_vars

CancelledCandidateCannotAdvance ==
    [] [ \A candidate \in Candidates :
        candidates[candidate].cancelled =>
            \/ candidates'[candidate] = candidates[candidate]
            \/ (candidates'[candidate] = Idle /\ active' = active)
    ]_vars

=============================================================================
