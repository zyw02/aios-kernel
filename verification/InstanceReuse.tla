--------------------------- MODULE InstanceReuse ---------------------------
EXTENDS Naturals

CONSTANTS MaxRevision, Candidates
VARIABLES revision, active, pending, retired, stopped, handle, call, task

vars == <<revision, active, pending, retired, stopped, handle, call, task>>
Revisions == 0..MaxRevision
Choices == {"reuse", "replace", "remove"}
NoCandidate == [base |-> 0, choice |-> "idle", pin |-> 0]
NoRetirement == [present |-> FALSE, instance |-> 0, removed |-> FALSE]
NoCall == [view |-> 0, instance |-> 0]
NoTask == [instance |-> 0, cancelled |-> FALSE]

Init ==
    /\ revision = 1
    /\ active = 1
    /\ pending = [id \in Candidates |-> NoCandidate]
    /\ retired = [view \in Revisions |-> NoRetirement]
    /\ stopped = {}
    /\ handle = 0
    /\ call = NoCall
    /\ task = NoTask

Prepare(id, choice) ==
    /\ pending[id] = NoCandidate
    /\ choice = "reuse" => active > 0
    /\ pending' = [pending EXCEPT ![id] =
        [base |-> revision, choice |-> choice, pin |-> IF choice = "reuse" THEN active ELSE 0]]
    /\ UNCHANGED <<revision, active, retired, stopped, handle, call, task>>

Discard(id) ==
    /\ pending[id] # NoCandidate
    /\ pending' = [pending EXCEPT ![id] = NoCandidate]
    /\ UNCHANGED <<revision, active, retired, stopped, handle, call, task>>

Commit(id) ==
    /\ pending[id].base = revision
    /\ revision < MaxRevision
    /\ revision' = revision + 1
    /\ active' = CASE pending[id].choice = "reuse" -> pending[id].pin
                   [] pending[id].choice = "replace" -> revision'
                   [] OTHER -> 0
    /\ retired' = [retired EXCEPT ![revision] =
        [present |-> TRUE, instance |-> active, removed |-> active # 0 /\ active # active']]
    /\ task' = IF task.instance # 0 /\ task.instance = active /\ active # active'
               THEN [task EXCEPT !.cancelled = TRUE]
               ELSE task
    /\ pending' = [pending EXCEPT ![id] = NoCandidate]
    /\ UNCHANGED <<stopped, handle, call>>

Lookup ==
    /\ active > 0
    /\ handle' = active
    /\ UNCHANGED <<revision, active, pending, retired, stopped, call, task>>

Admit ==
    /\ call = NoCall
    /\ handle > 0 /\ handle = active
    /\ call' = [view |-> revision, instance |-> active]
    /\ UNCHANGED <<revision, active, pending, retired, stopped, handle, task>>

Return ==
    /\ call # NoCall
    /\ call' = NoCall
    /\ UNCHANGED <<revision, active, pending, retired, stopped, handle, task>>

StartTask ==
    /\ task = NoTask
    /\ call.view = revision
    /\ task' = [instance |-> call.instance, cancelled |-> FALSE]
    /\ UNCHANGED <<revision, active, pending, retired, stopped, handle, call>>

FinishTask ==
    /\ task # NoTask
    /\ task' = NoTask
    /\ UNCHANGED <<revision, active, pending, retired, stopped, handle, call>>

Reap(view) ==
    LET instance == retired[view].instance
    IN /\ retired[view].present
       /\ call.view # view
       /\ retired[view].removed =>
           /\ task.instance # instance
           /\ \A id \in Candidates : pending[id].pin # instance
           /\ \A other \in Revisions \ {view} : retired[other].instance # instance
       /\ retired' = [retired EXCEPT ![view] = NoRetirement]
       /\ stopped' = IF retired[view].removed THEN stopped \cup {instance} ELSE stopped
       /\ UNCHANGED <<revision, active, pending, handle, call, task>>

Next ==
    \/ \E id \in Candidates :
          (\E choice \in Choices : Prepare(id, choice)) \/ Discard(id) \/ Commit(id)
    \/ \E view \in Revisions : Reap(view)
    \/ Lookup \/ Admit \/ Return \/ StartTask \/ FinishTask
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ revision \in 1..MaxRevision
    /\ active \in 0..revision
    /\ pending \in [Candidates ->
          [base : Revisions, choice : Choices \cup {"idle"}, pin : Revisions]]
    /\ retired \in [Revisions ->
          [present : BOOLEAN, instance : Revisions, removed : BOOLEAN]]
    /\ stopped \subseteq 1..revision
    /\ handle \in Revisions
    /\ call \in [view : Revisions, instance : Revisions]
    /\ task \in [instance : Revisions, cancelled : BOOLEAN]

NothingStopsWhileHeld ==
    stopped \cap ({active, call.instance, task.instance}
        \cup {pending[id].pin : id \in Candidates}
        \cup {retired[view].instance : view \in Revisions}) = {}

OnlyRetiredInstancesCancelTasks ==
    task.instance # 0 => (task.cancelled = (task.instance # active))

HandlesAdmitCurrentInstances ==
    [] [ (call.instance = 0 /\ call'.instance # 0) => (handle = active /\ call'.instance = active) ]_vars

=============================================================================
