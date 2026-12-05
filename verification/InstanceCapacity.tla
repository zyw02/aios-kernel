------------------------- MODULE InstanceCapacity -------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Scopes, Instances, Views, ScopeLimit, KernelLimit
VARIABLES instances, views

vars == <<instances, views>>
NoScope == CHOOSE scope \in Scopes : TRUE
FreeInstance == [phase |-> "free", scope |-> NoScope]
FreeView == [phase |-> "free", scope |-> NoScope, members |-> {}, busy |-> FALSE]
Owners(i) == {v \in Views : i \in views[v].members}
Charged == {i \in Instances : instances[i].phase # "free"}
InScope(scope) == {i \in Charged : instances[i].scope = scope}
ActiveViews(scope) == {v \in Views : views[v].phase = "active" /\ views[v].scope = scope}
ActiveMembers(scope) == UNION {views[v].members : v \in ActiveViews(scope)}

Init ==
    /\ instances = [i \in Instances |-> FreeInstance]
    /\ views = [v \in Views |-> FreeView]

Reserve(v, scope, reused, fresh) ==
    /\ views[v] = FreeView
    /\ reused \subseteq ActiveMembers(scope)
    /\ fresh \subseteq Instances \ Charged
    /\ Cardinality(Charged \cup fresh) <= KernelLimit
    /\ Cardinality(InScope(scope) \cup fresh) <= ScopeLimit
    /\ instances' = [i \in Instances |->
        IF i \in fresh THEN [phase |-> "reserved", scope |-> scope] ELSE instances[i]]
    /\ views' = [views EXCEPT ![v] =
        [phase |-> "preparing", scope |-> scope, members |-> reused \cup fresh, busy |-> FALSE]]

Start(v, i) ==
    /\ views[v].phase = "preparing"
    /\ i \in views[v].members
    /\ instances[i].phase = "reserved"
    /\ instances' = [instances EXCEPT ![i].phase = "running"]
    /\ UNCHANGED views

Publish(v) ==
    /\ views[v].phase = "preparing"
    /\ \A i \in views[v].members : instances[i].phase = "running"
    /\ views' = [w \in Views |->
        IF w = v THEN [views[w] EXCEPT !.phase = "active"]
        ELSE IF w \in ActiveViews(views[v].scope) THEN [views[w] EXCEPT !.phase = "retiring"]
        ELSE views[w]]
    /\ UNCHANGED instances

Retire(v) ==
    /\ views[v].phase = "active"
    /\ views' = [views EXCEPT ![v].phase = "retiring"]
    /\ UNCHANGED instances

Admit(v) ==
    /\ views[v].phase = "active"
    /\ ~views[v].busy
    /\ views' = [views EXCEPT ![v].busy = TRUE]
    /\ UNCHANGED instances

FinishCall(v) ==
    /\ views[v].busy
    /\ views' = [views EXCEPT ![v].busy = FALSE]
    /\ UNCHANGED instances

ReleaseView(v) ==
    /\ views[v].phase \in {"preparing", "retiring"}
    /\ ~views[v].busy
    /\ instances' = [i \in Instances |->
        IF Owners(i) = {v} THEN [instances[i] EXCEPT !.phase = "releasing"]
        ELSE instances[i]]
    /\ views' = [views EXCEPT ![v] = FreeView]

FinishRelease(i) ==
    /\ instances[i].phase = "releasing"
    /\ instances' = [instances EXCEPT ![i] = FreeInstance]
    /\ UNCHANGED views

Next ==
    \/ \E v \in Views, scope \in Scopes :
        \E reused \in SUBSET ActiveMembers(scope), fresh \in SUBSET (Instances \ Charged) :
            Reserve(v, scope, reused, fresh)
    \/ \E v \in Views :
        \/ \E i \in Instances : Start(v, i)
        \/ Publish(v) \/ Retire(v) \/ Admit(v) \/ FinishCall(v) \/ ReleaseView(v)
    \/ \E i \in Instances : FinishRelease(i)
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ instances \in [Instances -> [phase : {"free", "reserved", "running", "releasing"}, scope : Scopes]]
    /\ views \in [Views ->
        [phase : {"free", "preparing", "active", "retiring"}, scope : Scopes,
         members : SUBSET Instances, busy : BOOLEAN]]

BudgetsHold ==
    /\ Cardinality(Charged) <= KernelLimit
    /\ \A scope \in Scopes : Cardinality(InScope(scope)) <= ScopeLimit

ViewsUseChargedInstances ==
    /\ \A v \in Views :
        /\ views[v].members \subseteq InScope(views[v].scope)
        /\ \A i \in views[v].members :
            /\ instances[i].phase \in {"reserved", "running"}
            /\ views[v].phase \in {"active", "retiring"} => instances[i].phase = "running"
    /\ \A i \in Instances :
        (instances[i].phase \in {"reserved", "running"}) <=> Owners(i) # {}

ReleaseFollowsLastView ==
    [] [ \A i \in Instances :
        (i \in Charged /\ instances'[i].phase = "free") =>
            /\ instances[i].phase = "releasing"
            /\ Owners(i) = {}
    ]_vars

=============================================================================
