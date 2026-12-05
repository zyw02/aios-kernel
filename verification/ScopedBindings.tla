--------------------------- MODULE ScopedBindings --------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Names, MaxIncarnation, MaxRevision
VARIABLES scopes, registry, handle, call

vars == <<scopes, registry, handle, call>>
Incarnations == 0..MaxIncarnation
Revisions == 0..MaxRevision
Phases == {"absent", "open", "closing"}
DefaultName == CHOOSE name \in Names : TRUE
NoRegistry == [scope |-> DefaultName, epoch |-> 0, revision |-> 0]
NoBinding == [scope |-> DefaultName, epoch |-> 0, activation |-> 0]
Empty == [phase |-> "absent", epoch |-> 0, revision |-> 0, activation |-> 0]

Init ==
    /\ scopes = [name \in Names |-> Empty]
    /\ registry = NoRegistry
    /\ handle = NoBinding
    /\ call = NoBinding

Open(name) ==
    /\ scopes[name].phase = "absent"
    /\ scopes[name].epoch < MaxIncarnation
    /\ scopes' = [scopes EXCEPT ![name].phase = "open", ![name].epoch = @ + 1]
    /\ UNCHANGED <<registry, handle, call>>

Commit(name, retain) ==
    LET scope == scopes[name]
        next == scope.revision + 1
    IN /\ scope.phase = "open"
       /\ scope.revision < MaxRevision
       /\ (retain => scope.activation # 0)
       /\ scopes' = [scopes EXCEPT ![name].revision = next,
                        ![name].activation = IF retain THEN @ ELSE next]
       /\ UNCHANGED <<registry, handle, call>>

Close(name) ==
    /\ scopes[name].phase = "open"
    /\ scopes' = [scopes EXCEPT ![name].phase = "closing"]
    /\ UNCHANGED <<registry, handle, call>>

Reclaim(name) ==
    /\ scopes[name].phase = "closing"
    /\ (call = NoBinding \/ call.scope # name)
    /\ scopes' = [scopes EXCEPT ![name] = [Empty EXCEPT !.epoch = scopes[name].epoch]]
    /\ UNCHANGED <<registry, handle, call>>

Observe(name) ==
    /\ scopes[name].phase = "open"
    /\ registry' = [scope |-> name, epoch |-> scopes[name].epoch,
                    revision |-> scopes[name].revision]
    /\ UNCHANGED <<scopes, handle, call>>

Serving(name) == scopes[name].phase = "open" /\ scopes[name].activation # 0

CurrentBinding(name) ==
    [scope |-> name, epoch |-> scopes[name].epoch,
     activation |-> scopes[name].activation]

Lookup ==
    LET name == registry.scope
        scope == scopes[name]
    IN /\ handle = NoBinding
       /\ Serving(name)
       /\ registry.epoch = scope.epoch
       /\ registry.revision = scope.revision
       /\ handle' = CurrentBinding(name)
       /\ UNCHANGED <<scopes, registry, call>>

ForgetHandle ==
    /\ handle # NoBinding
    /\ handle' = NoBinding
    /\ UNCHANGED <<scopes, registry, call>>

Admit ==
    /\ call = NoBinding
    /\ Serving(handle.scope)
    /\ handle = CurrentBinding(handle.scope)
    /\ call' = handle
    /\ UNCHANGED <<scopes, registry, handle>>

FinishCall ==
    /\ call # NoBinding
    /\ call' = NoBinding
    /\ UNCHANGED <<scopes, registry, handle>>

Next ==
    \/ \E name \in Names:
         Open(name) \/ Commit(name, FALSE) \/ Commit(name, TRUE)
         \/ Close(name) \/ Reclaim(name) \/ Observe(name)
    \/ Lookup \/ ForgetHandle \/ Admit \/ FinishCall
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

RegistryRecords == [scope : Names, epoch : Incarnations, revision : Revisions]
BindingRecords == [scope : Names, epoch : Incarnations, activation : Revisions]

TypeOK ==
    /\ scopes \in [Names -> [phase : Phases, epoch : Incarnations,
                              revision : Revisions, activation : Revisions]]
    /\ registry \in RegistryRecords
    /\ handle \in BindingRecords
    /\ call \in BindingRecords

CallsPinTheirScope ==
    IF call = NoBinding THEN TRUE
    ELSE /\ scopes[call.scope].phase # "absent"
         /\ scopes[call.scope].epoch = call.epoch
         /\ scopes[call.scope].revision >= call.activation

OnlyCurrentSnapshotIssuesHandles ==
    [] [ (handle = NoBinding /\ handle' # NoBinding) =>
          LET name == handle'.scope
              scope == scopes[name]
          IN /\ registry = [scope |-> name, epoch |-> scope.epoch,
                             revision |-> scope.revision]
             /\ Serving(name)
             /\ handle' = CurrentBinding(name)
    ]_vars

OnlyCurrentBindingAdmitsCalls ==
    [] [ (call = NoBinding /\ call' # NoBinding) =>
          /\ Serving(call'.scope)
          /\ call' = handle
          /\ call' = CurrentBinding(call'.scope)
    ]_vars

OneScopeChangesAtATime ==
    [] [ Cardinality({name \in Names : scopes[name] # scopes'[name]}) <= 1 ]_vars

=============================================================================
