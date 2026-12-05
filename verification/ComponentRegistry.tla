----------------------- MODULE ComponentRegistry ------------------------
EXTENDS Naturals

CONSTANTS Components, AssemblySlots, MaxRegistration
VARIABLES registry, registration, assemblies

vars == <<registry, registration, assemblies>>
Revisions == 0..MaxRegistration
Phases == {"empty", "planned", "prepared", "live", "retiring"}
Protected == {"prepared", "live", "retiring"}
NoSelection == [c \in Components |-> 0]
Empty == [phase |-> "empty", selected |-> NoSelection]
Batches == (SUBSET Components) \ {{}}

Init ==
    /\ registry = NoSelection
    /\ registration = 0
    /\ assemblies = [slot \in AssemblySlots |-> Empty]

Current(selection) ==
    \A c \in Components : selection[c] = 0 \/ selection[c] = registry[c]

Register(batch) ==
    /\ registration < MaxRegistration
    /\ \A c \in batch : registry[c] = 0
    /\ registration' = registration + 1
    /\ registry' = [c \in Components |->
        IF c \in batch THEN registration' ELSE registry[c]]
    /\ UNCHANGED assemblies

Unregister(batch) ==
    /\ \A c \in batch : registry[c] # 0
    /\ \A slot \in AssemblySlots :
        assemblies[slot].phase \in Protected =>
            \A c \in batch : assemblies[slot].selected[c] = 0
    /\ registry' = [c \in Components |-> IF c \in batch THEN 0 ELSE registry[c]]
    /\ UNCHANGED <<registration, assemblies>>

Plan(slot, selected) ==
    /\ assemblies[slot] = Empty
    /\ \A c \in selected : registry[c] # 0
    /\ assemblies' = [assemblies EXCEPT ![slot] =
        [phase |-> "planned",
         selected |-> [c \in Components |-> IF c \in selected THEN registry[c] ELSE 0]]]
    /\ UNCHANGED <<registry, registration>>

Prepare(slot) ==
    /\ assemblies[slot].phase = "planned"
    /\ Current(assemblies[slot].selected)
    /\ assemblies' = [assemblies EXCEPT ![slot].phase = "prepared"]
    /\ UNCHANGED <<registry, registration>>

Commit(slot) ==
    /\ assemblies[slot].phase = "prepared"
    /\ assemblies' = [assemblies EXCEPT ![slot].phase = "live"]
    /\ UNCHANGED <<registry, registration>>

Retire(slot) ==
    /\ assemblies[slot].phase = "live"
    /\ assemblies' = [assemblies EXCEPT ![slot].phase = "retiring"]
    /\ UNCHANGED <<registry, registration>>

Release(slot) ==
    /\ assemblies[slot].phase \in {"planned", "prepared", "retiring"}
    /\ assemblies' = [assemblies EXCEPT ![slot] = Empty]
    /\ UNCHANGED <<registry, registration>>

Next ==
    \/ \E batch \in Batches : Register(batch) \/ Unregister(batch)
    \/ \E slot \in AssemblySlots :
        \/ \E selected \in Batches : Plan(slot, selected)
        \/ Prepare(slot) \/ Commit(slot) \/ Retire(slot) \/ Release(slot)
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ registration \in Revisions
    /\ registry \in [Components -> 0..registration]
    /\ assemblies \in [AssemblySlots -> [phase : Phases, selected : [Components -> 0..registration]]]

OutstandingWorkRetainsItsRegistration ==
    \A slot \in AssemblySlots :
        assemblies[slot].phase \in Protected => Current(assemblies[slot].selected)

=============================================================================
