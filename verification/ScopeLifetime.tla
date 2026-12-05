--------------------------- MODULE ScopeLifetime ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Names, Tickets, MaxIncarnation, ScopeLimit, PreparationLimit,
          DefaultScopeLimit, ScopePreparationLimits
VARIABLES scopes, preparations

vars == <<scopes, preparations>>
Epochs == 0..MaxIncarnation
Phases == {"absent", "open", "closing", "purging"}
Stages == {"idle", "preparing", "ready"}
EmptyScope == [phase |-> "absent", epoch |-> 0, active |-> FALSE,
               busy |-> FALSE, retired |-> FALSE,
               explicit |-> FALSE, limit |-> DefaultScopeLimit]
Idle == [stage |-> "idle", name |-> CHOOSE name \in Names : TRUE, epoch |-> 0]
LiveScopes == {name \in Names : scopes[name].phase # "absent"}
LivePreparations == {ticket \in Tickets : preparations[ticket].stage # "idle"}
Reservations(name) == {ticket \in LivePreparations : preparations[ticket].name = name}

CanOpen(name) ==
    /\ scopes[name].phase = "absent"
    /\ Cardinality(LiveScopes) < ScopeLimit
    /\ scopes[name].epoch < MaxIncarnation

Init ==
    /\ scopes = [name \in Names |-> EmptyScope]
    /\ preparations = [ticket \in Tickets |-> Idle]

Open(name, limit) ==
    /\ CanOpen(name)
    /\ scopes' = [scopes EXCEPT ![name] =
        [EmptyScope EXCEPT !.phase = "open", !.epoch = scopes[name].epoch + 1,
                           !.explicit = TRUE, !.limit = limit]]
    /\ UNCHANGED preparations

Reserve(name, ticket) ==
    /\ preparations[ticket] = Idle
    /\ Cardinality(LivePreparations) < PreparationLimit
    /\ Cardinality(Reservations(name)) < scopes[name].limit
    /\ (scopes[name].phase = "open" \/ CanOpen(name))
    /\ scopes' = IF scopes[name].phase = "open" THEN scopes
                 ELSE [scopes EXCEPT ![name].phase = "open", ![name].epoch = @ + 1]
    /\ preparations' = [preparations EXCEPT ![ticket] =
        [stage |-> "preparing", name |-> name, epoch |-> scopes'[name].epoch]]

Ready(ticket) ==
    /\ preparations[ticket].stage = "preparing"
    /\ scopes[preparations[ticket].name].phase = "open"
    /\ preparations' = [preparations EXCEPT ![ticket].stage = "ready"]
    /\ UNCHANGED scopes

Discard(ticket) ==
    /\ ticket \in LivePreparations
    /\ preparations' = [preparations EXCEPT ![ticket] = Idle]
    /\ UNCHANGED scopes

Commit(ticket) ==
    LET view == preparations[ticket]
    IN /\ view.stage = "ready"
       /\ scopes[view.name].phase = "open"
       /\ scopes[view.name].epoch = view.epoch
       /\ preparations' = [preparations EXCEPT ![ticket] = Idle]
       /\ scopes' = [scopes EXCEPT ![view.name].active = TRUE]

Vacate(name) ==
    /\ scopes[name].phase = "open"
    /\ ~scopes[name].explicit
    /\ ~scopes[name].active
    /\ Reservations(name) = {}
    /\ scopes' = [scopes EXCEPT ![name].phase = "absent"]
    /\ UNCHANGED preparations

Admit(name) ==
    /\ scopes[name].phase = "open"
    /\ scopes[name].active
    /\ ~scopes[name].busy
    /\ scopes' = [scopes EXCEPT ![name].busy = TRUE]
    /\ UNCHANGED preparations

FinishWork(name) ==
    /\ scopes[name].busy
    /\ scopes' = [scopes EXCEPT ![name].busy = FALSE]
    /\ UNCHANGED preparations

Close(name) ==
    /\ scopes[name].phase = "open"
    /\ scopes' = [scopes EXCEPT ![name].phase = "closing",
                                 ![name].retired = scopes[name].active,
                                 ![name].active = FALSE]
    /\ UNCHANGED preparations

Collect(name) ==
    /\ scopes[name].retired
    /\ ~scopes[name].busy
    /\ scopes' = [scopes EXCEPT ![name].retired = FALSE]
    /\ UNCHANGED preparations

BeginPurge(name) ==
    /\ scopes[name].phase = "closing"
    /\ ~scopes[name].retired
    /\ Reservations(name) = {}
    /\ scopes' = [scopes EXCEPT ![name].phase = "purging"]
    /\ UNCHANGED preparations

FinishPurge(name) ==
    /\ scopes[name].phase = "purging"
    /\ scopes' = [scopes EXCEPT ![name] = [EmptyScope EXCEPT !.epoch = scopes[name].epoch]]
    /\ UNCHANGED preparations

Next ==
    \/ \E name \in Names, limit \in ScopePreparationLimits : Open(name, limit)
    \/ \E name \in Names, ticket \in Tickets : Reserve(name, ticket)
    \/ \E ticket \in Tickets : Ready(ticket) \/ Discard(ticket) \/ Commit(ticket)
    \/ \E name \in Names :
        Vacate(name) \/ Admit(name) \/ FinishWork(name) \/ Close(name)
        \/ Collect(name) \/ BeginPurge(name) \/ FinishPurge(name)
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ scopes \in [Names -> [phase : Phases, epoch : Epochs, active : BOOLEAN,
                             busy : BOOLEAN, retired : BOOLEAN,
                             explicit : BOOLEAN, limit : ScopePreparationLimits]]
    /\ preparations \in [Tickets -> [stage : Stages, name : Names, epoch : Epochs]]

BudgetsHold ==
    /\ Cardinality(LiveScopes) <= ScopeLimit
    /\ Cardinality(LivePreparations) <= PreparationLimit
    /\ \A name \in Names : Cardinality(Reservations(name)) <= scopes[name].limit

ScopePolicyFollowsIncarnation ==
    [] [ \A name \in Names :
        LET before == scopes[name]
            after == scopes'[name]
        IN /\ (before.phase # "absent" /\ after.phase # "absent") =>
                  /\ before.epoch = after.epoch
                  /\ before.limit = after.limit
                  /\ before.explicit = after.explicit
           /\ (before.explicit /\ after.phase = "absent") => before.phase = "purging"
    ]_vars

ScopeRemainsUntilWorkDrains ==
    /\ \A name \in Names :
        /\ scopes[name].active => scopes[name].phase = "open"
        /\ scopes[name].busy => scopes[name].active \/ scopes[name].retired
        /\ scopes[name].retired => scopes[name].phase = "closing"
    /\ \A ticket \in LivePreparations :
        LET view == preparations[ticket]
        IN /\ scopes[view.name].epoch = view.epoch
           /\ scopes[view.name].phase \in {"open", "closing"}

NoAdmissionAfterClose ==
    [] [ /\ \A name \in Names :
            (~scopes[name].busy /\ scopes'[name].busy) => scopes[name].phase = "open"
         /\ \A ticket \in Tickets :
            (preparations[ticket] = Idle /\ preparations'[ticket] # Idle)
            => scopes[preparations'[ticket].name].phase \in {"absent", "open"}
    ]_vars

=============================================================================
