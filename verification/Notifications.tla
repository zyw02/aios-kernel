--------------------------- MODULE Notifications ---------------------------
EXTENDS Naturals, Sequences

CONSTANTS MaxRevision, MaxMessages, Capacity
VARIABLES revision, birth, live, publisher, subscriber, cursor,
          journal, dropped, history, receipt

vars == <<revision, birth, live, publisher, subscriber, cursor,
          journal, dropped, history, receipt>>
Revisions == 0..MaxRevision
Numbers == 0..MaxMessages
Message == [sequence : Numbers, revision : Revisions]
NoMessage == [sequence |-> 0, revision |-> 0]
NoReceipt == [birth |-> 0, after |-> 0, lagged |-> FALSE, records |-> <<>>]

Init ==
    /\ revision = 1
    /\ birth = 1
    /\ live = TRUE
    /\ publisher = 0
    /\ subscriber = 0
    /\ cursor = 0
    /\ journal = <<>>
    /\ dropped = NoMessage
    /\ history = <<>>
    /\ receipt = NoReceipt

ChangeInstance(nowLive) ==
    /\ revision < MaxRevision
    /\ nowLive \/ live
    /\ revision' = revision + 1
    /\ birth' = IF nowLive THEN revision' ELSE birth
    /\ live' = nowLive
    /\ UNCHANGED <<publisher, subscriber, cursor, journal, dropped, history, receipt>>

CommitWithoutReplacement ==
    /\ revision < MaxRevision
    /\ revision' = revision + 1
    /\ UNCHANGED <<birth, live, publisher, subscriber, cursor, journal, dropped, history, receipt>>

GetPublisher ==
    /\ live
    /\ publisher' = birth
    /\ UNCHANGED <<revision, birth, live, subscriber, cursor, journal, dropped, history, receipt>>

Subscribe ==
    /\ live
    /\ subscriber' = birth
    /\ cursor' = 0
    /\ UNCHANGED <<revision, birth, live, publisher, journal, dropped, history, receipt>>

Publish ==
    /\ live /\ publisher = birth
    /\ Len(history) < MaxMessages
    /\ LET next == [sequence |-> Len(history) + 1, revision |-> revision]
       IN /\ journal' = Append(IF Len(journal) = Capacity THEN Tail(journal) ELSE journal, next)
          /\ dropped' = IF Len(journal) = Capacity THEN Head(journal) ELSE dropped
          /\ history' = Append(history, next)
    /\ UNCHANGED <<revision, birth, live, publisher, subscriber, cursor, receipt>>

Eligible(record, since, after) == record.revision >= since /\ record.sequence > after

Read ==
    /\ live /\ subscriber = birth
    /\ LET retained == SelectSeq(journal, LAMBDA record : Eligible(record, subscriber, cursor))
       IN /\ receipt' = [birth |-> subscriber, after |-> cursor,
                          lagged |-> Eligible(dropped, subscriber, cursor), records |-> retained]
          /\ cursor' = IF retained = <<>> THEN cursor ELSE retained[Len(retained)].sequence
    /\ UNCHANGED <<revision, birth, live, publisher, subscriber, journal, dropped, history>>

Next ==
    \/ \E nowLive \in BOOLEAN : ChangeInstance(nowLive)
    \/ CommitWithoutReplacement \/ GetPublisher \/ Subscribe \/ Publish \/ Read
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ revision \in 1..MaxRevision
    /\ birth \in 1..revision
    /\ live \in BOOLEAN
    /\ publisher \in Revisions
    /\ subscriber \in Revisions
    /\ cursor \in Numbers
    /\ journal \in Seq(Message)
    /\ dropped \in Message
    /\ history \in Seq(Message)
    /\ receipt \in [birth : Revisions, after : Numbers, lagged : BOOLEAN, records : Seq(Message)]

BoundedHistory ==
    /\ Len(journal) <= Capacity
    /\ journal = SubSeq(history, Len(history) - Len(journal) + 1, Len(history))

PublicationUsesCurrentInstance ==
    [] [ Len(history') > Len(history) => (live /\ publisher = birth) ]_vars

ReadIsOrderedWithExplicitGap ==
    [] [ receipt' # receipt =>
        /\ live /\ subscriber = birth
        /\ LET expected == SelectSeq(history, LAMBDA record : Eligible(record, subscriber, cursor))
               delivered == receipt'.records
           IN /\ Len(delivered) <= Len(expected)
              /\ delivered = SubSeq(expected, Len(expected) - Len(delivered) + 1, Len(expected))
              /\ receipt'.lagged = (Len(delivered) < Len(expected))
    ]_vars

=============================================================================
