------------------------- MODULE MessageRetention -------------------------
EXTENDS Naturals, Sequences

CONSTANTS Topics, TopicCapacity, ScopeCapacity, ByteCapacity, MaxMessages
VARIABLES journal, dropped, cursor, history

vars == <<journal, dropped, cursor, history>>
Message == [topic : Topics, sequence : 1..MaxMessages, size : 1..ByteCapacity]

Init ==
    /\ journal = <<>>
    /\ dropped = [topic \in Topics |-> 0]
    /\ cursor = [topic \in Topics |-> 0]
    /\ history = <<>>

ForTopic(records, topic) == SelectSeq(records, LAMBDA record : record.topic = topic)
Contains(records, record) == \E index \in DOMAIN records : records[index] = record

LastSequence(records, otherwise) ==
    IF records = <<>> THEN otherwise ELSE records[Len(records)].sequence

RECURSIVE Bytes(_)
Bytes(records) == IF records = <<>> THEN 0 ELSE Head(records).size + Bytes(Tail(records))

MakeTopicRoom(records, topic) ==
    LET matching == ForTopic(records, topic)
    IN IF Len(matching) < TopicCapacity THEN records
       ELSE SelectSeq(records, LAMBDA record : record # Head(matching))

RECURSIVE MakeScopeRoom(_, _)
MakeScopeRoom(records, size) ==
    IF Len(records) < ScopeCapacity /\ Bytes(records) + size <= ByteCapacity THEN records
    ELSE MakeScopeRoom(Tail(records), size)

Publish(topic, size) ==
    /\ Len(history) < MaxMessages
    /\ size <= ByteCapacity
    /\ LET next == [topic |-> topic,
                    sequence |-> LastSequence(ForTopic(journal, topic), dropped[topic]) + 1,
                    size |-> size]
           kept == MakeScopeRoom(MakeTopicRoom(journal, topic), size)
           lost == SelectSeq(journal, LAMBDA record : ~Contains(kept, record))
       IN /\ journal' = Append(kept, next)
          /\ history' = Append(history, next)
          /\ dropped' = [name \in Topics |-> LastSequence(ForTopic(lost, name), dropped[name])]
    /\ UNCHANGED cursor

Unread(records, topic) ==
    SelectSeq(ForTopic(records, topic), LAMBDA record : record.sequence > cursor[topic])

ReadResult(topic) ==
    LET records == Unread(journal, topic)
        lagged == dropped[topic] > cursor[topic]
        advance == IF lagged THEN dropped[topic] ELSE cursor[topic]
    IN [records |-> records, lagged |-> lagged, through |-> LastSequence(records, advance)]

Read(topic) ==
    /\ cursor' = [cursor EXCEPT ![topic] = ReadResult(topic).through]
    /\ UNCHANGED <<journal, dropped, history>>

Next ==
    \/ \E topic \in Topics, size \in 1..ByteCapacity : Publish(topic, size)
    \/ \E topic \in Topics : Read(topic)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ journal \in Seq(Message)
    /\ dropped \in [Topics -> 0..MaxMessages]
    /\ cursor \in [Topics -> 0..MaxMessages]
    /\ history \in Seq(Message)

HistoryIsBounded ==
    /\ Len(journal) <= ScopeCapacity
    /\ Bytes(journal) <= ByteCapacity
    /\ \A topic \in Topics : Len(ForTopic(journal, topic)) <= TopicCapacity

JournalPreservesTopicOrder ==
    /\ journal = SelectSeq(history, LAMBDA record : Contains(journal, record))
    /\ \A topic \in Topics :
        LET admitted == ForTopic(history, topic)
        IN /\ \A index \in DOMAIN admitted : admitted[index].sequence = index
           /\ dropped[topic] \in 0..Len(admitted)
           /\ ForTopic(journal, topic) = SubSeq(admitted, dropped[topic] + 1, Len(admitted))

ReadAccountsForMissingMessages ==
    \A topic \in Topics :
        LET expected == Unread(history, topic)
            result == ReadResult(topic)
            missing == Len(expected) - Len(result.records)
        IN /\ missing >= 0
           /\ result.records = SubSeq(expected, missing + 1, Len(expected))
           /\ result.lagged = (missing > 0)
           /\ result.through = LastSequence(expected, cursor[topic])

=============================================================================
