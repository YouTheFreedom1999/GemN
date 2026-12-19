------------------------------- MODULE GemN --------------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Widths, Fault

\* Two domains. One slot at B, two packets from A. Times are simulation ticks.
A == "A"
B == "B"
Domains == {A, B}
Delay == 7
Service == 3
Stop == 35      \* Exclusive. The last credit arrives at tick 34.
Message(d, t) == [dst |-> d, due |-> t + Delay]

VARIABLES width, limit, now, outbox, inbox, credit, releaseAt, sent, trace
vars == <<width, limit, now, outbox, inbox, credit, releaseAt, sent, trace>>

Init ==
    /\ width \in Widths
    /\ limit = width
    /\ now = [d \in Domains |-> 0]
    /\ outbox = {}
    /\ inbox = {}
    /\ credit = 1
    /\ releaseAt = 0   \* 0 denotes an empty slot.
    /\ sent = 0
    /\ trace = <<>>

\* Framework. A worker processes its next tick inside a half-open window.
Ready(d) == {m \in inbox : m.dst = d /\ m.due = now[d]}
Step(d) ==
    /\ now[d] < limit
    /\ now' = [now EXCEPT ![d] = @ + 1]
    /\ inbox' = inbox \ Ready(d)
    /\ UNCHANGED <<width, limit>>

\* User model. A can spend an arriving credit in the very same tick.
Sender ==
    LET t == now[A]
        available == credit + Cardinality(Ready(A))
        send == available > 0 /\ sent < 2
        received == IF Ready(A) = {} THEN trace ELSE Append(trace, <<"credit", t>>)
    IN
    /\ Step(A)
    /\ credit' = IF send /\ Fault # "forgetDebit" THEN available - 1 ELSE available
    /\ sent' = IF send THEN sent + 1 ELSE sent
    /\ outbox' = IF send THEN outbox \cup {Message(B, t)} ELSE outbox
    /\ trace' = IF send THEN Append(received, <<"send", t>>) ELSE received
    /\ UNCHANGED releaseAt

Receiver ==
    LET t == now[B]
        receive == Ready(B) # {}
        release == releaseAt # 0 /\ releaseAt = t
    IN
    /\ Step(B)
    /\ releaseAt' = IF receive THEN t + Service ELSE IF release THEN 0 ELSE releaseAt
    /\ outbox' = IF release THEN outbox \cup {Message(A, t)} ELSE outbox
    /\ trace' = IF receive THEN Append(trace, <<"receive", t>>)
                ELSE IF release THEN Append(trace, <<"release", t>>) ELSE trace
    /\ UNCHANGED <<credit, sent>>

\* Framework. Exchange transfers ownership, normally preserving the due time.
Import(m) == IF Fault = "earlyCredit" /\ m.dst = A
             THEN [m EXCEPT !.due = limit] ELSE m
AtBarrier == \A d \in Domains : now[d] = limit
Exchange ==
    /\ AtBarrier /\ limit < Stop
    /\ inbox' = inbox \cup {Import(m) : m \in outbox}
    /\ outbox' = {}
    /\ limit' = IF limit + width > Stop THEN Stop ELSE limit + width
    /\ UNCHANGED <<width, now, credit, releaseAt, sent, trace>>

Done == AtBarrier /\ limit = Stop
Next == Sender \/ Receiver \/ Exchange \/ (Done /\ UNCHANGED vars)

\* Kernel safety: neither a buffered nor a queued message is past due.
NoLate == \A m \in outbox \cup inbox : now[m.dst] <= m.due
\* Protocol safety: the only slot is either available, occupied or in transit.
OneSlot ==
    credit + Cardinality(outbox) + Cardinality(inbox)
           + (IF releaseAt = 0 THEN 0 ELSE 1) = 1
\* An independent serial oracle, specific to this causally ordered scenario.
Expected == << <<"send", 0>>, <<"receive", 7>>, <<"release", 10>>, <<"credit", 17>>,
               <<"send", 17>>, <<"receive", 24>>, <<"release", 27>>, <<"credit", 34>> >>
OnTime == Len(trace) <= Len(Expected) /\ trace = SubSeq(Expected, 1, Len(trace))
Complete == Done => (trace = Expected /\ credit = 1 /\ sent = 2)
=============================================================================
