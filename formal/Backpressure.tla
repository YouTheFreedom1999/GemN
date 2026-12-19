--------------------------- MODULE Backpressure ----------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault

\* At most three packets. Source queue depth 2. Each packet takes two ticks
\* on the wire, then seven in propagation. Receiver credits return in three.
\* All 54 request patterns also run in tests/components.rs.
Pairs == {p \in (1..4) \X (2..15) : p[1] < p[2]}
Patterns == {<<0,b>> : b \in 1..4} \cup {<<0,p[1],p[2]>> : p \in Pairs}
Stop == 28
VARIABLES input, t, waiting, sent, received, freeAt, retryAt, credit
vars == <<input,t,waiting,sent,received,freeAt,retryAt,credit>>

Init ==
    /\ input \in Patterns
    /\ t = 0
    /\ waiting = <<>>
    /\ sent = <<>>
    /\ received = <<>>
    /\ freeAt = 0
    /\ retryAt = 0
    /\ credit = 2

\* One edge. An input arrives, a credit returns, or the serializer wakes us.
\* If the link refuses a packet, its owner retains both data and credit.
Edge ==
    LET offers == {i \in DOMAIN input : input[i] = t}
        queue == IF offers = {} THEN waiting
                 ELSE Append(waiting, CHOOSE i \in offers : TRUE)
        refunds == {i \in DOMAIN sent : sent[i].at + 12 = t}
        arrivals == {i \in DOMAIN sent : sent[i].at + 9 = t}
        available == credit + Cardinality(refunds)
        wake == offers # {} \/ refunds # {} \/ (retryAt = t /\ t > 0)
        attempt == wake /\ queue # <<>> /\ available > 0
        launch == attempt /\ t >= freeAt
        busy == attempt /\ ~launch
    IN
    /\ t < Stop
    /\ t' = t + 1
    /\ waiting' = IF launch \/ (busy /\ Fault = "dropBusy") THEN Tail(queue) ELSE queue
    /\ sent' = IF launch THEN Append(sent, [id |-> Head(queue), at |-> t]) ELSE sent
    /\ received' = IF arrivals = {} THEN received
                   ELSE Append(received, sent[CHOOSE i \in arrivals : TRUE].id)
    /\ freeAt' = IF launch THEN t + 2 ELSE freeAt
    /\ retryAt' = IF launch /\ Fault # "missWake" THEN t + 2 ELSE retryAt
    /\ credit' = IF launch \/ (busy /\ Fault = "debitBusy") THEN available - 1 ELSE available
    /\ UNCHANGED input

Next == Edge \/ (t = Stop /\ UNCHANGED vars)

\* All accepted packets are accounted for once. A busy attempt must not
\* lose the head, reorder it or change the sender's balance.
Seen == {i \in DOMAIN input : input[i] < t}
Kept == /\ Len(waiting) <= 2
        /\ ([i \in DOMAIN sent |-> sent[i].id] \o waiting) = [i \in Seen |-> i]
Balance == credit + Cardinality({i \in DOMAIN sent : sent[i].at + 12 >= t}) = 2

\* Independent oracle, valid specifically for Patterns. The second packet
\* waits for the serializer. The third always waits at least until tick 12
\* for the first credit (packet two has finished by tick 6).
Later(a,b) == IF a > b THEN a ELSE b
Expected(i) == CASE i = 1 -> 0
                  [] i = 2 -> Later(2,input[2])
                  [] i = 3 -> Later(12,input[3])
OnSchedule ==
    /\ \A i \in DOMAIN sent : sent[i].at = Expected(i)
    /\ \A i \in DOMAIN input : Expected(i) < t => i \in DOMAIN sent
    /\ received = [i \in {j \in DOMAIN input : Expected(j) + 9 < t} |-> i]
Complete == t = Stop => waiting = <<>> /\ credit = 2 /\ Len(received) = Len(input)
=============================================================================
