---------------------------- MODULE Replay --------------------------------
EXTENDS Backpressure, TLC
CONSTANT Observed
VARIABLES callbacks, deliveries, refundsLog
logs == <<callbacks, deliveries, refundsLog>>

\* The deterministic Edge in Backpressure defines the only legal behavior
\* per input. Instrument the spec without constraining its transitions.
ReplayInit == Init /\ callbacks = <<>> /\ deliveries = <<>> /\ refundsLog = <<>>
ExportInit == ReplayInit /\ PrintT(<<"GEMN_INPUT", input>>)

RefundIds == {i \in DOMAIN sent : sent[i].at + 12 = t}
Wakes == (\E i \in DOMAIN input : input[i] = t)
         \/ RefundIds # {} \/ (t > 0 /\ retryAt = t)
HeadId(q) == IF q = <<>> THEN 0 ELSE Head(q)

\* Use pre-edge time and post-edge balances. This sender tries once per wake.
\* Zero is reserved for "no packet". ready_at returns max(now, freeAt).
SourceRow ==
    LET launched == Len(sent') > Len(sent)
        refused == ~launched /\ credit' > 0 /\ waiting' # <<>> /\ t < freeAt
    IN <<t, IF launched THEN sent'[Len(sent')].id ELSE 0,
            IF refused THEN HeadId(waiting') ELSE 0,
            HeadId(waiting'), Len(waiting'), credit',
            IF t > freeAt' THEN t ELSE freeAt'>>

ReplayNext ==
    \/ /\ Edge
       /\ callbacks' = IF Wakes THEN Append(callbacks, SourceRow) ELSE callbacks
       /\ deliveries' = IF Len(received') > Len(received)
                         THEN Append(deliveries, <<t, received'[Len(received')]>>)
                         ELSE deliveries
       /\ refundsLog' = IF RefundIds = {} THEN refundsLog
                         ELSE Append(refundsLog, <<t, CHOOSE i \in RefundIds : TRUE>>)
    \/ /\ t = Stop /\ UNCHANGED <<vars, logs>>

\* At state t every observation strictly before t has already happened.
\* Check both directions to catch missing, extra and late rows, even at Stop.
Matches(spec, actual) ==
    /\ Len(spec) <= Len(actual)
    /\ spec = SubSeq(actual, 1, Len(spec))
    /\ IF Len(spec) = Len(actual) THEN TRUE
       ELSE t < Stop /\ actual[Len(spec) + 1][1] >= t

Coverage == DOMAIN Observed = Patterns
SourceMatches == Matches(callbacks, Observed[input][1])
DeliveryMatches == Matches(deliveries, Observed[input][2])
RefundMatches == Matches(refundsLog, Observed[input][3])
=============================================================================
