# Learning guide
    Client -> Order DB/outbox -> Kafka RESERVE -> Inventory DB/outbox
        <- RESERVED event -> CHARGE -> Payment DB/outbox
        <- PAID event -> SHIP -> Shipping DB/outbox -> SHIPPED -> COMPLETED
        <- DECLINED event -> RELEASE -> Inventory DB/outbox -> RELEASED -> CANCELLED

1. Explain why a local @Transactional cannot atomically commit to another microservice. Follow each command and event.
2. Implement advance using guarded transitions. Draw the state machine and list legal events for each state.
3. Implement inventory compensation and inbox deduplication. A decline must restore reserved stock exactly once on redelivery.
4. Run mvn verify and scripts/smoke.sh. Inspect each DB independently to see state, inbox and outbox.
5. Failure experiment: stop Kafka when no orders are running; start an order, inspect pending outbox, restart Kafka and observe convergence. Explain at-least-once delivery and the crash window.
6. Stretch: introduce a DLQ, bounded retry/backoff and observability; add compensation for failed shipping/refund; enforce per-command business idempotency beyond repeated message IDs; migrate each role to its own schema migration; safely claim outbox rows with multiple publishers.
Exit criteria: explain eventual consistency, idempotency, compensation, state machine, outbox/inbox, and delivery guarantees. The lab does not claim exactly-once delivery or production resiliency.
