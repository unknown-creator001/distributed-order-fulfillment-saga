# Distributed order fulfillment saga

Four independently running Spring Boot service roles, Kafka command/event messaging, separate PostgreSQL databases, durable saga state, transactional outbox, inbox deduplication and compensation.

## Starter branch

Implement the TODOs before consulting the reference. Tests intentionally fail until complete.

## Learning workflow

Use **starter** to implement the commented TODOs independently. **main** is the full reference. Read LEARNING.md and practice each milestone before looking at the solution. The supplied tests compile in starter but intentionally fail until implementation.

Requirements: Java 17+, Maven 3.9 recommended, Git, terminal/IDE. Docker with Compose v2 is also required.

    git clone https://github.com/unknown-creator001/distributed-order-fulfillment-saga.git
    cd distributed-order-fulfillment-saga
    git switch starter
    git switch -c my-learning

    docker compose up -d --wait
    mvn verify
    bash scripts/smoke.sh

The smoke script starts four local JVMs, creates orders and verifies successful fulfillment and compensation, then stops the JVMs. See API.md.

Use mvn verify to run the automated tests and create a build. GitHub Actions verifies main and compiles starter. Commit each completed milestone on your learning branch.

## Boundaries

Educational orchestration, simulated payment and shipping, single publisher per role. The same application artifact is configured as four separate processes with separate databases. No external payment API, broker authentication, DLQ or production-grade leader coordination.

Educational use only, synthetic data only. Never deploy tutorial credentials or unauthenticated services to public networks.
