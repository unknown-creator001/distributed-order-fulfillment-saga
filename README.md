# Distributed order fulfillment saga

Four independently running Spring Boot service roles, Kafka command/event messaging, separate PostgreSQL databases, durable saga state, transactional outbox, inbox deduplication and compensation.

**Using IntelliJ IDEA Community Edition?** [Jump to the local setup and run guide](#run-locally-in-intellij-idea-community-edition).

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

## Run locally in IntelliJ IDEA Community Edition

### 1. Open the project and choose a branch

1. Install **IntelliJ IDEA Community Edition**, Git, and a JDK (Java 17 is the tested baseline; use it for the most reproducible experience). In IntelliJ, select **File → Project Structure → Project**, choose a JDK, and set the language level to 17 (or SDK default if it is 17).
2. On the Welcome screen, choose **Get from VCS / Clone Repository** (or **File → New → Project from Version Control**). Paste `https://github.com/unknown-creator001/distributed-order-fulfillment-saga.git`, select a local directory, and click **Clone**. If already cloned, open the checked-out folder instead.
3. Start on **main** to run the working example. Use the Git branch widget to select `main`, then pull the latest changes. When ready to solve it yourself, select `starter` (or use the Terminal: `git switch starter`), create your own branch with `git switch -c my-learning`, and keep your changes there. If you already have uncommitted work, commit or stash it before switching. TODO methods and failing behavior/tests on starter are intentional.
4. If IntelliJ has not imported the Maven project, choose **File → Open**, select the repository's root `pom.xml`, and open as a project. Alternatively, right-click `pom.xml` and select **Add as Maven Project** if shown. Wait for indexing and dependency downloads. In the **Maven** tool window, click **Reload All Maven Projects** if dependencies are red. Set Maven importer/runner JDK to Java 17 in **Settings/Preferences → Build, Execution, Deployment → Build Tools → Maven** if necessary. Use bundled Maven from the tool window or install Maven 3.9+ for the `mvn` terminal commands (`mvn -version`).

### 2. Run from IntelliJ

Use a standard **Application** run configuration, not a Spring Boot-specific configuration. Community Edition supports running the Java entry point and debugging it without an Ultimate license. Open the entry point listed below and click the green triangle next to `public static void main(String[] args)` → **Run**. For a reusable configuration, choose **Run → Edit Configurations → + → Application**, select the listed Main class, the Java 17 SDK, and the module containing that class. Set **Working directory** to the repository root (the folder containing this README). If fields are hidden, use **Modify options**. The **Program arguments** field is for application/CLI arguments, not VM options.

In IntelliJ Terminal, start dependencies:
```bash
docker compose up -d --wait postgres kafka
docker compose ps
```

This lab uses one Java entry class with four different roles. In **Run → Edit Configurations**, create four **Application** configurations, using the same Java 17 SDK/module, `learning.saga.Application`, and repo-root working directory. Set the Program arguments for each exactly as shown (no additional environment variables necessary):

| Name | Program arguments |
|---|---|
| Orders | `--app.role=orders --app.command-topic=saga-events --server.port=8080 --spring.datasource.url=jdbc:postgresql://localhost:5432/orders` |
| Inventory | `--app.role=inventory --app.command-topic=saga-inventory --server.port=8081 --spring.datasource.url=jdbc:postgresql://localhost:5432/inventory` |
| Payments | `--app.role=payments --app.command-topic=saga-payment --server.port=8082 --spring.datasource.url=jdbc:postgresql://localhost:5432/payments` |
| Shipping | `--app.role=shipping --app.command-topic=saga-shipping --server.port=8083 --spring.datasource.url=jdbc:postgresql://localhost:5432/shipping` |

Start Inventory, Payments, Shipping and Orders (each in its own Run tab). Check that all four `/actuator/health` endpoints are UP on their assigned ports. Do not use a single default configuration for all four; each role needs a unique database, topic and port.

### 3. Try an order and trace the saga

Use IntelliJ's **Terminal** for the following curl examples (macOS/Linux/Git Bash syntax) or reproduce the method, URL, headers and JSON body in Postman. On Windows PowerShell use `curl.exe` rather than the legacy `curl` alias; you may prefer Postman for JSON quoting. A browser works for simple GET endpoints only. No paid IntelliJ HTTP Client plugin is required.

```bash
curl -i -H 'Content-Type: application/json' -d '{"sku":"BOOK","quantity":1,"decline":false}' http://localhost:8080/orders
```

Copy the returned ID and use GET `http://localhost:8080/orders/ORDER_ID` until COMPLETED. Create another order with `"decline":true` and poll until CANCELLED; inventory is restored. Add breakpoints in individual service roles to trace event flow. Pausing a worker may delay processing until resumed. Follow [API.md](API.md) and [LEARNING.md](LEARNING.md). To use the automated smoke script instead, stop all four IntelliJ applications first, run `mvn verify`, then `bash scripts/smoke.sh` from the repo root in macOS/Linux/Git Bash.

### 4. Test and debug

- In the Project window, expand `src/test/java` (or the listed service modules' test folders). Right-click the test class or test method and choose **Run**. Alternatively open the Maven tool window and run the root **Lifecycle → test**, or run `mvn test` / `mvn verify` in IntelliJ's Terminal from the root.
- Click the gutter beside a line of business logic to place a breakpoint. Run the Application configuration using **Debug** (bug icon). Trigger the same console action or HTTP request; inspect variables, step over/into methods and resume. Use Run/Stop to terminate. Tests on main should pass with any stated infrastructure running; tests on starter intentionally fail until the TODOs are implemented.

### 5. Troubleshooting and cleanup

- **Red imports / unresolved dependencies:** check the JDK, reload Maven and let dependency downloads finish; run `mvn clean test` from the repository root if Maven is installed.
- **Unexpected TODO / UnsupportedOperationException:** verify the branch. To play with the complete app, run `main`; do not delete or overwrite your learning branch.
- **Port 8080 already in use:** stop the previous project's Run configuration (red square) and any old Compose stack. Run one repository at a time. For a single service you can also set Program arguments to `--server.port=8085` and change your request URLs; keep the documented ports for multi-service labs.
- **Connection refused:** wait for startup to complete and check IntelliJ's Run console for exceptions (the application must be running when you send HTTP requests).
- **Docker or database connection error:** launch Docker Desktop (or compatible Docker Engine with Compose v2), check `docker compose ps` and `docker compose logs` from the correct repo, and confirm ports are free. Stop the other projects' containers before starting this stack.
- Stop the Java process(es) with IntelliJ's Stop button, then run `docker compose down` in Terminal. Only use `docker compose down -v` when you explicitly want to delete this lab's local volumes/data; it is destructive. Use synthetic data only.


See also [JetBrains: Run applications](https://www.jetbrains.com/help/idea/running-applications.html) and [Run configuration arguments and environment variables](https://www.jetbrains.com/help/idea/program-arguments-and-environment-variables.html).
