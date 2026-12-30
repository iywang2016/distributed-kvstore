# Distributed Key-Value Store

A Java implementation of a replicated, sharded key-value store with a browser-based
network simulator. Replica groups running multi-instance Paxos manage individual shards,
while shard masters handle dynamic load balancing and configuration changes. A Spring Boot
application exposes the simulator and its live network events.

**Live demo:** [https://distributed-key-value-store.onrender.com/](https://distributed-key-value-store.onrender.com/)

## System Guarantees

The implementation is designed to provide the following properties:

- **Replicated command ordering:** Paxos replicas agree on a single ordered sequence
  of commands for each replica group. A server can apply a chosen command only after
  the Paxos protocol has selected it.
- **Paxos safety under failures:** Paxos prevents conflicting decisions, and the
  system can continue to make progress while a quorum of replicas is available.
  Availability and recovery ultimately depend on the configured failure model;
  liveness is not guaranteed during arbitrary network partitions.
- **At-most-once execution:** Client commands carry a client address and sequence
  identifier. The at-most-once wrapper retains recent results and suppresses
  replayed commands, so retrying a request does not execute the underlying operation
  again.
- **Sharded configuration:** Shard masters maintain numbered configurations that
  map shard numbers to replica groups. Members can join or leave, shards can
  be moved, and clients and servers query the current configuration.
- **Replica group isolation:** Each shard group runs a separate Paxos-backed
  replicated application. Operations for a shard are sent to the group responsible
  for that shard.
- **Cross-shard transactions:** `MultiGet`, `MultiPut`, and `Swap` transactions
  coordinate participating shard groups with prepare, commit, and abort messages.
  A transaction is committed only after the participating groups have prepared it;
  abort handling is used when preparation cannot proceed.
- **Readable and writeable operations:** The key-value API supports `Get`, `Put`,
  and `Append`, while transactional operations support multi-key reads and writes
  and key swaps.

These components are in-memory and primarily intended for simulation and
experimentation. This repository does not provide a durable on-disk database,
external RPC transport, or a formal distributed-systems production recovery
contract.

## Requirements

- JDK 17 or later
- Maven 3.9 or a compatible Maven installation
- Docker (optional, for containerized builds and execution)

## Build

Build the application and create the executable Spring Boot JAR:

```bash
mvn clean package
```

Skip tests while building:

```bash
mvn clean package -DskipTests
```

The JAR is written to:

```text
target/distributed-kvstore-1.0.0-SNAPSHOT.jar
```

## Test

Run the test suite:

```bash
mvn test
```

Run tests and package the application:

```bash
mvn verify
```

The test source directory currently contains a placeholder test file with no test
cases, so `mvn test` compiles the test sources but may report no executed tests.

## Lombok

The project uses Lombok to generate common boilerplate such as constructors,
getters, equals/hashCode implementations, and log fields. The repository configures
Lombok to use fluent accessors, so generated accessors omit `get` and `is` prefixes
(for example, `address()` rather than `getAddress()`).

## Run the simulator

Start the Spring Boot application:

```bash
mvn spring-boot:run
```

Or run the packaged JAR:

```bash
java -jar target/distributed-kvstore-1.0.0-SNAPSHOT.jar
```

Open <http://localhost:8080/>. The web UI lets you configure replica groups, server
counts, shard counts, client concurrency, message loss and duplication, delay, and
network partitions. It starts an in-process simulation and reports request progress,
final values, and live network events.

The HTTP port can be overridden with `PORT`:

```bash
PORT=9090 mvn spring-boot:run
```

On Windows PowerShell:

```powershell
$env:PORT=9090
mvn spring-boot:run
```

## Docker

Build the image:

```bash
docker build -t distributed-kvstore .
```

Run it:

```bash
docker run --rm -p 8080:8080 distributed-kvstore
```

The container listens on port 8080 by default and can use the `PORT` environment
variable through Spring Boot configuration.

## Repository layout

- [`src/`](src/)
  - [`main/`](src/main/)
    - [`java/`](src/main/java/)
      - [`distributed_kvstore/`](src/main/java/distributed_kvstore/) - Core
        distributed-system implementation.
        - Core Java files - Shard master, shard-store client/server, protocol
          messages, and timers.
        - [`framework/`](src/main/java/distributed_kvstore/framework/) - Message,
          address, node, command, result, application, and timer abstractions.
        - [`paxos/`](src/main/java/distributed_kvstore/paxos/) - Paxos server,
          protocol messages, decisions, log status, heartbeats, elections, and timers.
        - [`atmostonce/`](src/main/java/distributed_kvstore/atmostonce/) -
          At-most-once command/result wrappers and duplicate-execution suppression.
        - [`kvstore/`](src/main/java/distributed_kvstore/kvstore/) - Basic and
          transactional key-value operations.
        - [`web/`](src/main/java/distributed_kvstore/web/) - Spring Boot entry point,
          REST/SSE API, in-process network model, configuration, and browser-facing
          result/event types.
    - [`resources/`](src/main/resources/)
      - [`static/`](src/main/resources/static/) - HTML, CSS, and JavaScript for
        the simulator.
  - [`test/`](src/test/)
    - [`java/`](src/test/java/) - JUnit tests for the application.
