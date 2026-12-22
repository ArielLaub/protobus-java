# Changelog

## 2.1.0 (unreleased)

### Added

- **`MessageServiceOptions.withQueueType(QueueType.QUORUM | QueueType.CLASSIC)`**
  for a service's queues, or process-wide through `PROTOBUS_QUEUE_TYPE`
  (`quorum`, `classic`; unset, empty or `off` for none; the option wins). Set,
  every durable named queue the service declares (`<Service>`,
  `<Service>.Events`, and the `.Retry` / `.DLQ` of each) is declared with that
  `x-queue-type`, on first declare and after every reconnection. Without it, a
  service could not restart against quorum queues on a vhost whose default
  type is classic: RabbitMQ compares a type-less declare with the vhost
  default and refuses it with 406 "inequivalent arg 'x-queue-type'".
  Anonymous (exclusive) queues never carry it. Unset, the declarations are
  byte-identical to 2.0.0. `QUORUM` together with `withMaxPriority` throws the
  new `InvalidQueueTypeError` at construction (quorum queues have no
  `x-max-priority`; their built-in high level is priority >= 5), as does an
  unknown `PROTOBUS_QUEUE_TYPE`. Ported from TypeScript protobus 2.7.0. See
  [Queue Type](docs/queue-type.md).
- `MemoryBroker` models queue types: a declare without `x-queue-type` takes the
  broker's default (`setDefaultQueueType`), a redeclare of another type is the
  same 406 RabbitMQ answers, and a quorum queue refuses `exclusive`,
  `auto-delete`, transient and `x-max-priority`. `queueType(name)` and
  `queueDeclarations(name)` report a queue's type and the arguments of every
  declare.

### Security

- Dependencies audited against the OSV / GitHub advisory database:
  protobuf-java 3.25.9 (the floor) and 4.36.2 (the newest tested),
  amqp-client 5.37.0 and slf4j-api 2.0.17 have no known advisory. The
  protobufjs advisories that TypeScript protobus 2.7.0 fixed
  (GHSA-vr58-973w-rrxh, GHSA-85hq-9rm8-3w8q, GHSA-v773-3wx6-qc35) are in the
  JavaScript runtime only and do not apply here. No upgrade was needed.

## 2.0.0 (2026-10-08)

The first release of the Java port, numbered with the other ports' 2.x line,
whose wire protocol it speaks.

- The runtime, designed after TypeScript protobus 2.5 class for class:
  services, typed and dynamic proxies, server streaming with cancellation,
  events with topic patterns and optional retry, retries and dead-lettering,
  priority queues, instance-named services, processing timeouts, publisher
  confirms, reconnection with coordinated restoration, and graceful shutdown.
- Blocking calls and `CompletableFuture` variants; handlers on a replaceable
  executor (virtual threads on Java 21).
- `protobus-codegen`: a CLI and protoc plugin generating a `<Service>Protobus`
  class (a `Base` and a typed `Proxy`) per service, from shared schemas used
  verbatim.
- The `io.github.ariellaub.protobus` Gradle plugin.
- `MemoryBroker`, an in-memory AMQP broker for tests.
- Java 17+, protobuf-java 3.25 or 4.x, RabbitMQ 3.8+.
