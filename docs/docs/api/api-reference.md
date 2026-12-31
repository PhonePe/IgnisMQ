# API Reference

Complete reference for all public classes, interfaces, methods, and fields in IgnisMQ.

---

## IQueue

The primary interface for interacting with a queue. Generic parameter `M` is the message type.

### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `publish` | `boolean publish(M message) throws JsonProcessingException` | Serializes the message to JSON and stores it with a generated id. Returns `true` on success. |
| `publish` | `boolean publish(Message<M> message) throws JsonProcessingException` | Same, with an optional caller-supplied `id` (e.g. a business key, for idempotency) and `headers`. Throws `IgnisMQException(QUEUE_FULL)` when the queue has a [backpressure](#backpressure) limit and is at it; nothing is stored. On a queue with [dedupe](#dedupe) the id is required (`INVALID_REQUEST` without one), and a repeated id returns `true` without storing. |
| `peekMessages` | `List<Envelope<M>> peekMessages(int limit) throws JsonProcessingException` | Up to `limit` waiting messages, without claiming or removing them. |
| `peekSidelinedMessages` | `List<Envelope<M>> peekSidelinedMessages(int limit) throws JsonProcessingException` | Up to `limit` sidelined messages, without removing them. |
| `purgeSidelinedMessages` | `int purgeSidelinedMessages()` | Deletes every sidelined message instead of retrying it. Returns how many. |
| `getDeadMessageCount` | `long getDeadMessageCount()` | Messages that reached `maxAttempts`; `0` for a queue without a limit. |
| `peekDeadMessages` | `List<Envelope<M>> peekDeadMessages(int limit) throws JsonProcessingException` | Up to `limit` dead messages with their id, attempt and last error, without removing them. |
| `replayDeadMessages` | `int replayDeadMessages(int count)` | Moves up to `count` dead messages back to the queue with `attempt` reset to 0. Returns how many moved. |
| `purgeDeadMessages` | `int purgeDeadMessages()` | Deletes every dead message. Returns how many. |
| `getPendingMessageCount` | `long getPendingMessageCount()` | Returns `publishedCount - consumedCount`, floored at `0`. |
| `getMetaData` | `QueueMetaData getMetaData()` | Published, consumed, sidelined, shovelled and dead counts. Pointer reads only; `lag` is not read here (null) — use the `ignismq.queue.*lag` gauges. |
| `getShardDepths` | `List<ShardDepth> getShardDepths()` | The same published and consumed counts split by shard of the main magazine, ordered by shard index. Publishing picks a shard at random, so an even spread is expected; a shard far above the others is one whose consumers are behind. |
| `shovelSidelinedMessages` | `void shovelSidelinedMessages(int concurrency)` | Triggers a one-shot shovel operation with auto-delete enabled. |

---

## IgnisMQManager

```java
public final class IgnisMQManager
```

Central manager for all queue lifecycle operations.

!!! warning "Changed in 2.0"
    There is no `start()`. The constructor always built the storage client, so the call did nothing.
    `IgnisMQManager` no longer implements Dropwizard's `Managed` either — core has no Dropwizard
    dependency at any scope. `ignismq-dw-bundle` adapts the lifecycle instead.

`stop()` first **drains**: consumers and shovels stop claiming, and in-flight messages may finish
for up to `drainTimeoutMs` (default 10 s). Anything still running is then interrupted and put back
on the main queue unchanged. It then shuts down the control, worker and handler pools, cancels the queue-refresh watcher, and
— **only when the manager created the storage client itself** — closes that client. If you passed your own `StorageClient` to the constructor, you retain
ownership of it and are responsible for closing it. `stop()` is safe to call more than once, and
safe to call when `start()` never ran.

### Constructors

```java
public IgnisMQManager(
    String clientId,
    BaseStorage storage,
    ObjectMapper mapper,
    MeterRegistry meterRegistry,
    CuratorFramework curatorFramework,
    String farmId,
    IgnisMQSettings settings
) throws Exception
```

Creates the manager without an externally provided `StorageClient`. The client is constructed internally from the storage configuration, and the manager closes it on `stop()`.

```java
public IgnisMQManager(
    String clientId,
    BaseStorage storage,
    ObjectMapper mapper,
    MeterRegistry meterRegistry,
    StorageClient storageClient,
    CuratorFramework curatorFramework,
    String farmId,
    IgnisMQSettings settings
) throws Exception
```

Creates the manager with an externally managed `StorageClient`, allowing the caller to share or reuse the underlying database connection. The caller keeps ownership, so `stop()` leaves the client open.

In both forms `settings` may be `null`, which means `IgnisMQSettings.defaults()`. In the eight-argument form `storageClient` may also be `null`, which asks the manager to build and own one - exactly as the seven-argument form does.

### Methods

#### initialiseMessageHandlers

```java
void initialiseMessageHandlers(Map<String, Map.Entry<Class, MessageHandler>> messageHandlers)
```

Registers all message handler mappings. **Must be called exactly once** before any call to `createQueue`. Subsequent calls will fail. Internally calls `refreshQueues()` to sync state from the database. Framework integrations may expose `getQueueStats()` through their metrics system; it serves the leader's shared depth snapshot and reads no storage.

> [!WARNING]
> Calling this method more than once will throw an exception. Ensure all handlers are collected into a single map before invoking.

---

#### getQueue

```java
<M> IQueue<M> getQueue(String name)
```

Returns the `IQueue` for the given queue name. A queue created on another instance and not yet
adopted here is read from the registry by key and adopted on this call, so no `refreshQueues()` is
needed on a miss. That read, found or not, is reused for `registry.lookupCacheMs` (10 s).

**Throws:** `IgnisMQException` with `ErrorCode.QUEUE_NOT_FOUND` if the queue is not stored, inactive
or expired.

---

#### getAllQueues

```java
Map<String, IQueue<?>> getAllQueues()
```

Returns the full in-memory map of queue name to `IQueue` instance.

---

#### getAllQueuesFromDB

```java
Set<String> getAllQueuesFromDB()
```

Queries Aerospike and returns the set of all active queue names persisted in the database. Names
only; use `getStoredQueues` when the configuration matters.

---

#### getStoredQueues

```java
Map<String, QueueEntity> getStoredQueues(boolean active)
```

Queries Aerospike and returns every queue with the given active flag, each with its stored
configuration. Unlike `getAllQueues` this does not depend on this process having adopted the queue,
so it is the cluster-truthful inventory. Pass `false` to list deactivated queues.

---

#### getStoredQueue

```java
Optional<QueueEntity> getStoredQueue(String queueName)
```

The stored definition of one queue, whether or not it is active or served by this process. Empty when
no such queue exists.

---

#### createQueue

```java
void createQueue(CreateQueueRequest queueRequest) throws Exception
```

Validates the request, creates the underlying Magazine structure, persists a `QueueEntity` to the database, and schedules this process's consumers and shovels for the queue. It does **not** schedule sweeps: the sweeper is scheduled once per process by `TaskInitializer.start()`, not per queue.

**Throws:** `IgnisMQException` with `ErrorCode.QUEUE_ALREADY_EXISTS` if a record with that name exists in storage. This is a bare key-existence check, so a **deactivated** queue still blocks creation until its record ages out.

---

#### deactivateQueue

```java
void deactivateQueue(String queueName)
```

Stops all consumers for the queue, removes it from the in-memory map, and sets `active=false` in the database.

> [!CAUTION]
> This operation is **irreversible**. The queue cannot be reactivated after deactivation.

---

#### increaseConsumers

```java
void increaseConsumers(String queueName, int count)
```

Schedules `count` additional consumer tasks for the queue on the shared worker pool, and updates the concurrency value in the database. These are scheduled tasks, not threads and not `Timer`s - `java.util.Timer` was removed in 2.0.

---

#### decreaseConsumers

```java
void decreaseConsumers(String queueName, int count)
```

Cancels `count` of the queue's scheduled consumer tasks and updates the concurrency value in the database.

---

#### scheduleShoveling

```java
void scheduleShoveling(String queueName, ShovelConfig shovelConfig)
```

Schedules periodic shoveling for the queue using the interval and concurrency defined in `shovelConfig`.

---

#### updateBackpressure

```java
void updateBackpressure(String queueName, Backpressure backpressure)
```

Sets the queue's [depth limit](#backpressure), or removes it with `null`. Stored in the registry;
every instance applies it with the next depth snapshot (within about 80 s by default).
Throws `INVALID_REQUEST` for an out-of-range limit and `QUEUE_NOT_FOUND` for a missing or inactive queue.

---

#### increaseShards

```java
void increaseShards(String queueName, int shards)
```

Raises the queue's shard count (main, sideline and dead stores); it can never be lowered. The
queue is rebuilt on this instance at once: consumers stop as in a drain and a new queue starts on
the same storage, so no message is lost. Other instances keep serving the old shards until their
next refresh (every 5 minutes), then rebuild too; until then messages on the new shards are
delivered by instances that already rebuilt. `INVALID_REQUEST` unless `shards` is above the current
count and at most 512; a one-shard queue can only be increased while empty. HTTP:
`POST /ignismq/v1/queues/{name}/shards?count=` (operator role).

---

#### sweepQueue

```java
void sweepQueue(String queueName)
```

Manually triggers a sweep operation for the specified queue.

---

#### refreshQueues

```java
void refreshQueues()
```

Synchronizes the in-memory queue map with the persisted state in the database. Creates or removes queue instances as needed.

---

#### getTaskInitializer

```java
TaskInitializer getTaskInitializer()
```

Returns the internal `TaskInitializer`, which owns leader election and the sweeper schedule. Consumers are not scheduled here - `MagazineQueue` schedules those on the worker pool.

---

## MessageHandler<M\>

```java
public interface MessageHandler<M>
```

User-implemented interface for processing messages consumed from a queue.

### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `handle` (single) | `boolean handle(M message) throws Exception` | Called for each message on a queue with **no** `batchingConfig`. Return `true` to mark as consumed, `false` to sideline it. |
| `handle` (batch) | `boolean handle(List<M> messages) throws Exception` | Called for each flushed batch on a queue **with** a `batchingConfig`. Return `true` to mark all as consumed, `false` to sideline **all** of them. |
| `handleEnvelope` | `default boolean handleEnvelope(Envelope<M> envelope) throws Exception` | What ignisMQ actually calls in single-message mode. Default: `handle(envelope.getPayload())`. Override to read the id, attempt count or headers. |
| `handleEnvelopes` | `default boolean handleEnvelopes(List<Envelope<M>> envelopes) throws Exception` | What ignisMQ calls in batch mode. Default: `handle(payloads)`. **If you override one envelope method, override both.** |
| `getIgnorableExceptions` | `Set<Class<?>> getIgnorableExceptions()` | Returns exception types that should **not** cause sidelining. When a thrown exception matches one of these types, the message is deleted instead of sidelined. |

---

## Message<M\>

Input to `IQueue.publish(Message<M>)`. Build with `Message.of(payload)` or `Message.<M>builder()`.

| Field | Type | Description |
|-------|------|-------------|
| `id` | `String` | Optional. Generated (time-ordered UUID) when null. A business key keeps the same id across publisher retries. |
| `headers` | `Map<String, String>` | Optional, e.g. trace or tenant ids. Not stored when empty. |
| `payload` | `M` | The message. |

---

## Envelope<M\>

What a handler receives through `handleEnvelope` / `handleEnvelopes`. Every field is set by ignisMQ.

| Field | Type | Description |
|-------|------|-------------|
| `id` | `String` | Message id; use it as the idempotency key. `null` for messages published before 2.2. |
| `publishedAt` | `Long` | Epoch ms of publish. `null` for messages published before 2.2. |
| `attempt` | `int` | Failed deliveries so far (sidelined, or abandoned by a crashed consumer). A shutdown interruption does not count. |
| `headers` | `Map<String, String>` | As published. |
| `sidelinedAt` | `Long` | Epoch ms of the last move to the sideline, else `null`. |
| `lastError` | `String` | Why it was last sidelined: `rejected` (handler returned false), `ABANDONED`, or `<reason>: <exception class>: <message>` (≤ 256 chars). |
| `payload` | `M` | The message. |

---

## CreateQueueRequest

```java
@Data
public class CreateQueueRequest
```

Request object for creating a new queue via `IgnisMQManager.createQueue()`.

### Fields

| Field | Type | Default | Constraints | Description |
|-------|------|---------|-------------|-------------|
| `name` | `String` | — | `@NotBlank` | Unique queue name. |
| `shards` | `Integer` | `8` | `@Min(1) @Max(512)` | Shards for the underlying Magazine. Can be raised later with `increaseShards`, never lowered. |
| `maxAttempts` | `int` | `5` | `>= 1` or `-1` (unlimited) | Failed deliveries before a message moves to the dead store. |
| `queueType` | `QueueType` | `EPHEMERAL` | Fixed at creation | `EPHEMERAL` expires after `queueExpiry`; `PERSISTENT` lives until deleted. |
| `messageExpiry` | `TimeToLive` | 2 days | Must be valid; `never()` only for persistent | TTL for individual messages. |
| `queueExpiry` | `TimeToLive` | 2 days (ephemeral) | Ephemeral only; must be unset for persistent | TTL for the queue itself. |
| `concurrency` | `int` | — | `@Min(1) @Max(100)` | Number of consumer **tasks** scheduled on the shared worker pool. A target share of `workerThreads`, not dedicated threads. |
| `messageHandlerType` | `String` | — | `@NotNull` | Key into the handler map registered via `initialiseMessageHandlers`. **Its JSON property is `messageHandler`, not `messageHandlerType`** — the builder and the wire name differ. |
| `shovelConfig` | `ShovelConfig` | `null` | `@Valid`, optional | If provided, enables periodic shoveling. |
| `sweepDurationInMins` | `int` | `20` | `@Min(5) @Max(300)` | **Age**, in minutes, beyond which a claimed message is treated as abandoned. **Not** the interval between sweeps - that is `sweeper.periodMs` (15 minutes). |
| `handlerTimeoutInMins` | `int` | `10` | `@Min(1) @Max(30)` | Bound on a single `MessageHandler` invocation. A handler that exceeds it is abandoned and its batch is sidelined with `reason=timeout`. |
| `batchingConfig` | `BatchingConfig` | `null` | `@Valid`, optional | If `null`, single-message mode is used. If set, enables batch consumption. |
| `dedupe` | `Dedupe` | `null` *(off)* | See [Dedupe](#dedupe) | Store each message id once within a window. |
| `deliveryProfile` | `DeliveryProfile` | `STANDARD` | Fixed at creation | `LOW_LATENCY`, `STANDARD` or `BACKGROUND`; see [configuration](configuration.md#deliveryprofile). |
| `backpressure` | `Backpressure` | `null` *(no limit)* | See [Backpressure](#backpressure) | Depth at which publish warns and then is refused with `QUEUE_FULL`. Can be changed later with `updateBackpressure`. |

> [!IMPORTANT]
> Ephemeral queues require `queueExpiry >= messageExpiry`, both finite. Persistent queues must not set `queueExpiry` and may use `TimeToLive.never()` for `messageExpiry`. Finite durations must be within the allowed maximum (1 year).

---

## Backpressure

```java
@Value @Builder @Jacksonized
public class Backpressure
```

Optional per-queue depth limit. **Off unless set**: a queue created without it, and every queue
created before it existed, has no limit.

| Field | Type | Default | Constraints | Description |
|-------|------|---------|-------------|-------------|
| `maxDepth` | `long` | `10,000,000` | `>= 1` | Publishes are refused with `QUEUE_FULL` at this depth. |
| `warnAtPct` | `int` | `70` | `1..99` | From this share of `maxDepth`, publishes still succeed but are counted (`ignismq.publish.depth.warn`) and logged as a warning (at most once a minute per queue). |

**Depth** is everything the queue still stores: pending + sidelined + dead.

The check reads **no storage on publish**. The leader writes every queue's depth and limit into the
shared depth snapshot (`queueDepthMetrics.publishIntervalMs`, default 60 s), and each instance
checks its in-memory copy (`readIntervalMs`, default 20 s). It is therefore a **soft** limit: a
queue can overshoot `maxDepth` by up to about 80 s of publishing, and a new or changed limit takes
effect cluster-wide within the same window. A queue not yet in the snapshot is never refused.
Only `publish` is checked; shovel, replay, drain requeue and sweeper moves are never refused.

```java
CreateQueueRequest.builder()
        .name("order-events")
        .backpressure(Backpressure.builder().maxDepth(2_000_000).build())   // warn at 70%
        ...
manager.updateBackpressure("order-events", Backpressure.builder().maxDepth(5_000_000).warnAtPct(80).build());
manager.updateBackpressure("order-events", null);   // remove the limit
```

JSON: `"backpressure": {"maxDepth": 2000000, "warnAtPct": 70}`; `{}` takes both defaults.

---

## Dedupe

```java
@Value @Builder @Jacksonized
public class Dedupe
```

Optional per-queue publish dedupe on the message id. **Off unless set.**

| Field | Type | Default | Constraints | Description |
|-------|------|---------|-------------|-------------|
| `window` | `TimeToLive` | 1 day | Finite and valid | How long a published id is remembered, whether or not its message was consumed. |

- A publish must carry an id (`Message.builder().id(...)`); `publish(M)` is refused with `INVALID_REQUEST`.
- A repeated id within the window returns `true`, stores nothing, counts `ignismq.publish.duplicate`
  and logs at INFO. This matches SQS FIFO, Azure Service Bus, Kafka and Pulsar: the usual
  duplicate is a publisher retrying after a timeout, and it should see success.
- **Best effort, never lossy.** Publish checks a marker record (set `<farmId>_<clientId>_ignis_dedupe`, key
  `<queue>:<id>`), stores the message, then writes the marker: **one extra read and one extra write
  per publish**. The marker is written only after the message is stored, so a failure can never
  drop a message, but a duplicate can still get through when:
    - two publishes of the same id run at the same time (both find no marker);
    - the marker write fails, or the process dies, after the message was stored.

  A marker and a message cannot be written atomically, so no scheme avoids both loss and
  duplicates; ignisMQ chooses duplicates. Consumers must stay idempotent.
- Only `publish` is deduped; shovel, replay and drain requeue are not.

```java
CreateQueueRequest.builder().name("payments").dedupe(Dedupe.builder().build())...   // 1-day window
queue.publish(Message.<Payment>builder().id(payment.getId()).payload(payment).build());
```

---

## ShovelConfig

```java
@Data @Builder @AllArgsConstructor
public class ShovelConfig
```

Configuration for periodic shoveling of sidelined messages back into the queue.

### Fields

| Field | Type | Default | Constraints | Description |
|-------|------|---------|-------------|-------------|
| `timeIntervalInSecs` | `int` | `600` (10 min) | `@Max(86400)` | Interval in seconds between shovel runs. |
| `concurrency` | `int` | `4` | `@Min(1) @Max(50)` | Number of parallel shovel tasks on the shared worker pool. |

---

## BatchingConfig

```java
@Data @Builder @AllArgsConstructor
public class BatchingConfig
```

Configuration for batch message consumption.

### Fields

| Field | Type | Default | Constraints | Description |
|-------|------|---------|-------------|-------------|
| `maxBatchSize` | `int` | `2` | `@Min(2) @Max(200000)` | Maximum number of messages per batch. |
| `maxWaitTimeInSecs` | `int` | `1` | `@Min(1) @Max(300)` | Maximum time in seconds to wait for a full batch before dispatching. |

---

## TimeToLive

```java
@Getter
public class TimeToLive
```

Represents a duration with a unit, used for message and queue expiry.

### Fields

| Field | Type | Constraints | Description |
|-------|------|-------------|-------------|
| `timeUnit` | `TimeUnit` | `@NotNull` | The unit of time. |
| `duration` | `int` | `@Min(1)` | The numeric duration value. |

### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `toSeconds` | `int toSeconds()` | Converts the duration to seconds based on `timeUnit`. |

> [!NOTE]
> Maximum allowed value after conversion is **31,536,000 seconds** (1 year).

---

## TimeUnit

```java
public enum TimeUnit {
    MINUTE,
    HOUR,
    DAY
}
```

| Value | Conversion |
|-------|------------|
| `MINUTE` | `duration * 60` |
| `HOUR` | `duration * 3600` |
| `DAY` | `duration * 86400` |

---

## QueueMetaData

```java
@Data @Builder @AllArgsConstructor @NoArgsConstructor
public class QueueMetaData
```

### Fields

| Field | Type | Description |
|-------|------|-------------|
| `published` | `long` | Total messages published. |
| `consumed` | `long` | Total messages consumed. |
| `sidelined` | `long` | Total messages sidelined. |
| `shovelled` | `long` | Total messages shovelled back into the queue. |
| `dead` | `long` | Messages in the dead store. |
| `lag` | `QueueLag` | Only on the leader's periodic depth snapshot (null from `getMetaData()`). Seconds the oldest waiting message has waited: `pending` (since publish), `sidelined`, `dead` (since sidelined / died), and `expiryHeadroom` (`messageExpiry − pending`). Each is `null` when that store is empty or unknown. |

---

## ShardDepth

One shard's share of a queue, using the same pointers `QueueMetaData` totals.

### Fields

| Field | Type | Description |
|-------|------|-------------|
| `shard` | `String` | Shard identifier as the magazine reports it. |
| `published` | `long` | Load pointer for this shard. |
| `consumed` | `long` | Fire pointer for this shard. |
| `pending` | `long` | `published - consumed`, floored at `0`. |

Obtained from `IQueue.getShardDepths()`, or over HTTP from the console's
`GET /ignismq/v1/queues/{name}/shards`. Shards are assigned at random on publish, so this is a view
of whether any shard is falling behind — not of key distribution, of which there is none.

---

## QueueEntity

```java
@Data @Builder @AllArgsConstructor @NoArgsConstructor
public class QueueEntity
```

Persistent representation of a queue stored in Aerospike.

### Fields

| Field | Type | Description |
|-------|------|-------------|
| `messageHandlerType` | `String` | Key for the registered message handler. |
| `shards` | `int` | Number of shards. |
| `queueExpiry` | `int` | Queue-level TTL, in seconds. Flattened from the request's `TimeToLive` when the entity is persisted. |
| `messageExpiry` | `int` | Message-level TTL, in seconds. Flattened the same way. |
| `concurrency` | `int` | Number of consumer tasks scheduled on the shared worker pool. |
| `shovelConcurrency` | `int` | Number of shovel tasks. |
| `shovelTimeIntervalInSecs` | `int` | Shovel interval in seconds. |
| `createdAt` | `long` | Creation timestamp (epoch millis). |
| `active` | `boolean` | Whether the queue is active. |
| `sweepPointers` | `Map` | Current sweep cursor positions per shard. |
| `sidelineSweepPointers` | `Map` | Current sideline sweep cursor positions per shard. |
| `sweptCounter` | `long` | Total messages swept. |
| `sidelineSweptCounter` | `long` | Total sidelined messages swept. |
| `sweepDuration` | `long` | Age in ms beyond which a claimed message is treated as abandoned. Not an interval. |
| `handlerTimeout` | `long` | Bound on a single handler invocation, in ms. Absent on queues created before 2.0, which fall back to the default rather than to zero. |
| `batchingConfig` | `BatchingConfig` | Batching configuration, or `null` for single-message mode. |
| `backpressure` | `Backpressure` | Depth limit, or `null` for none (bins `bpMaxDepth`, `bpWarnPct`). |
| `dedupeWindow` | `int` | Seconds a published id is remembered; `0` = no dedupe. |
| `deliveryProfile` | `DeliveryProfile` | Read through `profile()`: absent on older queues, which are `STANDARD`. |

---

## BaseStorage

```java
public abstract sealed class BaseStorage permits AerospikeStorage
```

Abstract base for storage backends.

### Fields

| Field | Type | Constraints | Description |
|-------|------|-------------|-------------|
| `storageType` | `StorageType` | `@NotNull` | The type of storage backend. |

### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `accept` | `abstract <T> T accept(StorageVisitor<T> visitor)` | Visitor pattern dispatch for storage-specific operations. |

---

## AerospikeStorage

```java
public final class AerospikeStorage extends BaseStorage
```

Aerospike-backed storage implementation.

### Fields

| Field | Type | Description |
|-------|------|-------------|
| `configuration` | `AerospikeConfiguration` | Aerospike cluster configuration. |
| `namespace` | `String` | Aerospike namespace to use. |

### Constructor

```java
public AerospikeStorage(AerospikeConfiguration configuration, String namespace)
```

---

## StorageClient\<T\>

```java
public interface StorageClient<T>
```

Generic interface for obtaining a database client handle.

### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `getClient` | `T getClient()` | Returns the underlying client instance. |
| `stop` | `default void stop()` | Releases the client's resources. Idempotent, and a no-op by default so that externally owned clients are torn down by their owner. |

---

## AerospikeStoreClient

```java
public final class AerospikeStoreClient implements StorageClient<IAerospikeClient>
```

Aerospike client wrapper that auto-starts on construction.

### Constructor

```java
public AerospikeStoreClient(AerospikeConfiguration aerospikeConfiguration)
```

> [!NOTE]
> The client starts automatically on construction. Write policy is configured with `COMMIT_ALL` commit level and `MASTER_PROLES` replica policy.

---

## QueueService

```java
public sealed interface QueueService permits AerospikeQueueService
```

Internal service interface for queue persistence operations.

### Methods

| Method | Description |
|--------|-------------|
| `exists` | Checks if a queue exists in storage. |
| `get` | Retrieves a `QueueEntity` by name. |
| `store` | Persists a new `QueueEntity`. |
| `updateState` | Updates the active state of a queue. |
| `updateConcurrency` | Updates consumer concurrency in storage. |
| `updateShovelConfig` | Updates shovel configuration in storage. |
| `getQueues` | Returns the queue entities whose `active` flag matches the argument, not all of them. |
| `updateSweepProgress` | Advances the per-shard sweep pointers and the swept counter. |

---

## IgnisMQBundle\<T\>

```java
public abstract class IgnisMQBundle<T extends Configuration> implements ConfiguredBundle<T>
```

Dropwizard bundle for integrating IgnisMQ into a Dropwizard application.

### Abstract Method

| Method | Signature | Description |
|--------|-----------|-------------|
| `context` | `IgnisMQContext context(T config)` | Provide the storage, identity and coordination the manager is built from. Called once, during `run`. |

### IgnisMQContext

Built with `IgnisMQContext.builder()`.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `clientId` | `String` | Yes | Client identifier. |
| `farmId` | `String` | Yes | Farm / cluster identifier. |
| `storage` | `BaseStorage` | Yes | Storage backend. |
| `curatorFramework` | `CuratorFramework` | Yes | ZooKeeper client for leader election. |
| `settings` | `IgnisMQSettings` | No | Defaults to `IgnisMQSettings.defaults()`. |
| `console` | `ConsoleConfiguration` | No | Defaults to `ConsoleConfiguration.defaults()`: console and dashboard on, five-second cache. See the [console guide](../operations/console.md). |

Required fields are `@NonNull`, so a missing one throws `NullPointerException` when the context is built.

### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `getIgnisMQManager` | `IgnisMQManager getIgnisMQManager()` | Returns the initialized `IgnisMQManager` instance. |

---

## IgnisMQException

```java
public class IgnisMQException extends RuntimeException
```

### Fields

| Field | Type | Description |
|-------|------|-------------|
| `errorCode` | `ErrorCode` | The specific error code for this exception. |

### Static Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `propagate` | `static IgnisMQException propagate(Throwable t)` | Wraps a throwable as an `IgnisMQException`. |
| `propagate` | `static IgnisMQException propagate(String message, Throwable t)` | Wraps with a custom message. |
| `propagate` | `static IgnisMQException propagate(ErrorCode errorCode, Throwable t)` | Wraps with a specific error code. |

---

## ErrorCode

```java
public enum ErrorCode
```

| Value | Description |
|-------|-------------|
| `QUEUE_ALREADY_EXISTS` | A queue with the given name is already active. |
| `QUEUE_NOT_FOUND` | No queue exists with the given name. |
| `NOT_IMPLEMENTED` | Declared for an unsupported storage backend. Unreachable today: `BaseStorage` is sealed and permits only `AerospikeStorage`. |
| `AEROSPIKE_ERROR` | An error occurred in the Aerospike layer. |
| `INVALID_REQUEST` | The request failed validation. |
| `MAX_ALLOWED_CONSUMERS_EXCEEDED` | Consumer or shovel count would exceed `MAX_CONSUMERS_ALLOWED` (100). |
| `INVALID_SHOVEL_TIME_INTERVAL` | Shovel interval is negative or exceeds 86,400 seconds. |
| `INVALID_MESSAGE_HANDLER` | The specified message handler type is not registered. |
| `INTERNAL_ERROR` | An unexpected internal error occurred. |
| `QUEUE_FULL` | `publish` refused: the queue is at its [backpressure](#backpressure) `maxDepth`. Retry later. |

---

## QueueStat

```java
@Data @Builder
public class QueueStat
```

### Fields

| Field | Type | Description |
|-------|------|-------------|
| `name` | `String` | Queue name. |
| `active` | `boolean` | Always `true`. The gauge reports only queues that are active in storage **and** held by this process, so anything it emits is both. |
| `published` | `long` | Total published count. |
| `consumed` | `long` | Total consumed count. |
| `unConsumed` | `long` | Unconsumed count (`published - consumed`). |
| `sidelined` | `long` | Total sidelined count. |
| `shovelled` | `long` | Total shovelled count. |
| `backpressure` | `Backpressure` | The queue's limit as the leader last read it; `null` when none. `depth()` = unconsumed + sidelined + dead. |

---

## Constants

The constants that affect behaviour a caller can observe. `Constants.java` also holds set-name formats, sweep batch sizes and fire-history sizing that are internal to the storage layout:

| Constant | Value | Description |
|----------|-------|-------------|
| `DEFAULT_SHARDS` | `8` | Default shards per queue. Was 32; lowered because every shard widens active-shard discovery. Existing queues keep their persisted count. |
| `INITIAL_DELAY_IN_MS` | `1000` | Delay before the first consumer poll (1 second). Was 120000. |
| `WATCHER_INITIAL_DELAY_IN_MS` | `60000` | Initial delay before the watcher starts (1 minute). |
| `SHOVEL_DELAY_IN_MS` | `10000` | Delay before **retrying a one-shot shovel that failed** (10 seconds). The delay before the first shovel run is `INITIAL_DELAY_IN_MS`. |
| `DEFAULT_DURATION_DAY` | `2` | Default TTL duration in days. |
| `MAX_ALLOWED_SHOVEL_TIME_INTERVAL_IN_SECONDS` | `86400` | Maximum shovel interval (24 hours). |
| `MAX_DURATION_ALLOWED_IN_SECONDS` | `31536000` | Maximum TTL duration (1 year). |
| `REFRESH_INTERVAL_IN_MS` | `300000` | Queue refresh interval (5 minutes). |
| `MAX_CONSUMERS_ALLOWED` | `100` | Maximum consumers per queue. |
| `TTL_FACTOR_FOR_QUEUE_EXPIRY` | `2` | Multiplier applied to queue expiry for internal storage TTL. |
| `PARALLEL_FACTOR` | `64` | Sweep parallelism across queues. |
| `DEFAULT_WORKER_THREADS` | `256` | Default ceiling for the worker and handler pools. |
| `SCHEDULER_CONTROL_THREADS` | `4` | Fixed size of the control pool: watcher, sweeper and the queue-depth publish/read tasks. |
| `CONSUMER_RUN_BUDGET_IN_MS` | `30000` | How long one consumer invocation may hold a worker thread. |
| `DEFAULT_HANDLER_TIMEOUT_IN_MINS` | `10` | Default handler execution budget. |
| `MAX_HANDLER_TIMEOUT_IN_MINS` | `30` | Ceiling for `handlerTimeoutInMins`. Also clamped to half of `sweepDuration`. |
| `HANDLER_SATURATION_GRACE_IN_MS` | `1000` | How long a batch waits for a handler thread before being refused. |
| `SCHEDULER_SHUTDOWN_GRACE_IN_MS` | `10000` | How long `stop()` waits for tasks to finish. |
| `MAX_SWEEP_DURATION_IN_MS` | `43200000` | Sweep look-back ceiling (12 hours). |
