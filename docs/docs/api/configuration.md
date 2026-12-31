# Configuration Reference

Complete reference for every configurable parameter in IgnisMQ.

---

## IgnisMQManager Constructor Parameters

The `IgnisMQManager` is the primary entry point. Every parameter except `settings` is required.

| Parameter          | Type               | Description                                                                                                        |
|--------------------|--------------------|--------------------------------------------------------------------------------------------------------------------|
| `clientId`         | `String`           | Unique identifier for this application. Used in Aerospike set names (`{farmId}_{clientId}_ignis_queues`) and ZooKeeper paths (`/{clientId}-ignis-workers/`). Not used in metric names. |
| `storage`          | `BaseStorage`      | Storage backend implementation. Currently only `AerospikeStorage` is supported.                                    |
| `mapper`           | `ObjectMapper`     | Jackson `ObjectMapper` used for message serialization and deserialization.                                          |
| `meterRegistry`    | `MeterRegistry`    | Micrometer registry for publishing ignisMQ and Magazine timers and counters.                                       |
| `curatorFramework` | `CuratorFramework` | Apache Curator client for ZooKeeper-based leader election.                                                         |
| `farmId`           | `String`           | Deployment or datacenter identifier. Used as a prefix in Aerospike set names. Not used in metric names - meters are tagged, and neither identifier is a tag. |
| `settings`         | `IgnisMQSettings`  | Worker pool, metrics, registry, consumer, Magazine and queue-depth settings. **Optional** — `null` means `IgnisMQSettings.defaults()`.                 |

An eight-parameter form additionally takes a `StorageClient` before `curatorFramework`, for callers who want to share one database connection. The caller keeps ownership of a client passed this way, so `stop()` leaves it open.

---

## CreateQueueRequest

Defines all properties of a queue at creation time.

| Field                | Type             | Default              | Constraints                  | Description                                                                                          |
|----------------------|------------------|----------------------|------------------------------|------------------------------------------------------------------------------------------------------|
| `name`               | `String`         | *(required)*         | `@NotBlank`                  | Unique queue name.                                                                                   |
| `shards`             | `Integer`        | `8`                  | `@Min(1)` `@Max(512)`       | Shards the queue is partitioned into. Can be raised later (`increaseShards`), never lowered. |
| `queueType`          | `QueueType`      | `EPHEMERAL`          | Fixed at creation            | `EPHEMERAL`: expires after `queueExpiry`. `PERSISTENT`: lives until deleted; must not set `queueExpiry`. |
| `messageExpiry`      | `TimeToLive`     | 2 days               | &le; 1 year, or `TimeToLive.never()` (persistent only) | How long an unconsumed message is retained. A sidelined message gets a fresh expiry. |
| `maxAttempts`        | `int`            | `5`                  | &ge; 1, or `-1` (unlimited)  | Failed deliveries (rejected, exception, timeout, abandoned by a crashed consumer) before a message moves to the dead store instead of the sideline. Fixed at creation; queues created before 2.2 are unlimited. |
| `queueExpiry`        | `TimeToLive`     | 2 days (ephemeral); none (persistent) | Ephemeral: &ge; `messageExpiry`. Persistent: must be unset | How long an ephemeral queue lives.               |
| `concurrency`        | `int`            | *(required)*         | `@Min(1)` `@Max(100)`       | Consumers for this queue, in **this** process. A target share of `workerThreads`, not dedicated threads. |
| `messageHandlerType` | `String`         | *(required)*         | `@NotNull`                   | Identifier used to look up the registered `MessageHandler` for this queue.                           |
| `shovelConfig`       | `ShovelConfig`   | `null` *(disabled)*  | —                            | If set, enables the shovelling process for retrying failed messages. See [ShovelConfig](#shovelconfig). |
| `sweepDurationInMins`| `int`            | `20`                 | `@Min(5)` `@Max(300)`       | **Age threshold, not an interval.** A message claimed longer ago than this is treated as abandoned. The sweep itself runs every `sweeper.periodMs` (15 minutes). Capped at 12 hours. |
| `handlerTimeoutInMins`| `int`           | `10`                 | `@Min(1)` `@Max(30)`        | How long a handler may run before its message is sidelined. Clamped to at most half of `sweepDuration`. |
| `batchingConfig`     | `BatchingConfig` | `null` *(single-message mode)* | —                    | If set, enables batched delivery. See [BatchingConfig](#batchingconfig).                             |
| `dedupe`             | `Dedupe`         | `null` *(off)*       | `window`: finite `TimeToLive`, default 1 day | Each message id is stored once per `window`, consumed or not. A duplicate publish returns `true`, stores nothing and counts `ignismq.publish.duplicate`. A publish without an id is refused (`INVALID_REQUEST`). Best effort: never drops a message, but concurrent publishes of one id, or a failed marker write, can let a duplicate through. Costs one extra read and write per publish. Fixed at creation. |
| `deliveryProfile`    | `DeliveryProfile`| `STANDARD`           | Fixed at creation            | Pickup latency against background reads. See [DeliveryProfile](#deliveryprofile). |
| `backpressure`       | `Backpressure`   | `null` *(no limit)*  | `maxDepth` &ge; 1 (default 10,000,000); `warnAtPct` 1–99 (default 70) | Publish warns from `warnAtPct`% of `maxDepth` and is refused with `QUEUE_FULL` at `maxDepth` (pending + sidelined + dead). Soft limit from the leader's depth snapshot (~80 s stale). Changeable later with `updateBackpressure`. See [Backpressure](api-reference.md#backpressure). |

## DeliveryProfile

How quickly consumers notice new messages, against how many background reads they make. Applies to
the queue's consumers on every instance.

| Profile | Poll period | Idle pause cap | Active-shard refresh | Use for |
|---|---|---|---|---|
| `LOW_LATENCY` | 250 ms | 1 s | 2 s | Delay-sensitive queues. More background reads per instance per queue |
| `STANDARD` *(default)* | 1 s | 32 s | 8 s | Most queues |
| `BACKGROUND` | 5 s | 60 s | 30 s | Bulk / campaign queues where minutes of delay are fine; fewest reads |

The idle pause starts at one poll period and doubles to the cap; it ends on a delivered message, a
local publish, or Magazine's cached active-shard count rising above 0, so the cap is the worst-case
delay before a message published on another instance is picked up. The busy pause after a storage
failure is `consumer.busyPauseMinTicks..MaxTicks` poll periods. Active-shard refresh is jittered by
`magazine.activeShardRefreshJitterPercent`.

## IgnisMQSettings

Process-wide tunables, passed as the manager's last constructor argument. `null` means
`IgnisMQSettings.defaults()`.

| Field | Type | Default | Description |
|---|---|---|---|
| `workerThreads` | `int` | `256` | Ceiling on threads running consumers and shovels, and on those running message handlers. Size it as **concurrently active queues x their concurrency**, not as total configured consumers. |
| `metricsEnabled` | `boolean` | `true` | When false, every `ignismq.*` meter becomes a no-op — and so do Magazine's `magazine.*` meters. |
| `perQueueStorageMetrics` | `boolean` | `false` | When false, Magazine's `magazine.*` meters are folded into `magazine=main` and `magazine=sideline` for the whole process rather than kept per queue. Turn on to find which queue drives storage load. `ignismq.*` meters are per queue either way. |
| `registry` | `RegistryConfig` | see below | Queue-registry listing cache and retries. |
| `consumer` | `ConsumerConfig` | see below | Consumer pause after a transient storage failure. Poll period and idle backoff come from each queue's [delivery profile](#deliveryprofile). |
| `magazine` | `MagazineConfig` | see below | Magazine storage tuning for every queue. |
| `queueDepthMetrics` | `QueueDepthMetricsConfig` | see below | Leader-computed, shared queue depth. Always on. |
| `sweeper` | `SweeperConfig` | see below | How often the leader sweeps for messages abandoned by a crashed consumer. |
| `drainTimeoutMs` | `long` | `10000` | On `stop()`, how long consumers may finish messages they already claimed. Anything still running is interrupted and put back on the main queue unchanged (not counted as an attempt). Keep it below your pod / Dropwizard shutdown grace period. |

### RegistryConfig

| Field | Default | Description |
|---|---|---|
| `cacheMs` | `30000` | How long a queue listing (a secondary-index query) is reused. Concurrent callers share one query. A local write updates that queue in the cache at once; a change made on another instance is seen at most this late. |
| `lookupCacheMs` | `10000` | When `getQueue` misses the local map it reads that one queue (a key read) and adopts it if active. The result, found or not, is reused for this long, and concurrent misses on one name share one read, so repeated lookups of a wrong name cost one read per name per interval. |
| `maxAttempts` | `2` | Attempts per registry call, the first included. Independent of the application's Aerospike `retries`. |
| `retryMinDelayMs` / `retryMaxDelayMs` | `50` / `150` | Random wait between attempts. |

### SweeperConfig

| Field | Default | Description |
|---|---|---|
| `periodMs` | `900000` (15 min) | Pause between sweep passes; at least `60000`. A crashed consumer's messages come back between `sweepDurationInMins` and that plus `periodMs` after they were claimed. Each pass reads every queue's checkpoint history, so shorter periods cost more leader reads. |
| `initialDelayMs` | `600000` (10 min) | Delay before the first pass after start. |

### ConsumerConfig

| Field | Default | Description |
|---|---|---|
| `busyPauseMinTicks` / `busyPauseMaxTicks` | `1` / `3` | After a transient storage failure (KEY_BUSY, timeout, retries exhausted) the queue's polls on this instance pause for a random number of poll periods (the queue's [delivery profile](#deliveryprofile); 1 s for `STANDARD`) in this range. Logged as one WARN per minute per queue, counted as `ignismq.poll{result=busy}`. |

### MagazineConfig

| Field | Default | Description |
|---|---|---|
| `activeShardRefreshJitterPercent` | `50` | Spread of the active-shard refresh around the queue's [delivery profile](#deliveryprofile) period (8 s ± 50% for `STANDARD`), so instances don't refresh in lockstep. |
| `fireHistoryEnabled` / `fireHistoryEntries` | `true` / `32` | Delivery-time checkpoints the sweeper relies on. Disabling them leaves the sweeper blind. |
| `inFlightWriteWaitMs` | `1000` | How long a consumer waits on a claimed slot whose write is still in flight. |
| `retry` | 3 attempts, 20-200 ms | Magazine's retry of transient Aerospike failures (capped exponential backoff, full jitter). |
| `durableDelete` | `true` | Deletes leave tombstones, so consumed messages cannot reappear after a cold restart and deletes replicate over XDR. **Aerospike Enterprise only: set `false` on Community Edition.** |
| `metadataMode` | `POINTERS_ONLY` | Applies only to magazines created from now on; an existing queue keeps its own. Every instance must run Magazine 2.0.2+ before the first such queue is created. |

### QueueDepthMetricsConfig

| Field | Default | Minimum | Description |
|---|---|---|---|
| `publishIntervalMs` | `60000` | `10000` | How often the leader reads every queue's metadata and writes the shared snapshot. |
| `readIntervalMs` | `20000` | `5000` | How often every instance re-reads the snapshot (one key while it fits one chunk of 500 queues). |

```java
IgnisMQSettings.builder()
    .workerThreads(128)
    .metricsEnabled(true)
    .perQueueStorageMetrics(false)
    .build();
```

!!! warning "`concurrency` changed meaning in 2.0"
    It used to mean one dedicated `Timer` thread per consumer. It now means a scheduled task
    competing for the shared worker pool. See the [upgrade notes](../upgrading.md).

---

### Validation Rules

- **Ephemeral:** `queueExpiry` &ge; `messageExpiry`; both finite.
- **Persistent:** `queueExpiry` must not be set; `messageExpiry` may be `TimeToLive.never()`.
- Finite durations must convert to &le; **31,536,000 seconds** (1 year) via `toSeconds()`.

---

## ShovelConfig

Controls the background shovelling process that retries side-lined messages.

| Field                | Type  | Default | Constraints          | Description                                                    |
|----------------------|-------|---------|----------------------|----------------------------------------------------------------|
| `timeIntervalInSecs` | `int` | `600`   | `@Max(86400)`        | Interval in seconds between shovel runs.                       |
| `concurrency`        | `int` | `4`     | `@Min(1)` `@Max(50)` | Number of concurrent shovel tasks on the shared worker pool.   |

---

## BatchingConfig

Enables batched message delivery to consumers instead of one-at-a-time processing.

| Field               | Type  | Default | Constraints            | Description                                                          |
|---------------------|-------|---------|------------------------|----------------------------------------------------------------------|
| `maxBatchSize`      | `int` | `2`     | `@Min(2)` `@Max(200000)` | Maximum number of messages collected into a single batch.            |
| `maxWaitTimeInSecs` | `int` | `1`     | `@Min(1)` `@Max(300)`    | Maximum seconds to wait for a batch to fill before delivering as-is. |

---

## TimeToLive

Represents a duration used for message and queue expiry.

| Field      | Type       | Constraints | Description                                      |
|------------|------------|-------------|--------------------------------------------------|
| `timeUnit` | `TimeUnit` | —           | One of `MINUTE`, `HOUR`, or `DAY`.               |
| `duration` | `int`      | &ge; 1, or `-1` | Number of time units; `-1` (`TimeToLive.never()`) means never expire. |

The maximum allowed value after conversion is **31,536,000 seconds** (1 year). `never()` is only
accepted as a **persistent** queue's `messageExpiry`.

**Examples:**

```java
// 2 days
new TimeToLive(TimeUnit.DAY, 2);

// 6 hours
new TimeToLive(TimeUnit.HOUR, 6);

// 30 minutes
new TimeToLive(TimeUnit.MINUTE, 30);

// never expire (persistent queues only)
TimeToLive.never();
```

---

## AerospikeStorage

The only storage backend currently supported.

| Parameter       | Type                       | Description                                              |
|-----------------|----------------------------|----------------------------------------------------------|
| `configuration` | `AerospikeConfiguration`   | Connection and client settings (from `aerospike-bundle`). |
| `namespace`     | `String`                   | Aerospike namespace where all queue data is stored.      |

---

## AerospikeConfiguration

Provided by `aerospike-bundle`. Common fields:

| Field                    | Type       | Description                                                 |
|--------------------------|------------|-------------------------------------------------------------|
| `hosts`                  | `List<AerospikeHost>` | Aerospike seed nodes. Each `AerospikeHost` carries a `host` and a `port`. |
| `retries`                | `int`      | Number of retry attempts for failed operations.             |
| `sleepBetweenRetries`    | `int`      | Milliseconds to wait between retries.                       |
| `socketTimeout`          | `int`      | Per-socket timeout in milliseconds.                         |
| `totalTimeout`           | `int`      | Total timeout for an operation including all retries (ms).  |
| `maxConnectionsPerNode`  | `int`      | Maximum connection pool size per Aerospike node.            |
| `threadPoolSize`         | `int`      | Size of the client-side thread pool for async operations.   |
| `replica`, `readModeSC`  | enums      | Applied to read, write and batch policies.                  |
| `rackId`, `rackAware`, `maxSocketIdle` | | Client policy. `maxSocketIdle` only when set.     |
| `queryMaxConcurrentNodes`, `shortQuery`, `queryRecordQueueSize`, `scanMaxConcurrentNodes`, `batchMaxConcurrentThreads` | | Query, scan and batch policies. |

Every client-policy field is applied (see [Aerospike backend](../backends/aerospike.md#client-configuration)); `id`, `namespaces`, health-check and metrics flags are aerospike-bundle features and are ignored.

---

## System Constants (Non-Configurable)

These values are defined in `Constants.java` and cannot be changed at runtime.

| Constant                      | Value       | Description                                                       |
|-------------------------------|-------------|-------------------------------------------------------------------|
| `INITIAL_DELAY_IN_MS`         | `1000`      | Delay (ms) before the first consumer poll cycle starts.           |
| `WATCHER_INITIAL_DELAY_IN_MS` | `60000`     | Delay (ms) before the watcher thread begins its first run.        |
| `REFRESH_INTERVAL_IN_MS`      | `300000`    | Interval (ms) between queue metadata refresh cycles.              |
| `SHOVEL_DELAY_IN_MS`          | `10000`     | Delay (ms) before retrying a one-shot shovel that failed. Not the first-run delay, which is `INITIAL_DELAY_IN_MS`. |
| `MAX_CONSUMERS_ALLOWED`       | `100`       | Hard cap on the number of concurrent consumers per queue.         |
| `TTL_FACTOR_FOR_QUEUE_EXPIRY` | `2`         | Internal multiplier applied to queue expiry for safety margin.    |
| `PARALLEL_FACTOR`             | `64`        | Parallelism level used for internal concurrent operations.        |

---

## Configuration Examples

### Production Configuration

A typical production setup with shovelling and batching enabled:

```java
ObjectMapper mapper = new ObjectMapper();
MeterRegistry meterRegistry = new SimpleMeterRegistry();
CuratorFramework curator = CuratorFrameworkFactory.newClient(
    "zk1.prod:2181,zk2.prod:2181,zk3.prod:2181",
    new RetryNTimes(3, 1000)
);
curator.start();

AerospikeConfiguration aerospikeConfig = AerospikeConfiguration.builder()
    .hosts(List.of(
        AerospikeHost.builder().host("aero1.prod").port(3000).build(),
        AerospikeHost.builder().host("aero2.prod").port(3000).build()))
    .maxConnectionsPerNode(300)
    .socketTimeout(100)
    .totalTimeout(1000)
    .retries(2)
    .build();

AerospikeStorage storage = new AerospikeStorage(aerospikeConfig, "ignismq");

IgnisMQManager manager = new IgnisMQManager(
    "order-service",   // clientId
    storage,
    mapper,
    meterRegistry,
    curator,
    "us-east-1",       // farmId
    IgnisMQSettings.builder().workerThreads(128).build()
);

CreateQueueRequest request = CreateQueueRequest.builder()
    .name("order-events")
    .shards(64)
    .messageExpiry(new TimeToLive(TimeUnit.DAY, 7))
    .queueExpiry(new TimeToLive(TimeUnit.DAY, 14))
    .concurrency(16)
    .messageHandlerType("orderEventHandler")
    .sweepDurationInMins(30)
    .shovelConfig(ShovelConfig.builder()
        .timeIntervalInSecs(300)
        .concurrency(8)
        .build())
    .batchingConfig(BatchingConfig.builder()
        .maxBatchSize(50)
        .maxWaitTimeInSecs(5)
        .build())
    .build();

manager.createQueue(request);
```

### Minimal Configuration

The simplest possible setup using all defaults:

```java
IgnisMQManager manager = new IgnisMQManager(
    "my-app",
    storage,
    new ObjectMapper(),
    new SimpleMeterRegistry(),
    curator,
    "local",
    null               // null means IgnisMQSettings.defaults()
);

CreateQueueRequest request = CreateQueueRequest.builder()
    .name("notifications")
    .concurrency(4)
    .messageHandlerType("notificationHandler")
    .build();
// Uses defaults: 8 shards, 2-day expiry, no shovel, no batching, 20-min sweep,
// 10-min handler timeout

manager.createQueue(request);
```

!!! warning "Expiry Constraint"
    For an `EPHEMERAL` queue, `queueExpiry` must be greater than or equal to `messageExpiry`. A
    `PERSISTENT` queue must not set `queueExpiry`. Violations fail at queue creation time.

!!! tip "Choosing Shard Count"
    The number of shards determines the maximum parallelism across your cluster. A good starting point is `number_of_instances * concurrency`. After creation it can be raised with `increaseShards`, never lowered.

!!! note "Batching Trade-offs"
    Batching increases throughput but adds latency equal to `maxWaitTimeInSecs` in the worst case. Use it when your handler benefits from processing multiple messages together (e.g., bulk database writes).
