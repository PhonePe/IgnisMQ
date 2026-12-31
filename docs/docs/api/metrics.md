# Metrics

Every meter IgnisMQ publishes, what it measures, and — just as important — what it does not.

!!! warning "Changed in 2.0"
    The old `commands.{queueName}_publish.all` / `commands.{queueName}_consume.all` timers are gone,
    along with the rest of the `commands.*` namespace. See the [upgrade notes](../upgrading.md).

## Naming

```
ignismq.<area>.<measurement>
```

Every dimension is a **tag**, never part of the name, so a queue is a tag value rather than a new
meter. Tag values come from closed sets, so cardinality is `queue count x a constant`.

| Tag | Values |
|---|---|
| `queue` | Queue name |
| `outcome` | `success`, `failure`, `acked`, `sidelined`, `ignored`, `requeued`, `dead`, `clean`, `timeout`, `saturated`, `retried`, `fatal` — depends on the meter |
| `reason` | `rejected`, `exception`, `unreadable`, `timeout`, `saturated`, `sideline_refused` |
| `result` | `message`, `empty` |
| `magazine` | `main`, `sideline` |
| `pool` | `control`, `worker` |
| `mode` | `pooled`, `refused` |

IgnisMQ also passes its `MeterRegistry` to Magazine, so `magazine.*` meters appear alongside these.

### How many meters a queue costs

- **Created with the queue:** `ignismq.publish{outcome=success}`, `ignismq.consume`,
  `ignismq.poll{message|empty}`, `ignismq.messages{outcome=acked}`, and the `ignismq.queue.*` gauges.
- **Created the first time they happen:** publish failures, every sideline reason, handler and shovel
  outcomes, timeouts, batch sizes, `ignored`/`sidelined` message counts. An absent meter reads as
  zero in rates and sums; an alert written as "this series exists and is 0" needs a default instead.
- **Magazine's `magazine.*` meters are not per queue** unless `perQueueStorageMetrics` is set. They
  are folded into `magazine=main` and `magazine=sideline` for the process: Aerospike calls by
  operation, read/write latency and claim outcomes describe storage, not one queue.
- **Removed when the queue stops running here** (deactivation, expiry): every meter tagged with the
  queue, and its Magazine meters if they are per queue.
- **Sweeps of queues not run here** (the leader sweeps every queue) record into the folded
  `main`/`sideline` series. With `perQueueStorageMetrics` they are not recorded, because nothing on
  this instance would ever remove those per-queue meters.

## The message path

| Meter | Type | Tags | Measures |
|---|---|---|---|
| `ignismq.publish` | Timer | `queue`, `outcome` | One `publish()` call: serialisation plus the storage write. A publish refused by backpressure is not recorded here |
| `ignismq.publish.rejected` | Counter | `queue` | Publishes refused with `QUEUE_FULL` (backpressure). Registered on first use. **Alert on this** |
| `ignismq.publish.duplicate` | Counter | `queue` | Publishes dropped because the id was already published within the queue's dedupe window. The publisher got `true`. Registered on first use |
| `ignismq.publish.depth.warn` | Counter | `queue` | Publishes accepted while the queue was past its backpressure warn threshold. Registered on first use |
| `ignismq.consume` | Timer | `queue` | **Processing one batch after it has been claimed.** See the scope note below |
| `ignismq.messages` | Counter | `queue`, `outcome` | Terminal disposition per message: `acked`, `sidelined`, `ignored`, `requeued` (interrupted by a drain timeout on `stop()` and put back on the main queue), or `dead` (reached `maxAttempts`; **alert on this**) |
| `ignismq.poll` | Counter | `queue`, `result` | Whether a poll returned work. A high `empty` rate means consumers are over-provisioned for the traffic. `busy` (registered on first use) is a poll that hit a transient storage failure (KEY_BUSY, timeout, retries exhausted) and paused the queue's polls for 1-3 s. Idle backoff (the queue's delivery profile) lowers the `empty` rate on idle queues: skipped ticks are not polls |
| `ignismq.sideline` | Counter | `queue`, `reason` | Why a message was sidelined, including `sideline_refused` |
| `ignismq.consumer.budget.exhausted` | Counter | `queue` | A consumer handed its thread back with work still waiting |

### Why a message was sidelined

`ignismq.sideline` is the meter to alert on, and its `reason` is what decides who gets paged. The
values are deliberately narrow, because they imply different fixes:

| `reason` | What happened | Where to look |
|---|---|---|
| `rejected` | The handler ran and returned `false` | The handler's own logic; usually a business outcome rather than a fault |
| `exception` | The handler ran and threw | A bug in the handler |
| `unreadable` | The stored payload could not be turned into the consumer's message type, so **the handler never saw this message**. The rest of its batch is unaffected | Publisher and consumer disagreeing about the format - most often a partial deploy |
| `timeout` | The handler exceeded `handlerTimeoutInMins`. The thread was released but the handler may still be running | Handler latency, and anything it calls downstream |
| `saturated` | No handler thread was free, so the batch was refused without running | `workerThreads`, and the pool saturation meters below |
| `sideline_refused` | The sideline write itself failed. **Nothing moved** - the payload is still in the main queue awaiting the sweeper | Storage health. This one is not a completed sideline |

!!! important "What `ignismq.consume` does not include"
    It starts **after** `fire()` has returned a batch, so it excludes the poll that claimed the
    messages. It covers deserialisation, the handler call, and the resulting deletes or sideline
    transfers.

    This matters when you compare it against `ignismq.handler.duration`: the difference between the
    two is deserialisation plus delete/sideline I/O, **not** the time spent fetching. To see fetch
    cost, use Magazine's own meters.

## The handler

| Meter | Type | Tags | Measures |
|---|---|---|---|
| `ignismq.handler.duration` | Timer | `queue`, `outcome` | The handler call alone. `outcome` is `success`, `failure`, `timeout` or `saturated` |
| `ignismq.handler.batch.size` | Summary | `queue` | Messages handed over per call. **Published only by queues that batch** — its absence is the honest signal that a queue does not, since a constant 1 would be indistinguishable from a batching consumer that never fills |
| `ignismq.handler.executions` | Counter | `mode` | `pooled` ran; `refused` never ran because no handler thread was free |
| `ignismq.handler.timeouts` | Counter | `queue` | Handler calls that exceeded `handlerTimeoutInMins` |
| `ignismq.handler.threads.active` | Gauge | — | Handler threads currently in use |

## Queue state

Gauges, served from one cluster-wide snapshot. The leader reads every queue's metadata every
`queueDepthMetrics.publishIntervalMs` (60 s) and writes one record; every instance re-reads that
record every `readIntervalMs` (20 s). A scrape never reads storage. Exported by the **leader only**,
so each queue appears once: aggregate with `max`, not `sum`, to ride over a leader change.

| Meter | Measures |
|---|---|
| `ignismq.queue.depth` | Backlog: published minus consumed |
| `ignismq.queue.published` | Lifetime messages published |
| `ignismq.queue.consumed` | Lifetime messages consumed |
| `ignismq.queue.sidelined` | Messages currently in the sideline queue |
| `ignismq.queue.shovelled` | Messages moved back out of the sideline |
| `ignismq.queue.dead` | Messages in the dead store (reached `maxAttempts`) |
| `ignismq.queue.lag` | Seconds the **oldest message currently waiting** has waited since it was published. Not the oldest message ever; absent when the queue is empty or its oldest messages predate envelopes |
| `ignismq.queue.sidelined.lag` | Seconds the oldest sidelined message has waited since it was sidelined |
| `ignismq.queue.dead.lag` | Seconds the oldest dead message has been dead |
| `ignismq.queue.expiry.headroom` | `messageExpiry − lag`: seconds until the oldest waiting message expires unconsumed. Absent when messages never expire |
| `ignismq.queue.max.depth` | The backpressure `maxDepth`. Absent for queues without a limit. Compare with depth + sidelined + dead |
| `ignismq.queue.consumers` | Consumers this process is running for the queue |

!!! note "Deactivated queues stop reporting"
    Their gauges are removed rather than frozen at a last value, so a deactivated queue cannot hold
    an alert open forever.

## Control plane

| Meter | Type | Tags | Measures |
|---|---|---|---|
| `ignismq.queue.create` | Timer | `outcome` | Queue creation |
| `ignismq.drain` | Timer | `outcome` | How long `stop()` waited for in-flight messages. `clean`: everything finished; `timeout`: some were interrupted and requeued. Mostly `timeout` means `drainTimeoutMs` is shorter than your handlers |
| `ignismq.queue.refresh` | Timer | `outcome` | One watcher pass reconciling queues against the database |
| `ignismq.sweep` | Timer | `queue`, `magazine`, `outcome` | One sweep pass over one magazine. **Failures are timed too** — refusing immediately and dying half way through a scan are different faults with the same outcome tag |
| `ignismq.sweep.rehomed` | Counter | `queue`, `magazine` | Abandoned messages moved to the sideline |
| `ignismq.shovel` | Timer | `queue`, `outcome` | One shovel pass |
| `ignismq.shovel.failed` | Counter | `queue` | Messages the shovel could neither move to the queue nor return to the sideline; left for the sweeper |
| `ignismq.shovel.moved` | Counter | `queue` | Messages the shovel re-homed. Counts the re-append-to-sideline fallback too, so it is "moved somewhere safe", not strictly "moved to main" |

## Pools

Tagged `pool=control` or `pool=worker`. The handler pool reports through the `ignismq.handler.*`
meters above instead.

| Meter | Type | Measures |
|---|---|---|
| `ignismq.pool.threads` | Gauge | Current pool size |
| `ignismq.pool.threads.max` | Gauge | Ceiling this pool may grow to |
| `ignismq.pool.tasks.active` | Gauge | Tasks currently executing |
| `ignismq.pool.tasks.due` | Gauge | **Overdue** tasks, not queued ones. Every idle periodic task sits in the queue awaiting its next due time, so a raw queue size cannot tell idle from saturated |
| `ignismq.pool.task.wait` | Timer | Time a task spent waiting for a thread after becoming due |
| `ignismq.pool.task.failures` | Counter | Tasks that threw. Additionally tagged `outcome` |

`ignismq.pool.task.failures` is the one pool meter with a second tag, and the two values mean very
different things:

| `outcome` | Meaning |
|---|---|
| `retried` | The task threw an `Exception`. It is still scheduled and will run again |
| `fatal` | The task threw an `Error`. **Its schedule is gone until the process restarts** — rescheduling through an `OutOfMemoryError` would loop on a condition that cannot clear, so it is deliberately not retried |

A single `outcome=fatal` is therefore a restart-level event, not a rate to watch.

## Turning metrics off

```java
IgnisMQSettings.builder().metricsEnabled(false).build();
```

This silences every `ignismq.*` meter **and Magazine's `magazine.*` meters**, because a caller cannot
reasonably be asked to configure a transitive dependency they never chose. Every call site keeps
working — recordings go to a sink — so disabling instrumentation never becomes a second code path.

## Dropwizard

`ignismq-dw-bundle` bridges all of the above into the application's `MetricRegistry`, and adds one
Dropwizard-native gauge:

| Metric | Notes |
|---|---|
| `ignis.queue.stats` | The shared depth snapshot, on every instance; no storage read per scrape |
