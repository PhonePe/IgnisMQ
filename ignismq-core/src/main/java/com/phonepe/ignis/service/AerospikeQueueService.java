/**
 * Copyright (c) 2026 Original Author(s), PhonePe India Pvt. Ltd.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.phonepe.ignis.service;

import com.aerospike.client.Record;
import com.aerospike.client.*;
import com.aerospike.client.cdt.MapOperation;
import com.aerospike.client.cdt.MapPolicy;
import com.aerospike.client.policy.RecordExistsAction;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.client.query.Filter;
import com.aerospike.client.query.IndexType;
import com.aerospike.client.query.RecordSet;
import com.aerospike.client.query.Statement;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.rholder.retry.*;
import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.common.QueueType;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.config.RegistryConfig;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.metric.QueueStat;
import com.phonepe.ignis.utils.Constants;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * @author shantanu.tiwari
 */
@Slf4j
public final class AerospikeQueueService implements QueueService {
    private static final int DO_NOT_UPDATE_TTL = -2;
    private static final int INDEX_POLL_MS = 100;
    private static final long UNKNOWN = -1L;
    private static final String ACTIVE_BIN = "active";
    private static final String MESSAGE_EXPIRY_BIN = "messageExpiry";
    private static final String SHARDS_BIN = "shards";
    private static final String QUEUE_EXPIRY_BIN = "queueExpiry";
    private static final String CONCURRENCY_BIN = "concurrency";
    private static final String MESSAGE_HANDLER_TYPE_BIN = "handlerType";
    private static final String SHOVEL_TIME_INTERVAL_IN_SECS_BIN = "shovelInterval";
    private static final String SHOVEL_CONCURRENCY_BIN = "shovelConcur";
    private static final String CREATED_AT_BIN = "createdAt";
    private static final String SWEEP_POINTERS_BIN = "sweepPointers";
    private static final String SWEPT_COUNTER_BIN = "sweptCounter";
    private static final String SIDELINE_SWEEP_POINTERS_BIN = "sidelineSweep";
    private static final String SIDELINE_SWEPT_COUNTER_BIN = "sidelineSwept";
    private static final String SWEEP_DURATION_BIN = "sweepDuration";
    private static final String HANDLER_TIMEOUT_BIN = "handlerTimeout";
    private static final String MAX_BATCH_SIZE = "maxBatchSize";
    private static final String MAX_WAIT_TIME = "maxWaitTime";
    private static final String QUEUE_TYPE_BIN = "queueType";
    private static final String MAX_ATTEMPTS_BIN = "maxAttempts";
    private static final String MAX_DEPTH_BIN = "bpMaxDepth";
    private static final String WARN_AT_PCT_BIN = "bpWarnPct";
    private static final String DEDUPE_WINDOW_BIN = "dedupeWindow";
    private static final String DELIVERY_PROFILE_BIN = "deliveryProfile";
    private static final String SET_FORMAT = "%s_%s_ignis_queues";
    private static final String STATS_SET_FORMAT = "%s_%s_ignis_stats";
    private static final String STATS_KEY_PREFIX = "queue_depth_";
    private static final String STATS_BIN = "stats";
    private static final String STATS_CHUNKS_BIN = "chunks";

    private final IAerospikeClient client;
    private final String namespace;
    private final String setName;
    /** Separate from the registry set, so the snapshot can never collide with a queue name. */
    private final String statsSetName;
    private final Retryer<Object> retryer;
    /**
     * Keyed by the active flag. Every write, even a failed one (a timed-out write may still have
     * landed), patches just that queue in.
     */
    private final LoadingCache<Boolean, Map<String, QueueEntity>> queues;
    private final LoadingCache<String, Optional<QueueEntity>> lookups;

    public AerospikeQueueService(final IAerospikeClient client,
                                 final RegistryConfig config,
                                 final String namespace,
                                 final String clientId,
                                 final String farmId) {
        this.client = client;
        this.namespace = namespace;
        this.setName = getSetName(farmId, clientId);
        this.statsSetName = String.format(STATS_SET_FORMAT, farmId, clientId);
        this.retryer = RetryerBuilder.newBuilder()
                .retryIfExceptionOfType(AerospikeException.class)
                .withStopStrategy(StopStrategies.stopAfterAttempt(config.getMaxAttempts()))
                .withWaitStrategy(WaitStrategies.randomWait(config.getRetryMinDelayMs(), TimeUnit.MILLISECONDS,
                        config.getRetryMaxDelayMs(), TimeUnit.MILLISECONDS))
                .withBlockStrategy(BlockStrategies.threadSleepStrategy())
                .build();
        this.queues = Caffeine.newBuilder()
                // Counted from load only: a patch by a local write must not extend the listing's life.
                .expireAfter(Expiry.<Boolean, Map<String, QueueEntity>>creating(
                        (active, listing) -> Duration.ofMillis(config.getCacheMs())))
                .build(this::queryQueues);
        if (config.getLookupCacheMs() < 0) {
            throw new IllegalArgumentException("registry.lookupCacheMs must be >= 0");
        }
        this.lookups = Caffeine.newBuilder()
                .maximumSize(Constants.REGISTRY_LOOKUP_CACHE_MAX_ENTRIES)
                .expireAfterWrite(Duration.ofMillis(config.getLookupCacheMs()))
                .build(this::get);
        createIndex(String.format("%s_%s", setName, ACTIVE_BIN), ACTIVE_BIN, IndexType.STRING);
    }

    @Override
    public boolean exists(final String name) {
        try {
            return (Boolean) retryer.call(() ->
                    client.exists(client.getReadPolicyDefault(), new Key(namespace, setName, name)));
        } catch (Exception e) {
            log.error("Error getting queue record from AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        }
    }

    @Override
    public Optional<QueueEntity> get(final String name) {
        try {
            final Record record = (Record) retryer.call(() ->
                    client.get(client.getReadPolicyDefault(), new Key(namespace, setName, name)));
            return Objects.nonNull(record) ?
                    Optional.of(buildQueueEntity(record))
                    : Optional.empty();
        } catch (Exception e) {
            log.error("Error getting queue record from AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        }
    }

    @Override
    public Optional<QueueEntity> lookup(final String name) {
        return lookups.get(name);
    }

    @Override
    public void store(final String name, final QueueEntity entity, final int ttl) {
        try {
            retryer.call(() -> {
                final List<Bin> binList = new ArrayList<>();
                binList.add(new Bin(ACTIVE_BIN, Boolean.toString(entity.isActive())));
                binList.add(new Bin(MESSAGE_EXPIRY_BIN, entity.getMessageExpiry()));
                binList.add(new Bin(SHARDS_BIN, entity.getShards()));
                binList.add(new Bin(QUEUE_EXPIRY_BIN, entity.getQueueExpiry()));
                binList.add(new Bin(CONCURRENCY_BIN, entity.getConcurrency()));
                binList.add(new Bin(MESSAGE_HANDLER_TYPE_BIN, entity.getMessageHandlerType()));
                binList.add(new Bin(SHOVEL_CONCURRENCY_BIN, entity.getShovelConcurrency()));
                binList.add(new Bin(SHOVEL_TIME_INTERVAL_IN_SECS_BIN, entity.getShovelTimeIntervalInSecs()));
                binList.add(new Bin(CREATED_AT_BIN, entity.getCreatedAt()));
                binList.add(new Bin(SWEEP_DURATION_BIN, entity.getSweepDuration()));
                binList.add(new Bin(HANDLER_TIMEOUT_BIN, entity.getHandlerTimeout()));
                binList.add(new Bin(QUEUE_TYPE_BIN, entity.type().name()));
                binList.add(new Bin(MAX_ATTEMPTS_BIN, entity.getMaxAttempts()));
                binList.addAll(backpressureBins(entity.getBackpressure()));
                binList.add(new Bin(DEDUPE_WINDOW_BIN, entity.getDedupeWindow()));
                binList.add(new Bin(DELIVERY_PROFILE_BIN, entity.profile().name()));
                if (Objects.nonNull(entity.getBatchingConfig())) {
                    binList.add(new Bin(MAX_BATCH_SIZE, entity.getBatchingConfig().getMaxBatchSize()));
                    binList.add(new Bin(MAX_WAIT_TIME, entity.getBatchingConfig().getMaxWaitTimeInSecs()));
                }
                client.put(createWritePolicy(ttl), new Key(namespace, setName, name), binList.toArray(new Bin[0]));
                return true;
            });
        } catch (Exception e) {
            log.error("Error storing queue record in AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        } finally {
            refreshCached(name);
        }
    }

    @Override
    public void updateState(final String name, final boolean active) {
        try {
            retryer.call(() -> {
                final List<Bin> binList = new ArrayList<>();
                binList.add(new Bin(ACTIVE_BIN, Boolean.toString(active)));
                client.put(createWritePolicy(DO_NOT_UPDATE_TTL), new Key(namespace, setName, name), binList.toArray(new Bin[0]));
                return true;
            });
        } catch (Exception e) {
            log.error("Error updating queue state in AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        } finally {
            refreshCached(name);
        }
    }

    @Override
    public void updateConcurrency(final String name, final int concurrency) {
        try {
            retryer.call(() -> {
                final List<Bin> binList = new ArrayList<>();
                binList.add(new Bin(CONCURRENCY_BIN, concurrency));
                client.put(createWritePolicy(DO_NOT_UPDATE_TTL), new Key(namespace, setName, name), binList.toArray(new Bin[0]));
                return true;
            });
        } catch (Exception e) {
            log.error("Error updating concurrency in AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        } finally {
            refreshCached(name);
        }
    }

    @Override
    public void updateShovelConfig(final String name, final int shovelConcurrency, final int shovelTimeInterval) {
        try {
            retryer.call(() -> {
                final List<Bin> binList = new ArrayList<>();
                binList.add(new Bin(SHOVEL_CONCURRENCY_BIN, shovelConcurrency));
                binList.add(new Bin(SHOVEL_TIME_INTERVAL_IN_SECS_BIN, shovelTimeInterval));
                client.put(createWritePolicy(DO_NOT_UPDATE_TTL), new Key(namespace, setName, name), binList.toArray(new Bin[0]));
                return true;
            });
        } catch (Exception e) {
            log.error("Error updating concurrency in AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        } finally {
            refreshCached(name);
        }
    }

    @Override
    public void updateShards(final String name, final int shards) {
        try {
            retryer.call(() -> {
                client.put(updatePolicy(), new Key(namespace, setName, name), new Bin(SHARDS_BIN, shards));
                return true;
            });
        } catch (Exception e) {
            log.error("Error updating shards in AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        } finally {
            refreshCached(name);
        }
    }

    @Override
    public void updateBackpressure(final String name, final Backpressure backpressure) {
        try {
            retryer.call(() -> {
                client.put(updatePolicy(), new Key(namespace, setName, name),
                        backpressureBins(backpressure).toArray(new Bin[0]));
                return true;
            });
        } catch (Exception e) {
            log.error("Error updating backpressure in AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        } finally {
            refreshCached(name);
        }
    }

    @Override
    public Map<String, QueueEntity> getQueues(final boolean active) {
        try {
            return new HashMap<>(queues.get(active));
        } catch (IgnisMQException e) {
            throw e;
        } catch (Exception e) {
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        }
    }

    /**
     * Written in chunks of {@link Constants#QUEUE_DEPTH_CHUNK_SIZE} queues so the snapshot stays
     * under the write-block size however many queues there are. Chunk 0 carries the chunk count
     * and is written last, so a reader never follows a count to chunks not yet written.
     */
    @Override
    public void storeQueueStats(final List<QueueStat> unordered, final int ttlSeconds) {
        // Sorted so a queue lands in the same chunk whoever publishes, even across a leader change.
        final List<QueueStat> stats = unordered.stream()
                .sorted(Comparator.comparing(QueueStat::getName)).toList();
        final List<Map<String, List<Long>>> chunks = new ArrayList<>();
        for (int from = 0; from < stats.size() || chunks.isEmpty(); from += Constants.QUEUE_DEPTH_CHUNK_SIZE) {
            // queue -> [published, consumed, sidelined, shovelled, dead, lag, sidelinedLag, deadLag,
            // expiryHeadroom, maxDepth, warnAtPct]; unconsumed is derived on read, -1 stands for an
            // unknown lag or no backpressure.
            final Map<String, List<Long>> chunk = new HashMap<>();
            stats.subList(from, Math.min(from + Constants.QUEUE_DEPTH_CHUNK_SIZE, stats.size()))
                    .forEach(stat -> chunk.put(stat.getName(), List.of(stat.getPublished(),
                            stat.getConsumed(), stat.getSidelined(), stat.getShovelled(), stat.getDead(),
                            orUnknown(stat.getLag()), orUnknown(stat.getSidelinedLag()),
                            orUnknown(stat.getDeadLag()), orUnknown(stat.getExpiryHeadroom()),
                            maxDepth(stat.getBackpressure()), warnAtPct(stat.getBackpressure()))));
            chunks.add(chunk);
        }
        try {
            for (int index = chunks.size() - 1; index >= 0; index--) {
                final Bin chunk = new Bin(STATS_BIN, chunks.get(index));
                final Key key = statsKey(index);
                final Bin[] bins = index == 0
                        ? new Bin[]{chunk, new Bin(STATS_CHUNKS_BIN, chunks.size())}
                        : new Bin[]{chunk};
                retryer.call(() -> {
                    client.put(createWritePolicy(ttlSeconds), key, bins);
                    return true;
                });
            }
        } catch (Exception e) {
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        }
    }

    /** One get when the snapshot fits one chunk; a batch get of the rest otherwise. */
    @Override
    public List<QueueStat> getQueueStats() {
        try {
            final Record first = (Record) retryer.call(() -> client.get(client.getReadPolicyDefault(), statsKey(0)));
            if (Objects.isNull(first)) {
                return List.of();
            }
            final List<QueueStat> stats = new ArrayList<>();
            addStats(first, stats);
            final int chunks = first.getInt(STATS_CHUNKS_BIN);
            if (chunks > 1) {
                final Key[] keys = new Key[chunks - 1];
                for (int index = 1; index < chunks; index++) {
                    keys[index - 1] = statsKey(index);
                }
                final Record[] rest = (Record[]) retryer.call(() -> client.get(client.getBatchPolicyDefault(), keys));
                // A chunk can expire between reads; its queues are simply missing until the next publish.
                Arrays.stream(rest).filter(Objects::nonNull).forEach(chunk -> addStats(chunk, stats));
            }
            return stats;
        } catch (Exception e) {
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        }
    }

    @Override
    public void updateSweepProgress(final String queueName, final boolean isSideline,
                                    final Map<String, Long> shardPointers, final long sweptCounter) {
        if (shardPointers.isEmpty()) {
            return;
        }
        final String sweepPointersBin = isSideline ? SIDELINE_SWEEP_POINTERS_BIN : SWEEP_POINTERS_BIN;
        final String sweptCounterBin = isSideline ? SIDELINE_SWEPT_COUNTER_BIN : SWEPT_COUNTER_BIN;
        try {
            retryer.call(() -> {
                final List<Operation> operations = new ArrayList<>();
                shardPointers.forEach((shardId, pointer) -> operations.add(
                        MapOperation.put(new MapPolicy(), sweepPointersBin,
                                new Value.StringValue(shardId), new Value.LongValue(pointer))));
                operations.add(Operation.put(new Bin(sweptCounterBin, sweptCounter)));
                client.operate(createWritePolicy(DO_NOT_UPDATE_TTL),
                        new Key(namespace, setName, queueName),
                        operations.toArray(new Operation[0]));
                return true;
            });
        } catch (Exception e) {
            log.error("Error updating sweep progress in AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        } finally {
            refreshCached(queueName);
        }
    }

    private Map<String, QueueEntity> queryQueues(final boolean active) {
        final Map<String, QueueEntity> activeQueuesMap = new HashMap<>();
        final Statement statement = new Statement();
        statement.setNamespace(namespace);
        statement.setSetName(setName);
        statement.setFilter(Filter.equal(ACTIVE_BIN, Boolean.toString(active)));
        try {
            final RecordSet rs = (RecordSet) retryer.call(() ->
                    client.query(client.getQueryPolicyDefault(), statement));
            rs.iterator().forEachRemaining(keyRecord ->
                    activeQueuesMap.put(
                            ((String) keyRecord.key.userKey.getObject()),
                            buildQueueEntity(keyRecord.record)
                    )
            );
            return Collections.unmodifiableMap(activeQueuesMap);
        } catch (Exception e) {
            log.error("Error getting queues from AS", e);
            throw IgnisMQException.propagate(ErrorCode.AEROSPIKE_ERROR, e);
        }
    }

    /**
     * Re-reads one queue and patches it into the cached listings; drops the whole cache if the
     * read fails. A listing that is mid-load is patched once it lands.
     */
    private void refreshCached(final String name) {
        lookups.invalidate(name);
        final Optional<QueueEntity> current;
        try {
            current = get(name);
        } catch (Exception e) {
            queues.invalidateAll();
            return;
        }
        for (final boolean active : new boolean[]{true, false}) {
            queues.asMap().computeIfPresent(active, (key, listing) -> {
                final Map<String, QueueEntity> patched = new HashMap<>(listing);
                patched.remove(name);
                current.filter(entity -> entity.isActive() == key)
                        .ifPresent(entity -> patched.put(name, entity));
                return Collections.unmodifiableMap(patched);
            });
        }
    }

    private Key statsKey(final int chunk) {
        return new Key(namespace, statsSetName, STATS_KEY_PREFIX + chunk);
    }

    @SuppressWarnings("unchecked")
    private static void addStats(final Record statsRecord, final List<QueueStat> stats) {
        final Map<String, List<Long>> chunk = (Map<String, List<Long>>) statsRecord.getMap(STATS_BIN);
        if (Objects.isNull(chunk)) {
            return;
        }
        chunk.forEach((name, values) -> stats.add(QueueStat.builder()
                .name(name)
                .active(true)
                .published(values.get(0))
                .consumed(values.get(1))
                .unConsumed(Math.max(values.get(0) - values.get(1), 0L))
                .sidelined(values.get(2))
                .shovelled(values.get(3))
                .dead(valueAt(values, 4))
                .lag(lagAt(values, 5))
                .sidelinedLag(lagAt(values, 6))
                .deadLag(lagAt(values, 7))
                .expiryHeadroom(lagAt(values, 8))
                .backpressure(backpressureAt(values, 9))
                .build()));
    }

    private static long maxDepth(final Backpressure backpressure) {
        return Objects.isNull(backpressure) ? UNKNOWN : backpressure.getMaxDepth();
    }

    private static long warnAtPct(final Backpressure backpressure) {
        return Objects.isNull(backpressure) ? UNKNOWN : backpressure.getWarnAtPct();
    }

    private static Backpressure backpressureAt(final List<Long> values, final int index) {
        return values.size() > index + 1 && values.get(index) != UNKNOWN
                ? backpressure(values.get(index), values.get(index + 1))
                : null;
    }

    private static Backpressure backpressure(final long maxDepth, final long warnAtPct) {
        return Backpressure.builder().maxDepth(maxDepth).warnAtPct((int) warnAtPct).build();
    }

    /** Null clears both bins. */
    private static List<Bin> backpressureBins(final Backpressure backpressure) {
        return Objects.isNull(backpressure)
                ? List.of(Bin.asNull(MAX_DEPTH_BIN), Bin.asNull(WARN_AT_PCT_BIN))
                : List.of(new Bin(MAX_DEPTH_BIN, backpressure.getMaxDepth()),
                        new Bin(WARN_AT_PCT_BIN, backpressure.getWarnAtPct()));
    }

    private static long orUnknown(final Long seconds) {
        return Objects.isNull(seconds) ? UNKNOWN : seconds;
    }

    /** Snapshots written before these fields existed are shorter. */
    private static long valueAt(final List<Long> values, final int index) {
        return values.size() > index ? values.get(index) : 0L;
    }

    private static Long lagAt(final List<Long> values, final int index) {
        return values.size() > index && values.get(index) != UNKNOWN ? values.get(index) : null;
    }

    private QueueEntity buildQueueEntity(final Record record) {
        final int maxBatchSize = record.getInt(MAX_BATCH_SIZE);
        final int maxWaitTime = record.getInt(MAX_WAIT_TIME);
        BatchingConfig batchingConfig = null;
        if (maxBatchSize > 0 && maxWaitTime > 0) {
            batchingConfig = BatchingConfig.builder()
                    .maxBatchSize(maxBatchSize)
                    .maxWaitTimeInSecs(maxWaitTime)
                    .build();
        }

        return QueueEntity.builder()
                .active(Boolean.parseBoolean(record.getString(ACTIVE_BIN)))
                .messageExpiry(record.getInt(MESSAGE_EXPIRY_BIN))
                .queueExpiry(record.getInt(QUEUE_EXPIRY_BIN))
                .concurrency(record.getInt(CONCURRENCY_BIN))
                .messageHandlerType(record.getString(MESSAGE_HANDLER_TYPE_BIN))
                .shovelConcurrency(record.getInt(SHOVEL_CONCURRENCY_BIN))
                .shovelTimeIntervalInSecs(record.getInt(SHOVEL_TIME_INTERVAL_IN_SECS_BIN))
                .createdAt(record.getLong(CREATED_AT_BIN))
                .shards(record.getInt(SHARDS_BIN))
                .sweepPointers((Map<String, Long>) record.getMap(SWEEP_POINTERS_BIN))
                .sidelineSweepPointers((Map<String, Long>) record.getMap(SIDELINE_SWEEP_POINTERS_BIN))
                .sweptCounter(record.getLong(SWEPT_COUNTER_BIN))
                .sidelineSweptCounter(record.getLong(SIDELINE_SWEPT_COUNTER_BIN))
                .sweepDuration(record.getLong(SWEEP_DURATION_BIN))
                .handlerTimeout(record.getLong(HANDLER_TIMEOUT_BIN))
                .batchingConfig(batchingConfig)
                .queueType(queueType(record.getString(QUEUE_TYPE_BIN)))
                .maxAttempts(record.getInt(MAX_ATTEMPTS_BIN))
                .backpressure(record.bins.containsKey(MAX_DEPTH_BIN)
                        ? backpressure(record.getLong(MAX_DEPTH_BIN), record.bins.containsKey(WARN_AT_PCT_BIN)
                                ? record.getLong(WARN_AT_PCT_BIN) : Backpressure.DEFAULT_WARN_AT_PCT)
                        : null)
                .dedupeWindow(record.getInt(DEDUPE_WINDOW_BIN))
                .deliveryProfile(deliveryProfile(record.getString(DELIVERY_PROFILE_BIN)))
                .build();
    }

    private static DeliveryProfile deliveryProfile(final String stored) {
        return Objects.isNull(stored) ? DeliveryProfile.STANDARD : DeliveryProfile.valueOf(stored);
    }

    private static QueueType queueType(final String stored) {
        return Objects.isNull(stored) ? QueueType.EPHEMERAL : QueueType.valueOf(stored);
    }

    /** Never creates a record: a queue removed meanwhile must not come back as a stray one. */
    private WritePolicy updatePolicy() {
        final WritePolicy writePolicy = createWritePolicy(DO_NOT_UPDATE_TTL);
        writePolicy.recordExistsAction = RecordExistsAction.UPDATE_ONLY;
        return writePolicy;
    }

    private WritePolicy createWritePolicy(final int ttl) {
        final WritePolicy writePolicy = new WritePolicy(client.getWritePolicyDefault());
        writePolicy.expiration = ttl;
        writePolicy.sendKey = true;
        return writePolicy;
    }

    private void createIndex(final String indexName, final String bin, final IndexType indexType) {
        try {
            // The client's default poll is 1 s, which every manager start would otherwise pay.
            client.createIndex(null, namespace, setName, indexName, bin, indexType).waitTillComplete(INDEX_POLL_MS);
        } catch (AerospikeException e) {
            if (e.getResultCode() == 200) {
                log.info("Ignoring index creation. Index seems to be already present");
                return;
            }
            throw e;
        }
    }

    private String getSetName(final String farmId, final String clientId) {
        return String.format(SET_FORMAT, farmId, clientId);
    }
}
