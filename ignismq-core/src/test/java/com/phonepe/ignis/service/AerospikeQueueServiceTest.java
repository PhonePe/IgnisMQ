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

import com.aerospike.client.Bin;
import com.aerospike.client.Key;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.policy.QueryPolicy;
import com.aerospike.client.query.Statement;
import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.common.QueueType;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.config.RegistryConfig;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.metric.QueueStat;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.util.AerospikeTestBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.stream.IntStream;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class AerospikeQueueServiceTest extends AerospikeTestBase {

    private AerospikeQueueService service;

    @BeforeEach
    void setUp() {
        service = createQueueService();
    }

    @Test
    void testStoreAndExists() {
        QueueEntity entity = buildEntity(true);
        service.store("QUEUE_1", entity, 1200);
        assertTrue(service.exists("QUEUE_1"));
        assertFalse(service.exists("QUEUE_2"));
    }

    @Test
    void testStoreAndGet() {
        QueueEntity entity = buildEntity(true);
        service.store("QUEUE_1", entity, 1200);
        Optional<QueueEntity> result = service.get("QUEUE_1");

        assertTrue(result.isPresent());
        assertEquals(32, result.get().getShards());
        assertEquals(600, result.get().getQueueExpiry());
        assertEquals(300, result.get().getMessageExpiry());
        assertEquals(4, result.get().getConcurrency());
        assertEquals("handler", result.get().getMessageHandlerType());
        assertTrue(result.get().isActive());
    }

    @Test
    void testGetNonExistent() {
        Optional<QueueEntity> result = service.get("NONEXISTENT");
        assertFalse(result.isPresent());
    }

    @Test
    void testUpdateState() {
        QueueEntity entity = buildEntity(true);
        service.store("QUEUE_1", entity, 1200);
        service.updateState("QUEUE_1", false);

        Optional<QueueEntity> result = service.get("QUEUE_1");
        assertTrue(result.isPresent());
        assertFalse(result.get().isActive());
    }

    @Test
    void testUpdateConcurrency() {
        QueueEntity entity = buildEntity(true);
        service.store("QUEUE_1", entity, 1200);
        service.updateConcurrency("QUEUE_1", 10);

        Optional<QueueEntity> result = service.get("QUEUE_1");
        assertTrue(result.isPresent());
        assertEquals(10, result.get().getConcurrency());
    }

    @Test
    void testUpdateShovelConfig() {
        QueueEntity entity = buildEntity(true);
        service.store("QUEUE_1", entity, 1200);
        service.updateShovelConfig("QUEUE_1", 8, 300);

        Optional<QueueEntity> result = service.get("QUEUE_1");
        assertTrue(result.isPresent());
        assertEquals(8, result.get().getShovelConcurrency());
        assertEquals(300, result.get().getShovelTimeIntervalInSecs());
    }

    @Test
    void testStoreWithBatchingConfig() {
        BatchingConfig batchingConfig = BatchingConfig.builder()
                .maxBatchSize(50)
                .maxWaitTimeInSecs(10)
                .build();

        QueueEntity entity = QueueEntity.builder()
                .active(true).shards(32).queueExpiry(600).messageExpiry(300)
                .concurrency(4).messageHandlerType("handler")
                .shovelConcurrency(2).shovelTimeIntervalInSecs(600)
                .createdAt(1000L).sweepDuration(20 * 60 * 1000L)
                .batchingConfig(batchingConfig)
                .build();

        service.store("QUEUE_1", entity, 1200);
        Optional<QueueEntity> result = service.get("QUEUE_1");
        assertTrue(result.isPresent());
        assertNotNull(result.get().getBatchingConfig());
        assertEquals(50, result.get().getBatchingConfig().getMaxBatchSize());
        assertEquals(10, result.get().getBatchingConfig().getMaxWaitTimeInSecs());
    }

    @Test
    void testGetQueuesActive() {
        service.store("QUEUE_1", buildEntity(true), 1200);
        service.store("QUEUE_2", buildEntity(false), 1200);

        var activeQueues = service.getQueues(true);
        assertTrue(activeQueues.containsKey("QUEUE_1"));
        assertFalse(activeQueues.containsKey("QUEUE_2"));
    }

    @Test
    void testGetQueuesInactive() {
        service.store("QUEUE_1", buildEntity(true), 1200);
        service.store("QUEUE_2", buildEntity(false), 1200);

        var inactiveQueues = service.getQueues(false);
        assertFalse(inactiveQueues.containsKey("QUEUE_1"));
        assertTrue(inactiveQueues.containsKey("QUEUE_2"));
    }

    @Test
    void testStoreWithNullBatchingConfig() {
        QueueEntity entity = QueueEntity.builder()
                .active(true).shards(32).queueExpiry(600).messageExpiry(300)
                .concurrency(4).messageHandlerType("handler")
                .shovelConcurrency(2).shovelTimeIntervalInSecs(600)
                .createdAt(1000L).sweepDuration(20 * 60 * 1000L)
                .batchingConfig(null)
                .build();

        service.store("QUEUE_NB", entity, 1200);
        Optional<QueueEntity> result = service.get("QUEUE_NB");
        assertTrue(result.isPresent());
        assertNull(result.get().getBatchingConfig());
    }

    @Test
    void testHandlerTimeoutRoundTripsThroughTheBin() {
        QueueEntity entity = QueueEntity.builder()
                .active(true).shards(32).queueExpiry(600).messageExpiry(300)
                .concurrency(4).messageHandlerType("handler")
                .shovelConcurrency(2).shovelTimeIntervalInSecs(600)
                .createdAt(1000L).sweepDuration(20 * 60 * 1000L)
                .handlerTimeout(7 * 60 * 1000L)
                .build();

        service.store("TIMEOUT_Q", entity, 1200);

        assertEquals(7 * 60 * 1000L, service.get("TIMEOUT_Q").orElseThrow().getHandlerTimeout());
    }

    /**
     * A queue written before the bin existed. The absent bin is the upgrade path for every queue
     * that exists today, and it must read back as zero rather than failing, because zero is the
     * sentinel the caller's fallback keys off.
     */
    @Test
    void testAQueueWrittenBeforeTheBinExistedReadsBackZero() {
        service.store("LEGACY_Q", buildEntity(true), 1200);
        removeHandlerTimeoutBin("LEGACY_Q");

        QueueEntity stored = service.get("LEGACY_Q").orElseThrow();

        assertEquals(0L, stored.getHandlerTimeout(), "an absent bin must read back as the sentinel");
        assertEquals(20 * 60 * 1000L, stored.getSweepDuration(), "the rest of the record still reads");
    }

    /**
     * Deletes the bin outright rather than writing zero, so the record is shaped exactly as one
     * written by a version that had never heard of it.
     */
    private void removeHandlerTimeoutBin(final String queue) {
        aerospikeClient.put(null,
                new Key(AEROSPIKE_NAMESPACE, String.format("%s_%s_ignis_queues", FARM_ID, CLIENT_ID), queue),
                Bin.asNull("handlerTimeout"));
    }

    @Test
    void persistentQueueRecordNeverExpiresAndRoundTripsItsType() {
        QueueEntity entity = buildEntity(true);
        entity.setQueueType(QueueType.PERSISTENT);
        entity.setQueueExpiry(Constants.NEVER_EXPIRE);
        service.store("PERSISTENT_Q", entity, QueueType.PERSISTENT.registryTtl(Constants.NEVER_EXPIRE));
        service.updateConcurrency("PERSISTENT_Q", 7);
        service.updateState("PERSISTENT_Q", true);

        final QueueEntity stored = service.get("PERSISTENT_Q").orElseThrow();
        assertEquals(QueueType.PERSISTENT, stored.getQueueType());
        assertEquals(Constants.NEVER_EXPIRE, stored.getQueueExpiry());
        assertEquals(-1, aerospikeClient.get(null, registryKey("PERSISTENT_Q")).getTimeToLive(),
                "the registry record of a persistent queue must never expire");
    }

    @Test
    void ephemeralQueueRecordKeepsItsTtl() {
        service.store("EPHEMERAL_Q", buildEntity(true), 1200);

        assertEquals(QueueType.EPHEMERAL, service.get("EPHEMERAL_Q").orElseThrow().getQueueType());
        final int ttl = aerospikeClient.get(null, registryKey("EPHEMERAL_Q")).getTimeToLive();
        assertTrue(ttl > 0 && ttl <= 1200, "expected a finite TTL, got " + ttl);
    }

    @Test
    void recordWithoutTypeBinReadsAsEphemeral() {
        service.store("LEGACY_Q", buildEntity(true), 1200);
        aerospikeClient.put(null, registryKey("LEGACY_Q"), Bin.asNull("queueType"));

        assertEquals(QueueType.EPHEMERAL, service.get("LEGACY_Q").orElseThrow().type());
    }

    @Test
    void maxAttemptsRoundTripsAndLegacyRecordsHaveNoDeadStore() {
        final QueueEntity entity = buildEntity(true);
        entity.setMaxAttempts(3);
        service.store("LIMITED_Q", entity, 1200);
        assertEquals(3, service.get("LIMITED_Q").orElseThrow().getMaxAttempts());

        service.store("LEGACY_LIMIT_Q", buildEntity(true), 1200);
        aerospikeClient.put(null, registryKey("LEGACY_LIMIT_Q"), Bin.asNull("maxAttempts"));
        assertFalse(service.get("LEGACY_LIMIT_Q").orElseThrow().hasDeadMagazine());
    }

    @Test
    void backpressureRoundTripsCanBeChangedAndRemovedAndLegacyRecordsHaveNone() {
        final QueueEntity entity = buildEntity(true);
        entity.setBackpressure(Backpressure.builder().maxDepth(1_000).warnAtPct(80).build());
        service.store("BP_Q", entity, 1200);
        assertEquals(1_000, service.get("BP_Q").orElseThrow().getBackpressure().getMaxDepth());
        assertEquals(80, service.get("BP_Q").orElseThrow().getBackpressure().getWarnAtPct());

        service.updateBackpressure("BP_Q", Backpressure.builder().maxDepth(5).build());
        assertEquals(5, service.getQueues(true).get("BP_Q").getBackpressure().getMaxDepth(),
                "a local update patches the cached listing");
        assertEquals(70, service.get("BP_Q").orElseThrow().getBackpressure().getWarnAtPct());

        service.updateBackpressure("BP_Q", null);
        assertNull(service.get("BP_Q").orElseThrow().getBackpressure());
        assertEquals(4, service.get("BP_Q").orElseThrow().getConcurrency(), "other bins are untouched");

        service.store("NO_BP_Q", buildEntity(true), 1200);
        assertNull(service.get("NO_BP_Q").orElseThrow().getBackpressure());
    }

    @Test
    void dedupeWindowAndDeliveryProfileRoundTripAndLegacyRecordsHaveNeither() {
        final QueueEntity entity = buildEntity(true);
        entity.setDedupeWindow(3_600);
        entity.setDeliveryProfile(DeliveryProfile.LOW_LATENCY);
        service.store("SETTINGS_Q", entity, 1200);
        assertEquals(3_600, service.get("SETTINGS_Q").orElseThrow().getDedupeWindow());
        assertEquals(DeliveryProfile.LOW_LATENCY, service.get("SETTINGS_Q").orElseThrow().profile());

        service.store("LEGACY_SETTINGS_Q", buildEntity(true), 1200);
        aerospikeClient.put(null, registryKey("LEGACY_SETTINGS_Q"), Bin.asNull("dedupeWindow"),
                Bin.asNull("deliveryProfile"));
        assertEquals(0, service.get("LEGACY_SETTINGS_Q").orElseThrow().getDedupeWindow());
        assertEquals(DeliveryProfile.STANDARD, service.get("LEGACY_SETTINGS_Q").orElseThrow().profile());
    }

    private static Key registryKey(final String queue) {
        return new Key(AEROSPIKE_NAMESPACE, String.format("%s_%s_ignis_queues", FARM_ID, CLIENT_ID), queue);
    }

    private QueueEntity buildEntity(boolean active) {
        return QueueEntity.builder()
                .active(active).shards(32).queueExpiry(600).messageExpiry(300)
                .concurrency(4).messageHandlerType("handler")
                .shovelConcurrency(2).shovelTimeIntervalInSecs(600)
                .createdAt(1000L).sweepDuration(20 * 60 * 1000L)
                .build();
    }

    @Test
    void testStoreWithBatchingConfigAndRetrieve() {
        QueueEntity entity = QueueEntity.builder()
                .active(true).shards(1).queueExpiry(600).messageExpiry(300)
                .concurrency(4).messageHandlerType("handler")
                .shovelConcurrency(2).shovelTimeIntervalInSecs(600)
                .createdAt(1000L).sweepDuration(20 * 60 * 1000L)
                .batchingConfig(BatchingConfig.builder().maxBatchSize(5).maxWaitTimeInSecs(10).build())
                .build();
        service.store("BATCH_Q", entity, 1200);
        Optional<QueueEntity> result = service.get("BATCH_Q");
        assertTrue(result.isPresent());
        assertNotNull(result.get().getBatchingConfig());
        assertEquals(5, result.get().getBatchingConfig().getMaxBatchSize());
        assertEquals(10, result.get().getBatchingConfig().getMaxWaitTimeInSecs());
    }

    /**
     * Progress is stored as the next slot to examine, not as a delta. A pass that re-runs over the
     * same range therefore converges rather than compounding - which the previous increment-based
     * marker did not, and which is what let a repeated sweep run off the end of a shard.
     */
    @Test
    void testUpdateSweepProgressStoresAbsolutePointers() {
        service.store("PROGRESS_Q", buildEntity(true), 1200);

        service.updateSweepProgress("PROGRESS_Q", false, Map.of("SHARD_0", 40L, "SHARD_1", 7L), 3L);
        service.updateSweepProgress("PROGRESS_Q", false, Map.of("SHARD_0", 40L), 3L);

        final QueueEntity stored = service.get("PROGRESS_Q").orElseThrow();
        assertEquals(Long.valueOf(40L), stored.getSweepPointers().get("SHARD_0"));
        assertEquals(Long.valueOf(7L), stored.getSweepPointers().get("SHARD_1"));
        assertEquals(3L, stored.getSweptCounter());
    }

    /**
     * The main and sideline sweeps track their own magazines and must never overwrite each other's
     * position; they share a queue record but not a pointer.
     */
    @Test
    void testUpdateSweepProgressKeepsSidelineProgressSeparate() {
        service.store("PROGRESS_SIDELINE_Q", buildEntity(true), 1200);

        service.updateSweepProgress("PROGRESS_SIDELINE_Q", false, Map.of("SHARD_0", 11L), 1L);
        service.updateSweepProgress("PROGRESS_SIDELINE_Q", true, Map.of("SHARD_0", 99L), 5L);

        final QueueEntity stored = service.get("PROGRESS_SIDELINE_Q").orElseThrow();
        assertEquals(Long.valueOf(11L), stored.getSweepPointers().get("SHARD_0"));
        assertEquals(1L, stored.getSweptCounter());
        assertEquals(Long.valueOf(99L), stored.getSidelineSweepPointers().get("SHARD_0"));
        assertEquals(5L, stored.getSidelineSweptCounter());
    }

    /**
     * A sweep round that turned up no shards still calls in. Writing an empty operate would be a
     * pointless round trip on the queue record.
     */
    @Test
    void testUpdateSweepProgressWithNoShardsIsANoOp() {
        service.store("PROGRESS_EMPTY_Q", buildEntity(true), 1200);

        service.updateSweepProgress("PROGRESS_EMPTY_Q", false, Map.of(), 0L);

        assertNull(service.get("PROGRESS_EMPTY_Q").orElseThrow().getSweepPointers());
    }

    @Test
    void testExistsReturnsFalse() {
        assertFalse(service.exists("NON_EXISTENT_Q"));
    }

    @Test
    void testExistsReturnsTrue() {
        service.store("EXISTS_Q", buildEntity(true), 1200);
        assertTrue(service.exists("EXISTS_Q"));
    }

    @Test
    void testConcurrentListingsShareOneQuery() {
        final IAerospikeClient client = spy(aerospikeClient);
        final AerospikeQueueService cached = new AerospikeQueueService(client, RegistryConfig.builder().build(),
                AEROSPIKE_NAMESPACE, CLIENT_ID, FARM_ID);
        cached.store("Q1", buildEntity(true), 1200);
        final CountDownLatch start = new CountDownLatch(1);
        final CompletableFuture<?>[] calls = IntStream.range(0, 8)
                .mapToObj(i -> CompletableFuture.runAsync(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    assertTrue(cached.getQueues(true).containsKey("Q1"));
                }))
                .toArray(CompletableFuture[]::new);
        start.countDown();
        CompletableFuture.allOf(calls).join();

        verify(client, times(1)).query(any(QueryPolicy.class), any(Statement.class));
    }

    @Test
    void testALocalWritePatchesOnlyThatQueue() {
        final AerospikeQueueService other = createQueueService();
        service.store("Q1", buildEntity(true), 1200);
        service.store("Q3", buildEntity(true), 1200);
        assertEquals(2, service.getQueues(true).size());

        other.store("Q2", buildEntity(true), 1200);
        service.updateState("Q1", false);
        service.updateConcurrency("Q3", 9);

        final Map<String, QueueEntity> active = service.getQueues(true);
        assertFalse(active.containsKey("Q1"), "a local deactivation is seen at once");
        assertEquals(9, active.get("Q3").getConcurrency(), "a local update is seen at once");
        assertFalse(active.containsKey("Q2"), "another instance's write waits for the cache to expire");
        assertTrue(service.getQueues(false).containsKey("Q1"));
    }

    @Test
    void testALocalWriteDoesNotExtendTheListingsLife() {
        final AerospikeQueueService shortLived = new AerospikeQueueService(aerospikeClient,
                RegistryConfig.builder().cacheMs(500).build(), AEROSPIKE_NAMESPACE, CLIENT_ID, FARM_ID);
        shortLived.store("Q1", buildEntity(true), 1200);
        shortLived.getQueues(true);
        createQueueService().store("Q2", buildEntity(true), 1200);

        await().pollDelay(Duration.ofMillis(300)).until(() -> true);
        shortLived.updateConcurrency("Q1", 7);

        await().pollDelay(Duration.ofMillis(300)).until(() -> true);

        // 600 ms after the load: past its 500 ms, though only 300 ms after the patch.
        assertTrue(shortLived.getQueues(true).containsKey("Q2"));
    }

    @Test
    void testCallersGetTheirOwnCopy() {
        service.store("Q1", buildEntity(true), 1200);
        service.getQueues(true).clear();
        assertTrue(service.getQueues(true).containsKey("Q1"));
    }

    @Test
    void lagAndDeadRoundTripAndUnknownLagStaysUnknown() {
        service.storeQueueStats(List.of(QueueStat.builder().name("Q1").published(10).consumed(4)
                .dead(3).lag(120L).sidelinedLag(null).deadLag(60L).expiryHeadroom(3_480L).build()), 60);

        final QueueStat stat = service.getQueueStats().get(0);
        assertEquals(3, stat.getDead());
        assertEquals(120L, stat.getLag());
        assertNull(stat.getSidelinedLag());
        assertEquals(60L, stat.getDeadLag());
        assertEquals(3_480L, stat.getExpiryHeadroom());
    }

    @Test
    void backpressureRoundTripsThroughTheSnapshot() {
        final Backpressure limit = Backpressure.builder().maxDepth(500).warnAtPct(60).build();
        service.storeQueueStats(List.of(QueueStat.builder().name("LIMITED").backpressure(limit).build(),
                QueueStat.builder().name("UNLIMITED").build()), 60);

        final Map<String, QueueStat> read = new HashMap<>();
        service.getQueueStats().forEach(stat -> read.put(stat.getName(), stat));
        assertEquals(limit, read.get("LIMITED").getBackpressure());
        assertNull(read.get("UNLIMITED").getBackpressure());
    }

    @Test
    void snapshotsWrittenBeforeLagExistedStillRead() {
        aerospikeClient.put(null, new Key(AEROSPIKE_NAMESPACE, String.format("%s_%s_ignis_stats", FARM_ID, CLIENT_ID),
                        "queue_depth_0"),
                new Bin("stats", Map.of("OLD_Q", List.of(10L, 4L, 2L, 1L))), new Bin("chunks", 1));

        final QueueStat stat = service.getQueueStats().get(0);
        assertEquals(6, stat.getUnConsumed());
        assertEquals(0, stat.getDead());
        assertNull(stat.getLag());
        assertNull(stat.getBackpressure());
    }

    @Test
    void testQueueStatsRoundTripThroughOneRecord() {
        assertTrue(service.getQueueStats().isEmpty(), "no snapshot yet");
        service.store("Q1", buildEntity(true), 1200);

        service.storeQueueStats(List.of(QueueStat.builder().name("Q1").published(10).consumed(4)
                .sidelined(2).shovelled(1).build()), 60);

        final QueueStat stat = service.getQueueStats().get(0);
        assertEquals("Q1", stat.getName());
        assertEquals(10, stat.getPublished());
        assertEquals(6, stat.getUnConsumed());
        assertEquals(2, stat.getSidelined());
        assertEquals(1, stat.getShovelled());
        assertTrue(stat.isActive());
        assertEquals(1, service.getQueues(true).size(), "the snapshot never shows up as a queue");
    }

    @Test
    void testALargeSnapshotIsSplitAcrossChunks() {
        final int queues = Constants.QUEUE_DEPTH_CHUNK_SIZE * 2 + 7;
        service.storeQueueStats(stats(queues), 60);

        final List<QueueStat> read = service.getQueueStats();
        assertEquals(queues, read.size());
        assertEquals(queues, read.stream().map(QueueStat::getName).distinct().count());
    }

    /** Chunks left over from a bigger earlier snapshot must not leak back in. */
    @Test
    void testAShrunkSnapshotIgnoresOldChunks() {
        service.storeQueueStats(stats(Constants.QUEUE_DEPTH_CHUNK_SIZE * 3), 60);
        service.storeQueueStats(stats(3), 60);

        assertEquals(3, service.getQueueStats().size());
    }

    @Test
    void testAnEmptySnapshotReadsAsEmpty() {
        service.storeQueueStats(stats(5), 60);
        service.storeQueueStats(List.of(), 60);

        assertTrue(service.getQueueStats().isEmpty());
    }

    private static List<QueueStat> stats(final int count) {
        return IntStream.range(0, count)
                .mapToObj(i -> QueueStat.builder().name("QUEUE_" + i).published(i).build())
                .toList();
    }
}
