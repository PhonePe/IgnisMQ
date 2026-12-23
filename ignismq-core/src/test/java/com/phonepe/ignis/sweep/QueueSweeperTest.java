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

package com.phonepe.ignis.sweep;

import com.phonepe.ignis.storage.EnvelopeAttributes;
import com.phonepe.ignis.common.Envelope;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.MagazineRegistry;
import com.phonepe.ignis.config.MagazineConfig;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.storage.BaseStorage;
import com.phonepe.ignis.util.AerospikeTestBase;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.Utils;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.entity.MagazineScope;
import com.phonepe.magazine.entity.MagazineSettings;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineException;
import com.phonepe.magazine.impl.aerospike.AerospikeStorage;
import com.phonepe.magazine.impl.aerospike.AerospikeStorageConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * The sweeper's whole job is to re-home messages that were delivered and never acknowledged, without
 * ever destroying one. Its stopping conditions are all that stands between a genuinely abandoned
 * message and one a consumer is still working on, so they are what these tests pin down.
 * <p>
 * Two passes appear throughout. That is not incidental: a checkpoint written during a pass is
 * deliberately invisible to that same pass - resolution happens against the pre-write snapshot - so
 * the first pass establishes history and the second is the first that can act on it. A single-pass
 * sweeper would answer questions about the present, which is exactly the thing the watermark exists
 * to avoid.
 */
class QueueSweeperTest extends AerospikeTestBase {

    private static final long ONE_HOUR_MS = 60 * 60 * 1000L;

    private AerospikeQueueService service;
    private QueueSweeper sweeper;
    private AerospikeStorage<String> storage;
    private StorageClient storageClient;
    private BaseStorage baseStorage;

    @BeforeEach
    void setUp() {
        service = createQueueService();
        storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);
        baseStorage = createBaseStorage();
        sweeper = new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, storageClient),
                new IgnisMetrics(new SimpleMeterRegistry()), null, MagazineConfig.builder().build());
        storage = AerospikeStorage.<String>builder()
                .clazz(String.class)
                .storageConfig(AerospikeStorageConfig.builder()
                        .dataSetName(Utils.getMagazineSet(CLIENT_ID, Constants.AEROSPIKE_DATA_SET))
                        .metaSetName(Utils.getMagazineSet(CLIENT_ID, Constants.AEROSPIKE_META_SET))
                        .namespace(AEROSPIKE_NAMESPACE)
                        .shards(1)
                        .recordTtl(300)
                        .metaDataTtl(600)
                        .settings(MagazineSettings.builder()
                                .fireHistoryEnabled(true)
                                .fireHistoryWindowSeconds(1)
                                .fireHistoryEntries(Constants.FIRE_HISTORY_ENTRIES)
                                .build())
                        .build())
                .aerospikeClient(aerospikeClient)
                .enableDeDupe(false)
                .farmId(FARM_ID)
                .scope(MagazineScope.LOCAL)
                .clientId(CLIENT_ID)
                .build();
    }

    /**
     * The watermark is a position, not a per-message timestamp, and everything above it is filled but
     * unclaimed. Sweeping into that region would delete a message no consumer has ever seen.
     */
    @Test
    void testSweepLeavesUndeliveredMessagesAlone() {
        final String queue = "SWEEP_UNDELIVERED";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));

        magazine.load("delivered");
        magazine.load("undelivered-1");
        magazine.load("undelivered-2");

        assertEquals("delivered", magazine.fire().getData());

        sweepTwice(queue, entity, magazine, sideline);

        // The abandoned message moved to the sideline...
        assertEquals("delivered", sideline.fire().getData());
        // ...and the two that were never handed out are still there to be consumed.
        assertEquals("undelivered-1", magazine.fire().getData());
        assertEquals("undelivered-2", magazine.fire().getData());
    }

    @Test
    void reHomedMessageCountsTheAbandonedDeliveryAsAnAttempt() {
        final String queue = "SWEEP_ABANDONED";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));

        magazine.load("abandoned", EnvelopeAttributes.forPublish("order-1", null));
        magazine.load("keeps the shard active");
        magazine.fire();

        sweepTwice(queue, entity, magazine, sideline);

        final MagazineData<String> reHomed = sideline.fire();
        final Envelope<String> envelope = EnvelopeAttributes.toEnvelope(reHomed.getAttributes(), reHomed.getData());
        assertEquals("order-1", envelope.getId());
        assertEquals(1, envelope.getAttempt());
        assertEquals(EnvelopeAttributes.ABANDONED, envelope.getLastError());
    }

    /**
     * A message claimed moments ago is in flight, not abandoned. No checkpoint reaches back a whole
     * sweep duration yet, and an absent watermark must mean "sweep nothing", never "sweep everything".
     */
    @Test
    void testSweepLeavesRecentlyDeliveredMessagesAlone() {
        final String queue = "SWEEP_IN_FLIGHT";
        final QueueEntity entity = store(queue, ONE_HOUR_MS);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));

        magazine.load("in-flight");
        final MagazineData<String> inFlight = magazine.fire();
        assertEquals("in-flight", inFlight.getData());

        sweepTwice(queue, entity, magazine, sideline);

        assertTrue(exists(magazine, inFlight), "a message claimed moments ago must survive the sweep");
        assertNothingToFire(sideline);
    }

    /**
     * Transfer then delete, still the rule: a message may only be deleted from where it is once it
     * demonstrably exists somewhere else.
     */
    @Test
    void testSweepKeepsSourceWhenSidelineRefusesTheMessage() {
        final String queue = "SWEEP_SIDELINE_REFUSES";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = spy(magazine(Utils.getSidelineQueueName(queue)));
        doReturn(false).when(sideline).load(any(), any());

        magazine.load("stale");
        final MagazineData<String> stale = magazine.fire();

        sweepTwice(queue, entity, magazine, sideline);

        verify(sideline, atLeastOnce()).load(eq("stale"), any());
        assertTrue(exists(magazine, stale), "message must not be deleted when the sideline would not take it");
    }

    /**
     * A refused transfer stops that shard where it stands rather than stepping over the message. If
     * the progress marker advanced past it, the retry the sweeper is built around could never happen.
     */
    @Test
    void testSweepDoesNotAdvancePastAMessageItCouldNotReHome() {
        final String queue = "SWEEP_NO_ADVANCE";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> refusing = spy(magazine(Utils.getSidelineQueueName(queue)));
        doReturn(false).when(refusing).load(any(), any());

        magazine.load("stale-1");
        magazine.load("stale-2");
        magazine.fire();
        magazine.fire();

        sweepTwice(queue, entity, magazine, refusing);

        // The sideline now accepts messages again; the same pass must still find both of them.
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));
        sweeper.sweep(queue, reload(queue), magazine, sideline, null);

        assertEquals("stale-1", sideline.fire().getData());
        assertEquals("stale-2", sideline.fire().getData());
    }

    /**
     * The sweeper must still do its job.
     */
    @Test
    void testSweepMovesAbandonedMessages() {
        final String queue = "SWEEP_STALE";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));

        magazine.load("stale-1");
        magazine.load("stale-2");
        final MagazineData<String> first = magazine.fire();
        final MagazineData<String> second = magazine.fire();

        sweepTwice(queue, entity, magazine, sideline);

        assertFalse(exists(magazine, first));
        assertFalse(exists(magazine, second));
        assertEquals("stale-1", sideline.fire().getData());
        assertEquals("stale-2", sideline.fire().getData());
    }

    /**
     * Progress is recorded per shard as the next slot to examine, so a second pass over an already
     * swept range costs one batch read and re-homes nothing.
     */
    @Test
    void testSweepIsIdempotentOverAnAlreadySweptRange() {
        final String queue = "SWEEP_IDEMPOTENT";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));

        magazine.load("once");
        magazine.fire();

        sweepTwice(queue, entity, magazine, sideline);
        sweeper.sweep(queue, reload(queue), magazine, sideline, null);

        assertEquals("once", sideline.fire().getData());
        assertNothingToFire(sideline);
    }

    /**
     * The shard loop uses Magazine's own persisted count rather than ignisMQ's stored one, so
     * the two can no longer disagree and skip whole shards. An unsharded magazine reports one shard
     * and keys its records without a shard fragment; the sweeper must follow it rather than the
     * queue record, which here claims eight.
     */
    @Test
    void testSweepFollowsTheMagazinesShardCountNotTheQueueRecords() {
        final String queue = "SWEEP_SHARD_COUNT";
        final QueueEntity entity = store(queue, 0L);
        entity.setShards(8);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));
        assertEquals(1, magazine.getShards());

        magazine.load("only-shard");
        magazine.fire();

        sweepTwice(queue, entity, magazine, sideline);

        assertEquals("only-shard", sideline.fire().getData());
        // One shard existed, so exactly one shard's progress was recorded. Iterating the queue
        // record's eight would have written seven more, all of them for shards that do not exist -
        // and under the old key naming, seven redundant passes over the same unsharded key space.
        assertEquals(Set.of("SHARD_0"), reload(queue).getSweepPointers().keySet());
    }

    /**
     * The common case, and the one that went untested: almost every slot below the watermark was
     * acknowledged and deleted long ago, so a sweep usually scans a range and finds nothing. The
     * shard must still advance - a pass that cannot get past an empty range never progresses at all.
     */
    @Test
    void testSweepAdvancesThroughARangeWithNothingLeftInIt() {
        final String queue = "SWEEP_EMPTY_RANGE";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> magazine = magazine(queue);
        final Magazine<String> sideline = magazine(Utils.getSidelineQueueName(queue));

        magazine.load("acked-1");
        magazine.load("acked-2");
        magazine.delete(magazine.fire());
        magazine.delete(magazine.fire());

        sweepTwice(queue, entity, magazine, sideline);

        assertNothingToFire(sideline);
        assertEquals(Long.valueOf(3L), reload(queue).getSweepPointers().get("SHARD_0"),
                "progress must move past a range that held nothing");
    }

    /**
     * The manager already holds a live pair for every queue this process serves, so the sweeper
     * uses those rather than constructing a throwaway pair per pass. Building its own also builds a
     * fresh checkpoint-claim map, which re-issues a write per shard the consumers already made.
     */
    @Test
    void testSweepQueueReusesMagazinesTheProcessAlreadyHolds() {
        final String queue = "SWEEP_REUSE";
        final QueueEntity entity = store(queue, 0L);
        final Magazine<String> main = spy(magazine(queue));
        final Magazine<String> sideline = spy(magazine(Utils.getSidelineQueueName(queue)));
        final QueueSweeper reusing = new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, storageClient), new IgnisMetrics(new SimpleMeterRegistry()),
                name -> new MagazineRegistry.QueueMagazines(main, sideline, null), MagazineConfig.builder().build());

        main.load("orphan");
        main.fire();

        awaitWindowRollover();
        reusing.sweepQueue(queue, entity);
        awaitWindowRollover();
        reusing.sweepQueue(queue, reload(queue));

        // The registry's magazines were used, not freshly built ones.
        verify(main, atLeastOnce()).firePointerBefore(any());
        assertEquals("orphan", magazine(Utils.getSidelineQueueName(queue)).fire().getData());
    }

    /**
     * A queue created on another instance is genuinely absent here until the watcher catches up, on
     * a five-minute cycle. Absent must mean "build one", never "skip the queue" - silently not
     * sweeping would be worse than the allocation it saves.
     */
    @Test
    void testSweepQueueBuildsItsOwnWhenTheRegistryHasNothing() {
        final String queue = "SWEEP_REGISTRY_MISS";
        final QueueEntity entity = store(queue, 0L);
        final QueueSweeper missing = new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, storageClient), new IgnisMetrics(new SimpleMeterRegistry()), name -> null, MagazineConfig.builder().build());

        final Magazine<String> magazine = magazine(queue);
        magazine.load("orphan");
        magazine.fire();

        awaitWindowRollover();
        missing.sweepQueue(queue, entity);
        awaitWindowRollover();
        missing.sweepQueue(queue, reload(queue));

        assertEquals("orphan", magazine(Utils.getSidelineQueueName(queue)).fire().getData());
    }

    /**
     * Folded, the leader's sweep of a queue it does not run is real Aerospike traffic worth counting,
     * and it lands in the process-wide series without creating any per-queue meter.
     */
    @Test
    void testSweepOfAQueueNotRunHereIsCountedInTheFoldedStorageMeters() {
        final String queue = "SWEEP_FOLDED";
        final QueueEntity entity = store(queue, 0L);
        final SimpleMeterRegistry registry = new SimpleMeterRegistry();
        final QueueSweeper folded = new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, storageClient),
                new IgnisMetrics(registry, true, true), name -> null, MagazineConfig.builder().build());

        folded.sweepQueue(queue, entity);

        assertTrue(registry.find("magazine.aerospike.calls").tag("magazine", "main")
                .tag("operation", "read_fire_history").counters().stream()
                .mapToDouble(io.micrometer.core.instrument.Counter::count).sum() > 0);
        assertTrue(registry.getMeters().stream().noneMatch(meter -> {
            final String magazine = meter.getId().getTag("magazine");
            return queue.equals(magazine) || Utils.getSidelineQueueName(queue).equals(magazine);
        }), "no meter is kept per queue");
    }

    /**
     * Per queue, the same sweep would leave meters for a queue this process never deactivates, so
     * they are discarded.
     */
    @Test
    void testSweepOfAQueueNotRunHereRegistersNothingWhenStorageMetersArePerQueue() {
        final String queue = "SWEEP_PER_QUEUE";
        final QueueEntity entity = store(queue, 0L);
        final SimpleMeterRegistry registry = new SimpleMeterRegistry();
        final QueueSweeper perQueue = new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, storageClient),
                new IgnisMetrics(registry, true, false), name -> null, MagazineConfig.builder().build());

        perQueue.sweepQueue(queue, entity);

        assertTrue(registry.getMeters().stream().noneMatch(meter -> meter.getId().getName().startsWith("magazine.")));
    }

    /**
     * A magazine that cannot be swept must not cost the other one its turn. The main and sideline
     * sweeps are independent pieces of work sharing only a queue record.
     */
    @Test
    void testAFailingMainMagazineStillLetsTheSidelineBeSwept() {
        final String queue = "SWEEP_CONTAINED";
        final QueueEntity entity = store(queue, 0L);

        final Magazine<String> failing = mock(Magazine.class);
        when(failing.getMagazineIdentifier()).thenReturn(queue);
        when(failing.firePointerBefore(any()))
                .thenThrow(new MagazineException(ErrorCode.INVALID_REQUEST, "history evicted", null));
        final Magazine<String> sideline = spy(magazine(Utils.getSidelineQueueName(queue)));

        sweeper.sweep(queue, entity, failing, sideline, null);

        verify(sideline).firePointerBefore(any());
    }

    /**
     * The entry point the scheduled sweeper actually calls: it builds the queue's two magazines
     * from stored configuration rather than being handed them.
     */
    @Test
    void testSweepQueueBuildsItsOwnMagazines() {
        final String queue = "SWEEP_SELF_BUILT";
        final QueueEntity entity = store(queue, 0L);

        final Magazine<String> magazine = magazine(queue);
        magazine.load("orphan");
        magazine.fire();

        awaitWindowRollover();
        sweeper.sweepQueue(queue, entity);
        awaitWindowRollover();
        sweeper.sweepQueue(queue, reload(queue));

        assertEquals("orphan", magazine(Utils.getSidelineQueueName(queue)).fire().getData());
    }

    /**
     * The sweeper builds its own magazines, so it is the one component that could quietly keep
     * publishing after instrumentation was switched off.
     */
    @Test
    void testSweepMetersHonourTheMetricsSwitch() {
        final String queue = "SWEEP_METRICS_SWITCH";
        final QueueEntity entity = store(queue, 0L);

        final SimpleMeterRegistry off = new SimpleMeterRegistry();
        new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, storageClient),
                new IgnisMetrics(off, false), null, MagazineConfig.builder().build())
                .sweep(queue, entity, magazine(queue), magazine(Utils.getSidelineQueueName(queue)), null);
        assertNull(off.find(IgnisMetrics.SWEEP).timer());

        final SimpleMeterRegistry on = new SimpleMeterRegistry();
        new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, storageClient),
                new IgnisMetrics(on, true), null, MagazineConfig.builder().build())
                .sweep(queue, entity, magazine(queue), magazine(Utils.getSidelineQueueName(queue)), null);
        assertNotNull(on.find(IgnisMetrics.SWEEP).timer());
    }

    /**
     * One unsweepable queue must not abort the pass: the sweeper runs over every queue in turn and
     * the next cycle retries this one from the same progress marker.
     */
    @Test
    void testSweepQueueSwallowsAFailure() {
        final StorageClient broken = mock(StorageClient.class);
        when(broken.getClient()).thenThrow(new IllegalStateException("broken"));
        final QueueSweeper failing = new QueueSweeper(service, new SweepTarget(CLIENT_ID, FARM_ID, baseStorage, broken),
                new IgnisMetrics(new SimpleMeterRegistry()), null, MagazineConfig.builder().build());

        assertDoesNotThrow(() -> failing.sweepQueue("NEVER_EXISTED", store("NEVER_EXISTED", 0L)),
                "one unsweepable queue must not abort the pass");
    }

    /**
     * Drives the sweeper to the first pass that can actually act.
     * <p>
     * Two things have to happen before a claim is visible to a watermark, and both are deliberate.
     * The checkpoint window must roll, because a checkpoint records where the pointer stood when the
     * window opened - which for these tests is before anything was fired. And a checkpoint written
     * during a pass is invisible to that same pass, because resolution runs against the pre-write
     * snapshot, so the pass that records is never the pass that acts. And a checkpoint is labelled
     * with the end of the window it was observed in - never earlier than the observation - so it
     * only becomes answerable once that window has closed. Hence: wait out one window, record,
     * wait out another, then sweep.
     */
    private void sweepTwice(final String queue, final QueueEntity entity,
                            final Magazine<String> magazine, final Magazine<String> sideline) {
        awaitWindowRollover();
        sweeper.sweep(queue, entity, magazine, sideline, null);
        awaitWindowRollover();
        sweeper.sweep(queue, reload(queue), magazine, sideline, null);
    }

    /**
     * The test storage is configured with a one-second checkpoint window.
     */
    private static void awaitWindowRollover() {
        try {
            Thread.sleep(1200L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private QueueEntity reload(final String queue) {
        return service.get(queue).orElseThrow();
    }

    private QueueEntity store(final String queue, final long sweepDuration) {
        final QueueEntity entity = QueueEntity.builder()
                .active(true).shards(1).queueExpiry(600).messageExpiry(300)
                .concurrency(1).messageHandlerType("handler")
                .shovelConcurrency(1).shovelTimeIntervalInSecs(5)
                .createdAt(1000L).sweepDuration(sweepDuration)
                .build();
        service.store(queue, entity, 1200);
        return entity;
    }

    private Magazine<String> magazine(final String identifier) {
        return Magazine.<String>builder()
                .baseMagazineStorage(storage)
                .magazineIdentifier(identifier)
                .build();
    }

    private static boolean exists(final Magazine<String> magazine, final MagazineData<String> data) {
        final int shard = data.getShard() == null ? 0 : data.getShard();
        return !magazine.peek(Map.of(shard, Set.of(data.getFirePointer()))).isEmpty();
    }

    private static void assertNothingToFire(final Magazine<String> magazine) {
        assertThrows(MagazineException.class, magazine::fire, "expected an empty magazine");
    }
}
