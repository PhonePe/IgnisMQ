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

package com.phonepe.ignis;

import com.phonepe.ignis.config.RegistryConfig;
import com.aerospike.client.Bin;
import com.aerospike.client.Key;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableSet;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.common.QueueType;
import com.phonepe.ignis.common.ShardDepth;
import com.phonepe.ignis.common.TimeToLive;
import com.phonepe.ignis.common.TimeUnit;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.refresh.QueueRefresher;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.request.CreateQueueRequest;
import com.phonepe.ignis.request.ShovelConfig;
import com.phonepe.ignis.scheduler.IgnisSchedulers;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.storage.BaseStorage;
import com.phonepe.ignis.util.AerospikeTestBase;
import com.phonepe.ignis.util.RequestFactory;
import com.phonepe.ignis.util.TestMessageHandler;
import com.phonepe.ignis.utils.Constants;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.curator.framework.CuratorFramework;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.aerospike.client.policy.Policy;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class IgnisMQManagerTest extends AerospikeTestBase {
    private static final String MESSAGE_HANDLER_TYPE = "messageHandler";

    private StorageClient<com.aerospike.client.IAerospikeClient> storageClient;
    private IgnisMQManager ignisMQManager;
    private AerospikeQueueService aerospikeQueueService;
    private SimpleMeterRegistry metricRegistry;

    @BeforeEach
    void setUp() throws Exception {
        storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);

        metricRegistry = new SimpleMeterRegistry();
        ignisMQManager = new IgnisMQManager(
                CLIENT_ID, createBaseStorage(), new ObjectMapper(), metricRegistry,
                storageClient, mock(CuratorFramework.class), FARM_ID,
                // Uncached: the refresh tests write the registry the way another instance would.
                IgnisMQSettings.builder().registry(RegistryConfig.builder().cacheMs(0).build()).build());
        aerospikeQueueService = spy(createQueueService());

        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);
        doReturn(Collections.emptyMap()).when(aerospikeQueueService).getQueues(anyBoolean());
        Assertions.assertEquals(Collections.emptySet(), ignisMQManager.getAllQueuesFromDB());

        // Initialise Message handler
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put(MESSAGE_HANDLER_TYPE,
                new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);
    }

    @AfterEach
    void stopManager() {
        if (ignisMQManager != null) {
            ignisMQManager.stop();
            ignisMQManager = null;
        }
    }

    @Test
    void createQueueAndPublishSuccessfully() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        boolean success = ignisMQManager.getQueue("QUEUE_1").publish("true");
        Assertions.assertTrue(success);
        // Magazine's meters are folded to magazine=main/sideline for the process by default.
        Assertions.assertEquals(1, metricRegistry.find("magazine.load.outcomes")
                .tag("magazine", "main").tag("outcome", "loaded").counter().count(), 0);
        Assertions.assertNull(metricRegistry.find("magazine.load.outcomes").tag("magazine", "QUEUE_1").counter(),
                "no Magazine meter is kept per queue unless perQueueStorageMetrics is set");
    }

    /**
     * The per-shard view against a real magazine rather than a mock of one. It is the only view that
     * shows where a backlog actually sits, and its totals have to agree with the whole-queue numbers
     * or it is worse than not having it.
     */
    @Test
    void testPerShardDepthsAgreeWithTheQueueTotals() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        final IQueue<String> queue = ignisMQManager.getQueue("QUEUE_1");
        for (int message = 0; message < 5; message++) {
            queue.publish("true");
        }

        final List<ShardDepth> depths = queue.getShardDepths();

        Assertions.assertFalse(depths.isEmpty(), "a created queue must report at least one shard");
        Assertions.assertEquals(queue.getMetaData().getPublished(),
                depths.stream().mapToLong(ShardDepth::getPublished).sum(),
                "the shards must account for every published message");
    }

    /**
     * The cluster inventory the console reads. Unlike getAllQueues it does not depend on this
     * process having adopted the queue, and unlike getAllQueuesFromDB it keeps the configuration
     * rather than throwing it away.
     */
    @Test
    void testStoredQueuesCarryTheirConfigurationAndSurviveDeactivation() throws Exception {
        // setUp stubs the inventory query out for every other test in this class; this one is about
        // that query, so it goes back to the real one.
        doCallRealMethod().when(aerospikeQueueService).getQueues(anyBoolean());
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));

        Assertions.assertEquals(4, ignisMQManager.getStoredQueues(true).get("QUEUE_1").getConcurrency());
        Assertions.assertTrue(ignisMQManager.getStoredQueue("QUEUE_1").isPresent());

        ignisMQManager.deactivateQueue("QUEUE_1");

        Assertions.assertFalse(ignisMQManager.getStoredQueues(true).containsKey("QUEUE_1"));
        Assertions.assertTrue(ignisMQManager.getStoredQueues(false).containsKey("QUEUE_1"),
                "a deactivated queue is still a queue the console has to be able to show");
        Assertions.assertTrue(ignisMQManager.getStoredQueue("QUEUE_1").isPresent());
    }

    @Test
    void getAllQueuesTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_2", MESSAGE_HANDLER_TYPE));

        Set<String> expected = ImmutableSet.of("QUEUE_1", "QUEUE_2");
        Assertions.assertEquals(expected, ignisMQManager.getAllQueues().keySet());
    }

    @Test
    void deactivateQueueTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        Assertions.assertTrue(aerospikeQueueService.get("QUEUE_1").get().isActive());

        ignisMQManager.deactivateQueue("QUEUE_1");
        ignisMQManager.refreshQueues();

        assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> ignisMQManager.getQueue("QUEUE_1"));
    }

    @Test
    void deactivateNonExistentQueue() {
        assertDoesNotThrow(() -> ignisMQManager.deactivateQueue("NON_EXISTENT"),
                "deactivating a queue this instance never had is a no-op, not an error");
        assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> ignisMQManager.getQueue("NON_EXISTENT"));
    }

    @Test
    void queueNotFoundInGetQueueTest() {
        assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> ignisMQManager.getQueue("QUEUE_1"));
    }

    @Test
    void increaseQueueConsumers() throws Exception {
        CreateQueueRequest queueRequest = RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE);
        ignisMQManager.createQueue(queueRequest);

        int count = 2;
        ignisMQManager.increaseConsumers("QUEUE_1", count);
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");
        Assertions.assertEquals(count + queueRequest.getConcurrency(), magazineQueue.getNoOfConsumers());
    }

    /**
     * A queue created with no concurrency accepts publishes and runs nothing, and consumption can be
     * turned on later without recreating it. This is the publish-now-consume-later shape, and it is
     * pinned here because it is documented as supported rather than as an accident of validation.
     */
    @Test
    void aQueueWithNoConcurrencyPublishesWithoutConsumingUntilConsumersAreAdded() throws Exception {
        final CreateQueueRequest request = CreateQueueRequest.builder()
                .concurrency(0)
                .name("QUEUE_1")
                .messageHandlerType(MESSAGE_HANDLER_TYPE)
                .messageExpiry(TimeToLive.builder().duration(5).timeUnit(TimeUnit.MINUTE).build())
                .queueExpiry(TimeToLive.builder().duration(5).timeUnit(TimeUnit.MINUTE).build())
                .batchingConfig(BatchingConfig.builder().build())
                .build();
        ignisMQManager.createQueue(request);

        final MagazineQueue<String> queue = (MagazineQueue<String>) ignisMQManager.<String>getQueue("QUEUE_1");
        Assertions.assertEquals(0, queue.getNoOfConsumers(), "nothing should be consuming yet");
        Assertions.assertTrue(queue.publish("held for later"), "the queue still accepts publishes");

        ignisMQManager.increaseConsumers("QUEUE_1", 2);

        Assertions.assertEquals(2, queue.getNoOfConsumers());
        Assertions.assertEquals(2, ignisMQManager.getStoredQueue("QUEUE_1").orElseThrow().getConcurrency(),
                "the new count is persisted, so every other instance adopts it on its next refresh");
    }

    @Test
    void persistentQueueNeverExpires() throws Exception {
        ignisMQManager.createQueue(CreateQueueRequest.builder()
                .name("PERSISTENT_Q").concurrency(1).messageHandlerType(MESSAGE_HANDLER_TYPE)
                .queueType(QueueType.PERSISTENT)
                .messageExpiry(TimeToLive.builder().duration(5).timeUnit(TimeUnit.MINUTE).build())
                .build());

        Assertions.assertTrue(ignisMQManager.<String>getQueue("PERSISTENT_Q").publish("kept"));
        final QueueEntity stored = ignisMQManager.getStoredQueue("PERSISTENT_Q").orElseThrow();
        Assertions.assertEquals(QueueType.PERSISTENT, stored.getQueueType());
        Assertions.assertEquals(Constants.NEVER_EXPIRE, stored.getQueueExpiry());
        Assertions.assertEquals(Constants.NEVER_EXPIRE, stored.metaDataTtl());
        Assertions.assertEquals(-1, aerospikeClient.get(null, new Key(AEROSPIKE_NAMESPACE,
                String.format("%s_%s_ignis_queues", FARM_ID, CLIENT_ID), "PERSISTENT_Q")).getTimeToLive());

        stored.setCreatedAt(0L);
        Assertions.assertFalse(QueueRefresher.hasExpired(stored), "a persistent queue never expires");
    }

    @Test
    void persistentQueueWithNeverExpiringMessagesStoresThemWithoutTtl() throws Exception {
        ignisMQManager.createQueue(CreateQueueRequest.builder()
                .name("FOREVER_Q").concurrency(0).messageHandlerType(MESSAGE_HANDLER_TYPE)
                .queueType(QueueType.PERSISTENT).messageExpiry(TimeToLive.never()).build());

        Assertions.assertTrue(ignisMQManager.<String>getQueue("FOREVER_Q").publish("kept"));
        Assertions.assertEquals(Constants.NEVER_EXPIRE,
                ignisMQManager.getStoredQueue("FOREVER_Q").orElseThrow().getMessageExpiry());
        final List<Integer> ttls = new ArrayList<>();
        aerospikeClient.scanAll(null, AEROSPIKE_NAMESPACE, String.format("%s_%s_%s", FARM_ID, CLIENT_ID,
                Constants.AEROSPIKE_DATA_SET), (key, record) -> ttls.add(record.getTimeToLive()));
        Assertions.assertEquals(List.of(-1), ttls);
    }

    @Test
    void persistentQueueWithQueueExpiryIsRejected() {
        assertIgnisError(ErrorCode.INVALID_REQUEST, () -> ignisMQManager.createQueue(CreateQueueRequest.builder()
                .name("PERSISTENT_Q").concurrency(1).messageHandlerType(MESSAGE_HANDLER_TYPE)
                .queueType(QueueType.PERSISTENT)
                .queueExpiry(TimeToLive.builder().duration(5).timeUnit(TimeUnit.MINUTE).build())
                .build()));
    }

    @Test
    void decreaseQueueConsumers() throws Exception {
        CreateQueueRequest queueRequest = RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE);
        ignisMQManager.createQueue(queueRequest);

        int count = 1;
        ignisMQManager.decreaseConsumers("QUEUE_1", count);
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");
        Assertions.assertEquals(queueRequest.getConcurrency() - count, magazineQueue.getNoOfConsumers());
    }

    @Test
    void increaseShovelConsumers() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        ShovelConfig shovelConfig = ShovelConfig.builder().concurrency(5).build();
        ignisMQManager.scheduleShoveling("QUEUE_1", shovelConfig);
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");
        Assertions.assertEquals(9, magazineQueue.getNoOfShovelConsumers());

        ignisMQManager.createQueue(
                CreateQueueRequest.builder().name("QUEUE_2")
                        .concurrency(5)
                        .messageHandlerType(MESSAGE_HANDLER_TYPE)
                        .build());
        ignisMQManager.scheduleShoveling("QUEUE_2", shovelConfig);
        magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_2");
        Assertions.assertEquals(5, magazineQueue.getNoOfShovelConsumers());
    }

    @Test
    void metaDataTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");

        Assertions.assertEquals(0, magazineQueue.getPendingMessageCount());
        Assertions.assertEquals(0, magazineQueue.getMetaData().getPublished());
        Assertions.assertEquals(0, magazineQueue.getMetaData().getConsumed());

        ignisMQManager.getQueue("QUEUE_1").publish("true");
        ignisMQManager.getQueue("QUEUE_1").publish("true");
        ignisMQManager.getQueue("QUEUE_1").publish("false");
        ignisMQManager.getQueue("QUEUE_1").publish("true");
        ignisMQManager.getQueue("QUEUE_1").publish("false");

        Assertions.assertEquals(5, magazineQueue.getMetaData().getPublished());
    }

    @Test
    void maxAllowedConsumerExceededExceptionInMainMagazineTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");

        assertIgnisError(ErrorCode.MAX_ALLOWED_CONSUMERS_EXCEEDED, () -> magazineQueue.createConsumers(100));
    }

    /**
     * The cap and the request validation disagreed: {@code @Max(100)} accepted a concurrency of 100
     * that the queue then refused at creation, because the guard rejected on reaching the limit
     * rather than on passing it.
     */
    @Test
    void testTheConsumerCapIsReachableRatherThanOneShortOfIt() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");
        final int room = Constants.MAX_CONSUMERS_ALLOWED - magazineQueue.getNoOfConsumers();

        try {
            magazineQueue.createConsumers(room);

            Assertions.assertEquals(Constants.MAX_CONSUMERS_ALLOWED, magazineQueue.getNoOfConsumers());
            assertIgnisError(ErrorCode.MAX_ALLOWED_CONSUMERS_EXCEEDED, () -> magazineQueue.createConsumers(1));
        } finally {
            magazineQueue.stopConsumers(Constants.MAX_CONSUMERS_ALLOWED);
        }
    }

    /**
     * A manual shovel is a one-shot. Its future was kept in the queue's shovel list for ever, so
     * every on-demand drain permanently consumed one of the queue's shovel slots and a long-lived
     * process would eventually be unable to shovel at all.
     */
    @Test
    void testAFinishedOneShotShovelReleasesItsSlot() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");
        final int scheduled = magazineQueue.getNoOfShovelConsumers();

        magazineQueue.shovelSidelinedMessages(1);

        Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> Assertions.assertEquals(scheduled, magazineQueue.getNoOfShovelConsumers(),
                        "a completed one-shot shovel must not keep holding a slot"));
    }

    @Test
    void invalidShovelTimeInternalExceptionTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");

        assertIgnisError(ErrorCode.INVALID_SHOVEL_TIME_INTERVAL, () -> magazineQueue.scheduleShoveling(0, 100000));
    }

    @Test
    void negativeShovelTimeInternalExceptionTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");

        assertIgnisError(ErrorCode.INVALID_SHOVEL_TIME_INTERVAL, () -> magazineQueue.scheduleShoveling(0, -1));
    }

    @Test
    void maxAllowedConsumerExceededExceptionInSidelineMagazineTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue magazineQueue = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");

        assertIgnisError(ErrorCode.MAX_ALLOWED_CONSUMERS_EXCEEDED, () -> magazineQueue.shovelSidelinedMessages(100));
    }

    @Test
    void invalidQueueExpiryExceptionTest() {
        assertIgnisError(ErrorCode.INVALID_REQUEST, () -> ignisMQManager.createQueue(
                CreateQueueRequest.builder().name("QUEUE_1")
                        .concurrency(5)
                        .messageHandlerType(MESSAGE_HANDLER_TYPE)
                        .queueExpiry(TimeToLive.builder()
                                .timeUnit(TimeUnit.DAY)
                                .duration(1000)
                                .build())
                        .build()));
    }

    @Test
    void invalidMessageExpiryExceptionTest() {
        assertIgnisError(ErrorCode.INVALID_REQUEST, () -> ignisMQManager.createQueue(
                CreateQueueRequest.builder().name("QUEUE_1")
                        .concurrency(5)
                        .messageHandlerType(MESSAGE_HANDLER_TYPE)
                        .messageExpiry(TimeToLive.builder()
                                .timeUnit(TimeUnit.DAY)
                                .duration(1000)
                                .build())
                        .build()));
    }

    @Test
    void messageExpiryMoreThanQueueExpiryExceptionTest() {
        assertIgnisError(ErrorCode.INVALID_REQUEST, () -> ignisMQManager.createQueue(
                CreateQueueRequest.builder().name("QUEUE_1")
                        .concurrency(5)
                        .messageHandlerType(MESSAGE_HANDLER_TYPE)
                        .messageExpiry(TimeToLive.builder()
                                .timeUnit(TimeUnit.DAY)
                                .duration(2)
                                .build())
                        .queueExpiry(TimeToLive.builder()
                                .timeUnit(TimeUnit.DAY)
                                .duration(1)
                                .build())
                        .build()));
    }

    @Test
    void createExistingQueueExceptionTest() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        assertIgnisError(ErrorCode.QUEUE_ALREADY_EXISTS,
                () -> ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE)));
    }

    @Test
    void invalidMessageHandlerExceptionTest() {
        assertIgnisError(ErrorCode.INVALID_MESSAGE_HANDLER,
                () -> ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", "INVALID")));
    }

    @Test
    void testSweepQueueNonExistentQueue() {
        assertDoesNotThrow(() -> ignisMQManager.sweepQueue("NON_EXISTENT"),
                "sweeping a queue that does not exist logs and returns rather than throwing");
    }

    @Test
    void testSweepQueueExistingQueue() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));

        assertDoesNotThrow(() -> ignisMQManager.sweepQueue("QUEUE_1"),
                "sweeping a live queue with nothing to sweep must succeed");
        assertNotNull(ignisMQManager.getQueue("QUEUE_1"), "a sweep must not retire the queue");
    }

    @Test
    void testRefreshQueuesWithNoHandlers() throws Exception {
        // Create a fresh manager without handlers
        StorageClient<com.aerospike.client.IAerospikeClient> sc = mock(StorageClient.class);
        when(sc.getClient()).thenReturn(aerospikeClient);

        IgnisMQManager manager = new IgnisMQManager(
                CLIENT_ID, createBaseStorage(), new ObjectMapper(), new SimpleMeterRegistry(),
                sc, mock(CuratorFramework.class), FARM_ID, null);
        try {
            // No message handlers are registered, so there is nothing to build a queue against.
            assertDoesNotThrow(manager::refreshQueues,
                    "a refresh with no handlers registered logs and returns rather than throwing");
            assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> manager.getQueue("QUEUE_1"));
        } finally {
            manager.stop();
        }
    }

    @Test
    void testRefreshQueuesCreatesNewActiveQueues() throws Exception {
        // Create a queue in the real aerospike but NOT in ignisMQManager's map
        // Then refreshQueues should pick it up
        QueueEntity entity = QueueEntity.builder()
                .active(true).shards(1).queueExpiry(300).messageExpiry(60)
                .concurrency(1).messageHandlerType(MESSAGE_HANDLER_TYPE)
                .shovelConcurrency(0).shovelTimeIntervalInSecs(0)
                .createdAt(System.currentTimeMillis())
                .sweepDuration(20 * 60 * 1000L)
                .build();

        // Reset the spy to return actual data
        reset(aerospikeQueueService);
        AerospikeQueueService realService = createQueueService();
        realService.store("REFRESH_QUEUE", entity, 1200);

        // Re-spy
        aerospikeQueueService = spy(realService);
        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);

        ignisMQManager.refreshQueues();

        // The queue should now be in the map
        Assertions.assertNotNull(ignisMQManager.getAllQueues().get("REFRESH_QUEUE"));
    }

    @Test
    void testGetQueueAdoptsAQueueStoredByAnotherInstance() throws Exception {
        final com.aerospike.client.IAerospikeClient client = spy(aerospikeClient);
        // Built first: registering handlers refreshes, which would adopt an already stored queue.
        final IgnisMQManager manager = managerOver(client);
        final AerospikeQueueService realService = storeElsewhere("ADOPT_QUEUE", storedEntity(true, 2));
        try {
            final IQueue<String> queue = manager.getQueue("ADOPT_QUEUE");

            assertSame(queue, manager.getQueue("ADOPT_QUEUE"));
            assertEquals(2, ((MagazineQueue<?>) queue).getNoOfConsumers());
            assertTrue(queue.publish("m"));
            verify(client, times(1)).get(any(Policy.class), argThat(registryKey("ADOPT_QUEUE")));
        } finally {
            manager.stop();
            realService.updateState("ADOPT_QUEUE", false);
        }
    }

    @Test
    void testAMissIsReadOncePerNameWhateverTheCallers() throws Exception {
        final com.aerospike.client.IAerospikeClient client = spy(aerospikeClient);
        final IgnisMQManager manager = managerOver(client);
        try {
            final List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                threads.add(new Thread(() -> assertIgnisError(ErrorCode.QUEUE_NOT_FOUND,
                        () -> manager.getQueue("WRONG_NAME"))));
            }
            threads.forEach(Thread::start);
            for (Thread thread : threads) {
                thread.join();
            }
            assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> manager.getQueue("WRONG_NAME"));

            verify(client, times(1)).get(any(Policy.class), argThat(registryKey("WRONG_NAME")));
        } finally {
            manager.stop();
        }
    }

    @Test
    void testAnInactiveOrExpiredStoredQueueIsNotAdopted() {
        storeElsewhere("INACTIVE_QUEUE", storedEntity(false, 1));
        final QueueEntity expired = storedEntity(true, 1);
        expired.setCreatedAt(System.currentTimeMillis() - 301_000L);
        createQueueService().store("EXPIRED_QUEUE", expired, 1200);

        assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> ignisMQManager.getQueue("INACTIVE_QUEUE"));
        assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> ignisMQManager.getQueue("EXPIRED_QUEUE"));
        assertTrue(ignisMQManager.getAllQueues().isEmpty());
    }

    @Test
    void testConcurrentGetQueueAndRefreshAdoptOnce() throws Exception {
        final AerospikeQueueService realService = storeElsewhere("RACE_QUEUE", storedEntity(true, 1));
        final Set<IQueue<?>> seen = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));
        final List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            threads.add(new Thread(() -> seen.add(ignisMQManager.getQueue("RACE_QUEUE"))));
        }
        threads.add(new Thread(ignisMQManager::refreshQueues));
        threads.forEach(Thread::start);
        for (Thread thread : threads) {
            thread.join();
        }

        assertEquals(1, seen.size());
        assertSame(seen.iterator().next(), ignisMQManager.getAllQueues().get("RACE_QUEUE"));
        realService.updateState("RACE_QUEUE", false);
    }

    @Test
    void testADeactivatedQueueIsNotReadoptedFromTheLookupCache() {
        storeElsewhere("GONE_QUEUE", storedEntity(true, 1));
        ignisMQManager.getQueue("GONE_QUEUE");

        ignisMQManager.deactivateQueue("GONE_QUEUE");

        assertIgnisError(ErrorCode.QUEUE_NOT_FOUND, () -> ignisMQManager.getQueue("GONE_QUEUE"));
    }

    /**
     * The upgrade path for every queue that exists today. A queue created before the handler
     * timeout was configurable has no such bin, which reads back as zero - and zero is not merely
     * an unhelpful default, it clamps to a 1 ms timeout, which would time out and sideline every
     * batch on the queue. The fallback is what stands between an upgrade and total data diversion.
     */
    @Test
    void testAQueueCreatedBeforeTheHandlerTimeoutBinFallsBackToTheDefault() throws Exception {
        final long sweepDuration = 60 * 60 * 1000L;
        QueueEntity entity = QueueEntity.builder()
                .active(true).shards(1).queueExpiry(300).messageExpiry(60)
                .concurrency(1).messageHandlerType(MESSAGE_HANDLER_TYPE)
                .shovelConcurrency(0).shovelTimeIntervalInSecs(0)
                .createdAt(System.currentTimeMillis())
                .sweepDuration(sweepDuration)
                .build();

        reset(aerospikeQueueService);
        AerospikeQueueService realService = createQueueService();
        realService.store("LEGACY_TIMEOUT_QUEUE", entity, 1200);
        // Written, then stripped, so the record is shaped exactly as one from a version that had
        // never heard of the bin rather than one that wrote a zero into it.
        aerospikeClient.put(null,
                new Key(AEROSPIKE_NAMESPACE,
                        String.format("%s_%s_ignis_queues", FARM_ID, CLIENT_ID), "LEGACY_TIMEOUT_QUEUE"),
                Bin.asNull("handlerTimeout"));
        Assertions.assertEquals(0L,
                realService.get("LEGACY_TIMEOUT_QUEUE").orElseThrow().getHandlerTimeout(),
                "precondition: the bin is absent and reads back as the sentinel");

        aerospikeQueueService = spy(realService);
        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);

        ignisMQManager.refreshQueues();

        MagazineQueue queue = (MagazineQueue) ignisMQManager.getAllQueues().get("LEGACY_TIMEOUT_QUEUE");
        Assertions.assertNotNull(queue);
        // A one-hour sweep duration puts the clamp ceiling at 30 minutes, well clear of the
        // 10-minute default, so the assertion distinguishes the fallback from the clamp rather
        // than passing on a coincidence of the two.
        Assertions.assertEquals(Constants.DEFAULT_HANDLER_TIMEOUT_IN_MINS * 60 * 1000L,
                queue.getHandlerTimeoutMillis(),
                "a queue predating the bin must fall back to the default, not to a 1 ms timeout");
    }

    @Test
    void testRefreshQueuesDeactivatesInactiveQueues() throws Exception {
        // First create a queue
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        Assertions.assertNotNull(ignisMQManager.getAllQueues().get("QUEUE_1"));

        // Now deactivate in DB
        reset(aerospikeQueueService);
        AerospikeQueueService realService = createQueueService();
        // The queue already exists in aerospike from createQueue. Mark it inactive.
        realService.updateState("QUEUE_1", false);

        aerospikeQueueService = spy(realService);
        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);

        ignisMQManager.refreshQueues();

        // Queue should be removed from map
        Assertions.assertFalse(ignisMQManager.getAllQueues().containsKey("QUEUE_1"));
    }

    @Test
    void testRefreshQueuesUpdatesConcurrency() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue q = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");
        int originalConsumers = q.getNoOfConsumers();

        // Reset spy and update concurrency in DB
        reset(aerospikeQueueService);
        AerospikeQueueService realService = createQueueService();
        realService.updateConcurrency("QUEUE_1", originalConsumers + 2);

        aerospikeQueueService = spy(realService);
        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);

        ignisMQManager.refreshQueues();

        // Consumers should have increased
        Assertions.assertEquals(originalConsumers + 2, q.getNoOfConsumers());
    }

    @Test
    void testRefreshQueuesDecreaseConcurrency() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));
        MagazineQueue q = (MagazineQueue) ignisMQManager.getQueue("QUEUE_1");
        int originalConsumers = q.getNoOfConsumers();
        Assertions.assertTrue(originalConsumers > 1);

        // Reset spy and update concurrency in DB to lower value
        reset(aerospikeQueueService);
        AerospikeQueueService realService = createQueueService();
        realService.updateConcurrency("QUEUE_1", 1);

        aerospikeQueueService = spy(realService);
        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);

        ignisMQManager.refreshQueues();

        Assertions.assertEquals(1, q.getNoOfConsumers());
    }

    @Test
    void testRefreshQueuesUpdatesShovelConfig() throws Exception {
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", MESSAGE_HANDLER_TYPE));

        // Queue was created with shovel config. Update the shovel config in DB
        reset(aerospikeQueueService);
        AerospikeQueueService realService = createQueueService();
        realService.updateShovelConfig("QUEUE_1", 3, 10);

        aerospikeQueueService = spy(realService);
        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);

        ignisMQManager.refreshQueues();

        // A changed shovel config is applied by stopping every shovel and rescheduling at the new
        // concurrency, so the live shovel count is what proves the refresh took effect.
        final MagazineQueue<?> refreshed = (MagazineQueue<?>) ignisMQManager.getQueue("QUEUE_1");
        Assertions.assertEquals(3, refreshed.getNoOfShovelConsumers(),
                "the queue must be running the shovel concurrency stored in the backend");
    }

    @Test
    void testRefreshQueuesAddsShovelConfigWhenNone() throws Exception {
        // Create queue without shovel config
        ignisMQManager.createQueue(
                CreateQueueRequest.builder().name("QUEUE_NS")
                        .concurrency(2)
                        .messageHandlerType(MESSAGE_HANDLER_TYPE)
                        .build());

        MagazineQueue q = (MagazineQueue) ignisMQManager.getQueue("QUEUE_NS");
        Assertions.assertNull(q.getShovelConfig());

        // Now set shovel config in DB
        reset(aerospikeQueueService);
        AerospikeQueueService realService = createQueueService();
        realService.updateShovelConfig("QUEUE_NS", 2, 5);

        aerospikeQueueService = spy(realService);
        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, aerospikeQueueService);

        ignisMQManager.refreshQueues();
    }

    /**
     * The manager did not build this storage client, so it must not close it: the caller that
     * supplied it may still be using it.
     */
    @Test
    void testStopDoesNotCloseAnExternallyOwnedStorageClient() {
        ignisMQManager.stop();
        verify(storageClient, never()).stop();
    }

    @Test
    void testStopIsIdempotent() {
        ignisMQManager.stop();
        ignisMQManager.stop();
        verify(storageClient, never()).stop();
    }

    @Test
    void testStopLeavesNoSchedulerThreadsBehind() throws Exception {
        final Field schedulersField = IgnisMQManager.class.getDeclaredField("schedulers");
        schedulersField.setAccessible(true);
        final IgnisSchedulers schedulers = (IgnisSchedulers) schedulersField.get(ignisMQManager);
        assertNotNull(schedulers, "the manager must own its schedulers");

        ignisMQManager.stop();

        assertTrue(schedulers.isStopped(), "both pools must be shut down");
        Awaitility.await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(50))
                .untilAsserted(() -> {
                    assertEquals(0, schedulers.getWorker().poolSize(), "no worker thread may survive stop()");
                    assertEquals(0, schedulers.getControl().poolSize(), "no control thread may survive stop()");
                });
    }

    @Test
    void testMeterRegistryIsRequired() {
        final BaseStorage storage = createBaseStorage();
        final ObjectMapper objectMapper = new ObjectMapper();
        final CuratorFramework curator = mock(CuratorFramework.class);

        Assertions.assertThrows(NullPointerException.class,
                () -> new IgnisMQManager(CLIENT_ID, storage, objectMapper, null,
                        storageClient, curator, FARM_ID, null));
    }

    @Test
    void testGetTaskInitializer() {
        Assertions.assertNotNull(ignisMQManager.getTaskInitializer());
    }

    private static void assertIgnisError(ErrorCode expected, Executable executable) {
        final IgnisMQException exception = Assertions.assertThrows(IgnisMQException.class, executable);
        Assertions.assertEquals(expected, exception.getErrorCode());
    }

    private static QueueEntity storedEntity(final boolean active, final int concurrency) {
        return QueueEntity.builder()
                .active(active).shards(1).queueExpiry(300).messageExpiry(60)
                .concurrency(concurrency).messageHandlerType(MESSAGE_HANDLER_TYPE)
                .shovelConcurrency(0).shovelTimeIntervalInSecs(0)
                .createdAt(System.currentTimeMillis())
                .sweepDuration(20 * 60 * 1000L)
                .build();
    }

    /** Stores a queue in the shared registry, as another instance would. */
    private AerospikeQueueService storeElsewhere(final String name, final QueueEntity entity) {
        final AerospikeQueueService realService = createQueueService();
        realService.store(name, entity, 1200);
        return realService;
    }

    /** A second manager whose Aerospike client the test can count reads on. */
    private IgnisMQManager managerOver(final com.aerospike.client.IAerospikeClient client) {
        final StorageClient<com.aerospike.client.IAerospikeClient> counted = mock(StorageClient.class);
        when(counted.getClient()).thenReturn(client);
        final IgnisMQManager manager = new IgnisMQManager(CLIENT_ID, createBaseStorage(), new ObjectMapper(),
                new SimpleMeterRegistry(), counted, mock(CuratorFramework.class), FARM_ID, null);
        manager.initialiseMessageHandlers(Map.of(MESSAGE_HANDLER_TYPE,
                new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler())));
        return manager;
    }

    private static org.mockito.ArgumentMatcher<com.aerospike.client.Key> registryKey(final String name) {
        return key -> key != null && key.userKey != null && name.equals(key.userKey.getObject());
    }
}
