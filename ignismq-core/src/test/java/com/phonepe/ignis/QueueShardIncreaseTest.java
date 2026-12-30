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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.common.Envelope;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.config.RegistryConfig;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.refresh.RefreshableQueue;
import com.phonepe.ignis.request.CreateQueueRequest;
import com.phonepe.ignis.util.AerospikeTestBase;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.curator.framework.CuratorFramework;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Shards are raised online, never lowered; another instance rebuilds on its next refresh. */
class QueueShardIncreaseTest extends AerospikeTestBase {

    private static final String QUEUE = "SHARDED_Q";

    private final AtomicInteger handled = new AtomicInteger();
    private final List<Envelope<String>> delivered = new CopyOnWriteArrayList<>();
    private final CountDownLatch inFlight = new CountDownLatch(1);
    private volatile boolean blockFirst;
    private IgnisMQManager manager;
    private IgnisMQManager other;

    @BeforeEach
    void setUp() throws Exception {
        manager = manager();
        manager.createQueue(CreateQueueRequest.builder().deliveryProfile(DeliveryProfile.LOW_LATENCY)
                .name(QUEUE)
                .shards(2).concurrency(0).messageHandlerType("h").build());
        other = manager();
        other.getQueue(QUEUE);
    }

    @AfterEach
    void tearDown() {
        manager.stop();
        other.stop();
    }

    @Test
    void anIncreaseRebuildsTheQueueHereAndElsewhereOnRefreshWithoutLosingMessages() throws Exception {
        final IQueue<String> before = manager.getQueue(QUEUE);
        before.publish("before");

        manager.increaseShards(QUEUE, 4);

        assertEquals(4, shards(manager));
        assertEquals(4, manager.getStoredQueue(QUEUE).orElseThrow().getShards());
        assertEquals(2, shards(other), "another instance keeps serving the old shards until it refreshes");
        other.refreshQueues();
        assertEquals(4, shards(other));

        for (int i = 0; i < 20; i++) {
            manager.getQueue(QUEUE).publish("after-" + i);
        }
        manager.increaseConsumers(QUEUE, 2);
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> handled.get() >= 21);
    }

    /** A rebuild is not a failure: an interrupted message goes back unchanged, as on a drain. */
    @Test
    void aMessageInFlightDuringTheRebuildIsRequeuedNotCountedAsAnAttempt() throws Exception {
        blockFirst = true;
        manager.getQueue(QUEUE).publish("in-flight");
        manager.increaseConsumers(QUEUE, 1);
        assertTrue(inFlight.await(30, TimeUnit.SECONDS));

        manager.increaseShards(QUEUE, 4);
        manager.increaseConsumers(QUEUE, 1);

        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> delivered.size() >= 2);
        assertEquals(0, delivered.get(1).getAttempt());
        assertEquals(0, manager.getQueue(QUEUE).getSidelinedMessageCount());
    }

    @Test
    void theCountCanOnlyGoUpAndWithinTheMaximum() {
        assertEquals(ErrorCode.INVALID_REQUEST, refused(2));
        assertEquals(ErrorCode.INVALID_REQUEST, refused(1));
        assertEquals(ErrorCode.INVALID_REQUEST, refused(513));
        assertEquals(ErrorCode.QUEUE_NOT_FOUND, assertThrows(IgnisMQException.class,
                () -> manager.increaseShards("NOPE", 4)).getErrorCode());
    }

    @Test
    void aOneShardQueueWithMessagesIsRefusedAndNothingChanges() throws Exception {
        manager.createQueue(CreateQueueRequest.builder().deliveryProfile(DeliveryProfile.LOW_LATENCY)
                .name("SINGLE_Q").shards(1).concurrency(0)
                .messageHandlerType("h").build());
        manager.getQueue("SINGLE_Q").publish("waiting");

        assertThrows(RuntimeException.class, () -> manager.increaseShards("SINGLE_Q", 4));

        assertEquals(1, manager.getStoredQueue("SINGLE_Q").orElseThrow().getShards());
    }

    private ErrorCode refused(final int shards) {
        return assertThrows(IgnisMQException.class, () -> manager.increaseShards(QUEUE, shards)).getErrorCode();
    }

    private static int shards(final IgnisMQManager owner) {
        return ((RefreshableQueue) owner.getAllQueues().get(QUEUE)).getShards();
    }

    private IgnisMQManager manager() {
        final StorageClient<com.aerospike.client.IAerospikeClient> storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);
        // Registry uncached, as a refresh after registry.cacheMs sees it.
        final IgnisMQManager built = new IgnisMQManager(CLIENT_ID, createBaseStorage(), new ObjectMapper(),
                new SimpleMeterRegistry(), storageClient, mock(CuratorFramework.class), FARM_ID,
                IgnisMQSettings.builder().registry(RegistryConfig.builder().cacheMs(0).build()).build());
        built.initialiseMessageHandlers(Map.of("h", new AbstractMap.SimpleEntry<>(String.class,
                new MessageHandler<String>() {
                    @Override
                    public Set<Class<?>> getIgnorableExceptions() {
                        return Set.of();
                    }

                    @Override
                    public boolean handle(final String message) {
                        handled.incrementAndGet();
                        return true;
                    }

                    @Override
                    public boolean handleEnvelope(final Envelope<String> envelope) throws Exception {
                        delivered.add(envelope);
                        if (blockFirst && delivered.size() == 1) {
                            inFlight.countDown();
                            Thread.sleep(60_000);
                        }
                        return handle(envelope.getPayload());
                    }

                    @Override
                    public boolean handle(final List<String> messages) {
                        handled.addAndGet(messages.size());
                        return true;
                    }
                })));
        return built;
    }
}
