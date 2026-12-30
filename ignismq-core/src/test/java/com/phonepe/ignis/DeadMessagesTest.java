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
import com.phonepe.ignis.common.QueueLag;
import com.phonepe.ignis.request.CreateQueueRequest;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.util.AerospikeTestBase;
import com.phonepe.magazine.Magazine;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.curator.framework.CuratorFramework;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

class DeadMessagesTest extends AerospikeTestBase {

    private IgnisMQManager manager;
    private final List<Envelope<String>> delivered = new CopyOnWriteArrayList<>();
    private volatile boolean accept;

    @BeforeEach
    void setUp() throws Exception {
        final StorageClient<com.aerospike.client.IAerospikeClient> storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);
        manager = new IgnisMQManager(CLIENT_ID, createBaseStorage(), new ObjectMapper(), new SimpleMeterRegistry(),
                storageClient, mock(CuratorFramework.class), FARM_ID, null);
        final AerospikeQueueService service = spy(createQueueService());
        final Field field = IgnisMQManager.class.getDeclaredField("queueService");
        field.setAccessible(true);
        field.set(manager, service);
        doReturn(Collections.emptyMap()).when(service).getQueues(anyBoolean());
        final Map<String, Map.Entry<Class, MessageHandler>> handlers = new HashMap<>();
        handlers.put("h", new AbstractMap.SimpleEntry<>(String.class, new MessageHandler<String>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                return Set.of();
            }

            @Override
            public boolean handle(final String message) {
                return accept;
            }

            @Override
            public boolean handle(final List<String> messages) {
                return accept;
            }

            @Override
            public boolean handleEnvelope(final Envelope<String> envelope) {
                delivered.add(envelope);
                return accept;
            }
        }));
        manager.initialiseMessageHandlers(handlers);
        manager.createQueue(CreateQueueRequest.builder().deliveryProfile(DeliveryProfile.LOW_LATENCY)
                .name("DLQ").concurrency(1).messageHandlerType("h")
                .maxAttempts(1).build());
    }

    @AfterEach
    void tearDown() {
        manager.stop();
    }

    @Test
    void aMessageAtItsLimitIsDeadAndCanBeInspectedAndReplayed() throws Exception {
        final IQueue<String> queue = manager.getQueue("DLQ");
        queue.publish("poison");
        awaitDead(queue, 1);

        final QueueLag lag = ((MagazineQueue<String>) queue).getMetaDataWithLag().getLag();
        Assertions.assertNotNull(lag.dead(), "a dead message has a dead lag");
        Assertions.assertNull(lag.pending(), "nothing is waiting in the queue");
        Assertions.assertNull(lag.expiryHeadroom());

        final List<Envelope<String>> dead = queue.peekDeadMessages(10);
        Assertions.assertEquals(1, dead.size());
        Assertions.assertEquals("poison", dead.get(0).getPayload());
        Assertions.assertEquals(1, dead.get(0).getAttempt());
        Assertions.assertEquals("rejected", dead.get(0).getLastError());

        accept = true;
        delivered.clear();
        Assertions.assertEquals(1, queue.replayDeadMessages(10));
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> !delivered.isEmpty());
        Assertions.assertEquals(0, delivered.get(0).getAttempt(), "replay grants a fresh set of attempts");
        Assertions.assertEquals(0, queue.getDeadMessageCount());
    }

    @Test
    void aReplayThatCannotReachTheQueueLeavesTheMessageDead() throws Exception {
        final IQueue<String> queue = manager.getQueue("DLQ");
        queue.publish("poison");
        awaitDead(queue, 1);
        final Field field = MagazineQueue.class.getDeclaredField("magazine");
        field.setAccessible(true);
        final Magazine<String> main = mock(Magazine.class);
        when(main.load(anyString(), any())).thenThrow(new IllegalStateException("storage down"));
        field.set(queue, main);

        Assertions.assertEquals(0, queue.replayDeadMessages(10));
        Assertions.assertEquals(1, queue.getDeadMessageCount(), "put back, not stranded as claimed");
        Assertions.assertEquals(1, queue.peekDeadMessages(10).size());
    }

    @Test
    void lagIsHowLongTheOldestWaitingMessageHasWaited() throws Exception {
        manager.createQueue(CreateQueueRequest.builder().deliveryProfile(DeliveryProfile.LOW_LATENCY)
                .name("LAG_Q").concurrency(0).messageHandlerType("h")
                .build());
        final IQueue<String> queue = manager.getQueue("LAG_Q");
        Assertions.assertNull(((MagazineQueue<String>) queue).getMetaDataWithLag().getLag().pending(), "an empty queue has no lag");

        queue.publish("waiting");
        Thread.sleep(2_100);
        final QueueLag lag = ((MagazineQueue<String>) queue).getMetaDataWithLag().getLag();
        Assertions.assertTrue(lag.pending() >= 2, "lag was " + lag.pending());
        Assertions.assertEquals(2 * 24 * 3600 - lag.pending(), lag.expiryHeadroom());
    }

    @Test
    void waitingMessagesCanBePeekedWithoutClaimingThem() throws Exception {
        manager.createQueue(CreateQueueRequest.builder().deliveryProfile(DeliveryProfile.LOW_LATENCY)
                .name("PEEK_Q").concurrency(0).messageHandlerType("h")
                .build());
        final IQueue<String> queue = manager.getQueue("PEEK_Q");
        queue.publish("first");
        queue.publish("second");

        Assertions.assertEquals(Set.of("first", "second"), queue.peekMessages(10).stream()
                .map(Envelope::getPayload).collect(java.util.stream.Collectors.toSet()));
        Assertions.assertEquals(1, queue.peekMessages(1).size());
        Assertions.assertEquals(2, queue.getPendingMessageCount(), "peeking claims nothing");
        Assertions.assertTrue(queue.peekSidelinedMessages(10).isEmpty());
        Assertions.assertEquals(0, queue.purgeSidelinedMessages());
    }

    @Test
    void purgeDeletesEveryDeadMessage() throws Exception {
        final IQueue<String> queue = manager.getQueue("DLQ");
        queue.publish("a");
        queue.publish("b");
        awaitDead(queue, 2);

        Assertions.assertEquals(2, queue.purgeDeadMessages());
        Assertions.assertEquals(0, queue.getDeadMessageCount());
    }

    private static void awaitDead(final IQueue<String> queue, final long count) {
        Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200))
                .until(() -> queue.getDeadMessageCount() == count);
    }
}
