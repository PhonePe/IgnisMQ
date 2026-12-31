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

import com.aerospike.client.query.RecordSet;
import com.aerospike.client.query.Statement;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.Envelope;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.util.AerospikeTestBase;
import com.phonepe.ignis.util.RequestFactory;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.Utils;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.curator.framework.CuratorFramework;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

class GracefulDrainTest extends AerospikeTestBase {

    private static final String QUEUE = "DRAIN_Q";

    @Test
    void stopLetsAnInFlightMessageFinish() throws Exception {
        final SlowHandler slow = new SlowHandler(1_000);
        final IgnisMQManager manager = manager(10_000, slow);
        manager.createQueue(RequestFactory.createQueueRequest(QUEUE, "h"));
        manager.<String>getQueue(QUEUE).publish("m1");
        Assertions.assertTrue(slow.started.await(30, TimeUnit.SECONDS));

        manager.stop();

        Assertions.assertEquals(List.of("m1"), slow.finished);
        Assertions.assertEquals(0, storedMessages(), "nothing left once the drain completes");
    }

    @Test
    void stopTimeoutRequeuesTheMessageWithoutCountingAnAttempt() throws Exception {
        final SlowHandler slow = new SlowHandler(60_000);
        final IgnisMQManager manager = manager(200, slow);
        manager.createQueue(RequestFactory.createQueueRequest(QUEUE, "h"));
        manager.<String>getQueue(QUEUE).publish("m1");
        Assertions.assertTrue(slow.started.await(30, TimeUnit.SECONDS));

        manager.stop();

        Assertions.assertTrue(slow.finished.isEmpty());
        final List<Envelope<String>> redelivered = redelivered();
        Assertions.assertEquals(1, redelivered.size());
        Assertions.assertEquals("m1", redelivered.get(0).getPayload());
        Assertions.assertEquals(0, redelivered.get(0).getAttempt());
        Assertions.assertNull(redelivered.get(0).getLastError());
    }

    /** Every message record left in the queue's stores, claimed or not. */
    private long storedMessages() {
        final Statement statement = new Statement();
        statement.setNamespace(AEROSPIKE_NAMESPACE);
        statement.setSetName(Utils.getMagazineSet(CLIENT_ID, Constants.AEROSPIKE_DATA_SET));
        long records = 0;
        try (RecordSet recordSet = aerospikeClient.query(null, statement)) {
            while (recordSet.next()) {
                records++;
            }
        }
        return records;
    }

    /** Starts a fresh manager on the same storage and collects the first message it delivers. */
    private List<Envelope<String>> redelivered() throws Exception {
        final List<Envelope<String>> received = new CopyOnWriteArrayList<>();
        final IgnisMQManager manager = manager(10_000, new SlowHandler(0) {
            @Override
            public boolean handleEnvelopes(final List<Envelope<String>> envelopes) {
                received.addAll(envelopes);
                return true;
            }
        });
        try {
            doReturn(Map.of(QUEUE, manager.getStoredQueue(QUEUE).orElseThrow()))
                    .when(serviceOf(manager)).getQueues(true);
            manager.refreshQueues();
            Awaitility.await().atMost(Duration.ofSeconds(20)).until(() -> !received.isEmpty());
            return received;
        } finally {
            manager.stop();
        }
    }

    private IgnisMQManager manager(final long drainTimeoutMs, final MessageHandler<String> handler) throws Exception {
        final StorageClient<com.aerospike.client.IAerospikeClient> storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);
        final IgnisMQManager manager = new IgnisMQManager(CLIENT_ID, createBaseStorage(), new ObjectMapper(),
                new SimpleMeterRegistry(), storageClient, mock(CuratorFramework.class), FARM_ID,
                IgnisMQSettings.builder().drainTimeoutMs(drainTimeoutMs).build());
        final AerospikeQueueService service = spy(createQueueService());
        final Field field = IgnisMQManager.class.getDeclaredField("queueService");
        field.setAccessible(true);
        field.set(manager, service);
        doReturn(Collections.emptyMap()).when(service).getQueues(anyBoolean());
        final Map<String, Map.Entry<Class, MessageHandler>> handlers = new HashMap<>();
        handlers.put("h", new AbstractMap.SimpleEntry<>(String.class, handler));
        manager.initialiseMessageHandlers(handlers);
        return manager;
    }

    private static AerospikeQueueService serviceOf(final IgnisMQManager manager) throws Exception {
        final Field field = IgnisMQManager.class.getDeclaredField("queueService");
        field.setAccessible(true);
        return (AerospikeQueueService) field.get(manager);
    }

    private static class SlowHandler implements MessageHandler<String> {
        private final long sleepMillis;
        private final CountDownLatch started = new CountDownLatch(1);
        private final List<String> finished = new CopyOnWriteArrayList<>();

        SlowHandler(final long sleepMillis) {
            this.sleepMillis = sleepMillis;
        }

        @Override
        public Set<Class<?>> getIgnorableExceptions() {
            return Set.of();
        }

        @Override
        public boolean handle(final String message) throws InterruptedException {
            return handle(List.of(message));
        }

        @Override
        public boolean handle(final List<String> messages) throws InterruptedException {
            started.countDown();
            Thread.sleep(sleepMillis);
            finished.addAll(messages);
            return true;
        }
    }
}
