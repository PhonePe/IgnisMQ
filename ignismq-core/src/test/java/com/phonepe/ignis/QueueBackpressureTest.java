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
import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.guage.QueueStatGuage;
import com.phonepe.ignis.metric.QueueDepthMetrics;
import com.phonepe.ignis.request.CreateQueueRequest;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.util.AerospikeTestBase;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.curator.framework.CuratorFramework;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Publish is refused from the shared depth snapshot, and a limit changed in the registry takes
 * effect with the next snapshot.
 */
class QueueBackpressureTest extends AerospikeTestBase {

    private static final String QUEUE = "BP_Q";

    private IgnisMQManager manager;
    private AerospikeQueueService service;

    @BeforeEach
    void setUp() throws Exception {
        final StorageClient<com.aerospike.client.IAerospikeClient> storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);
        manager = new IgnisMQManager(CLIENT_ID, createBaseStorage(), new ObjectMapper(), new SimpleMeterRegistry(),
                storageClient, mock(CuratorFramework.class), FARM_ID, null);
        service = createQueueService();
        final Field field = IgnisMQManager.class.getDeclaredField("queueService");
        field.setAccessible(true);
        field.set(manager, service);
        manager.initialiseMessageHandlers(Map.of("h", new AbstractMap.SimpleEntry<>(String.class,
                new MessageHandler<String>() {
                    @Override
                    public Set<Class<?>> getIgnorableExceptions() {
                        return Set.of();
                    }

                    @Override
                    public boolean handle(final String message) {
                        return true;
                    }

                    @Override
                    public boolean handle(final List<String> messages) {
                        return true;
                    }
                })));
        manager.createQueue(CreateQueueRequest.builder().name(QUEUE).concurrency(0).messageHandlerType("h")
                .backpressure(Backpressure.builder().maxDepth(2).build()).build());
    }

    @AfterEach
    void tearDown() {
        manager.stop();
    }

    @Test
    void aFullQueueRefusesPublishUntilItsLimitIsRemoved() throws Exception {
        final IQueue<String> queue = manager.getQueue(QUEUE);
        queue.publish("one");
        queue.publish("two");
        assertDoesNotThrow(() -> queue.publish("three"), "a stale snapshot does not refuse");

        snapshot();
        final IgnisMQException e = assertThrows(IgnisMQException.class, () -> queue.publish("four"));
        assertEquals(ErrorCode.QUEUE_FULL, e.getErrorCode());
        assertEquals(3, queue.getPendingMessageCount(), "a refused message is not stored");

        manager.updateBackpressure(QUEUE, null);
        snapshot();
        assertDoesNotThrow(() -> queue.publish("five"));
    }

    @Test
    void anInvalidLimitOrAnUnknownQueueIsRefused() {
        assertEquals(ErrorCode.INVALID_REQUEST, assertThrows(IgnisMQException.class,
                () -> manager.updateBackpressure(QUEUE, Backpressure.builder().warnAtPct(100).build())).getErrorCode());
        assertEquals(ErrorCode.QUEUE_NOT_FOUND, assertThrows(IgnisMQException.class,
                () -> manager.updateBackpressure("NOPE", Backpressure.builder().build())).getErrorCode());
    }

    /** What the leader's publish tick and every instance's read tick do. */
    private void snapshot() throws Exception {
        service.storeQueueStats(new QueueStatGuage(manager::getAllQueues, () -> service.getQueues(true)).get(), 60);
        final Field field = IgnisMQManager.class.getDeclaredField("queueDepthMetrics");
        field.setAccessible(true);
        ((QueueDepthMetrics) field.get(manager)).refresh();
    }
}
