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
import com.phonepe.ignis.common.Dedupe;
import com.phonepe.ignis.common.Message;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.request.CreateQueueRequest;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.util.AerospikeTestBase;
import com.phonepe.magazine.Magazine;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** A queue that dedupes stores each message id once within its window. */
class QueuePublishDedupeTest extends AerospikeTestBase {

    private static final String QUEUE = "DEDUPE_Q";

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private IgnisMQManager manager;
    private AerospikeQueueService service;

    @BeforeEach
    void setUp() throws Exception {
        final StorageClient<com.aerospike.client.IAerospikeClient> storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);
        manager = new IgnisMQManager(CLIENT_ID, createBaseStorage(), new ObjectMapper(), registry,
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
                .dedupe(Dedupe.builder().build()).build());
    }

    @AfterEach
    void tearDown() {
        manager.stop();
    }

    @Test
    void aRepublishedIdIsAcceptedButStoredOnce() throws Exception {
        final IQueue<String> queue = manager.getQueue(QUEUE);

        assertTrue(queue.publish(Message.<String>builder().id("order-1").payload("first").build()));
        assertTrue(queue.publish(Message.<String>builder().id("order-1").payload("retry").build()));
        assertTrue(queue.publish(Message.<String>builder().id("order-2").payload("second").build()));

        assertEquals(2, queue.getPendingMessageCount());
        assertEquals(1.0, registry.counter(IgnisMetrics.PUBLISH_DUPLICATE, IgnisMetrics.TAG_QUEUE, QUEUE).count());
    }

    @Test
    void aPublishThatFailsToStoreLeavesItsIdFreeForTheRetry() throws Exception {
        final IQueue<String> queue = manager.getQueue(QUEUE);
        final Field field = MagazineQueue.class.getDeclaredField("magazine");
        field.setAccessible(true);
        final Magazine<String> real = (Magazine<String>) field.get(queue);
        final Magazine<String> failing = mock(Magazine.class);
        when(failing.load(anyString(), any())).thenThrow(new IllegalStateException("storage down"));
        field.set(queue, failing);

        assertThrows(IllegalStateException.class,
                () -> queue.publish(Message.<String>builder().id("order-1").payload("first").build()));

        field.set(queue, real);
        assertTrue(queue.publish(Message.<String>builder().id("order-1").payload("retry").build()));
        assertEquals(1, queue.getPendingMessageCount());
    }

    @Test
    void aPublishWithoutAnIdIsRefused() {
        final IQueue<String> queue = manager.getQueue(QUEUE);

        assertEquals(ErrorCode.INVALID_REQUEST,
                assertThrows(IgnisMQException.class, () -> queue.publish("no id")).getErrorCode());
    }
}
