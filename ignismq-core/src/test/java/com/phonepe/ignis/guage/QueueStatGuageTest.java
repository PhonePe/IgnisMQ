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

package com.phonepe.ignis.guage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.ignis.IQueue;
import com.phonepe.ignis.IgnisMQManager;
import com.phonepe.ignis.MagazineQueue;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.util.AerospikeTestBase;
import com.phonepe.ignis.util.RequestFactory;
import com.phonepe.ignis.util.TestMessageHandler;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.curator.framework.CuratorFramework;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.AbstractMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QueueStatGuageTest extends AerospikeTestBase {

    private AerospikeQueueService queueService;
    private IgnisMQManager ignisMQManager;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() throws Exception {
        StorageClient storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(aerospikeClient);

        meterRegistry = new SimpleMeterRegistry();
        ignisMQManager = new IgnisMQManager(
                CLIENT_ID, createBaseStorage(), new ObjectMapper(), meterRegistry,
                storageClient, mock(CuratorFramework.class), FARM_ID, null);
        queueService = spy(createQueueService());

        Field f = IgnisMQManager.class.getDeclaredField("queueService");
        f.setAccessible(true);
        f.set(ignisMQManager, queueService);
        doReturn(Collections.emptyMap()).when(queueService).getQueues(anyBoolean());
    }

    @AfterEach
    void stopManager() {
        if (ignisMQManager != null) {
            ignisMQManager.stop();
            ignisMQManager = null;
        }
    }

    @Test
    void testLoadValueEmpty() {
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put("handler", new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);

        QueueStatGuage guage = new QueueStatGuage(ignisMQManager::getAllQueues, Map::of);
        doReturn(Collections.emptyMap()).when(queueService).getQueues(true);

        var result = guage.get();
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testLoadValueWithQueues() throws Exception {
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put("handler", new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);

        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_1", "handler"));

        Map<String, QueueEntity> dbQueues = new HashMap<>();
        dbQueues.put("QUEUE_1", QueueEntity.builder().active(true).build());
        doReturn(dbQueues).when(queueService).getQueues(true);

        QueueStatGuage guage = new QueueStatGuage(ignisMQManager::getAllQueues, Map::of);
        var result = guage.get();
        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals("QUEUE_1", result.get(0).getName());
    }

    @Test
    void testAFailureIsThrownNotReportedAsEmpty() {
        final QueueStatGuage guage = new QueueStatGuage(() -> {
            throw new RuntimeException("error");
        }, Map::of);

        assertThrows(RuntimeException.class, guage::get);
    }

    /** A blip on one queue must not wipe the depth of the others. */
    @Test
    void testOneUnreadableQueueIsLeftOutAndTheRestReported() throws Exception {
        final MagazineQueue<?> broken = brokenQueue("QUEUE_BROKEN");
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_OK", "handler"));
        final Map<String, IQueue<?>> held = Map.of("QUEUE_BROKEN", broken,
                "QUEUE_OK", ignisMQManager.getQueue("QUEUE_OK"));

        final var stats = new QueueStatGuage(() -> held, Map::of).get();

        assertEquals(1, stats.size());
        assertEquals("QUEUE_OK", stats.get(0).getName());
    }

    @Test
    void testNoReadableQueueThrowsSoThePreviousSnapshotIsKept() throws Exception {
        final MagazineQueue<?> broken = brokenQueue("QUEUE_BROKEN");

        final QueueStatGuage guage = new QueueStatGuage(() -> Map.of("QUEUE_BROKEN", broken), Map::of);
        assertThrows(IllegalStateException.class, guage::get);
    }

    private MagazineQueue<?> brokenQueue(final String name) throws Exception {
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put("handler", new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);
        ignisMQManager.createQueue(RequestFactory.createQueueRequest(name, "handler"));
        final MagazineQueue<?> broken = spy((MagazineQueue<?>) ignisMQManager.getQueue(name));
        doThrow(new IllegalStateException("aerospike blip")).when(broken).getMetaDataWithLag();
        return broken;
    }

    /** IGN-4: depth comes from the queues held here, not from a registry (secondary-index) query. */
    @Test
    void testNoRegistryQuery() throws Exception {
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put("handler", new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);
        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_HELD", "handler"));
        clearInvocations(queueService);

        assertEquals(1, new QueueStatGuage(ignisMQManager::getAllQueues, Map::of).get().size());
        verify(queueService, never()).getQueues(anyBoolean());
    }

    @Test
    void testRefreshIssuesOneMetadataBatchReadPerStore() throws Exception {
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put("handler", new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);

        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_READS", "handler"));
        Map<String, QueueEntity> dbQueues = new HashMap<>();
        dbQueues.put("QUEUE_READS", QueueEntity.builder().active(true).build());
        doReturn(dbQueues).when(queueService).getQueues(true);

        QueueStatGuage guage = new QueueStatGuage(ignisMQManager::getAllQueues, Map::of);
        guage.get(); // warm active-shard discovery so it does not pollute the measured refresh

        final double before = metadataBatchReads();
        assertEquals(1, guage.get().size());
        // main, sideline and dead stores; lag reuses these reads.
        assertEquals(3.0, metadataBatchReads() - before, 0.0);
    }

    @Test
    void testUnconsumedIsDerivedFromTheSameSnapshot() throws Exception {
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put("handler", new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);

        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_UNCONSUMED", "handler"));
        ignisMQManager.<String>getQueue("QUEUE_UNCONSUMED").publish("one");
        ignisMQManager.<String>getQueue("QUEUE_UNCONSUMED").publish("two");

        Map<String, QueueEntity> dbQueues = new HashMap<>();
        dbQueues.put("QUEUE_UNCONSUMED", QueueEntity.builder().active(true).build());
        doReturn(dbQueues).when(queueService).getQueues(true);

        var stat = new QueueStatGuage(ignisMQManager::getAllQueues, Map::of).get().get(0);
        assertEquals(2L, stat.getPublished());
        assertEquals(2L, stat.getUnConsumed());
        assertEquals(stat.getPublished() - stat.getConsumed(), stat.getUnConsumed());
    }

    /**
     * The gauge reports the queues held by this process, which the watcher keeps to the active
     * ones, so a record it emits is active by construction. The flag was nevertheless left unwritten, which
     * made it read false on every queue the bundle published.
     */
    @Test
    void testAReportedQueueIsMarkedActive() throws Exception {
        Map<String, Map.Entry<Class, MessageHandler>> messageHandlerMap = new HashMap<>();
        messageHandlerMap.put("handler", new AbstractMap.SimpleEntry<>(String.class, new TestMessageHandler()));
        ignisMQManager.initialiseMessageHandlers(messageHandlerMap);

        ignisMQManager.createQueue(RequestFactory.createQueueRequest("QUEUE_ACTIVE_FLAG", "handler"));

        Map<String, QueueEntity> dbQueues = new HashMap<>();
        dbQueues.put("QUEUE_ACTIVE_FLAG", QueueEntity.builder().active(true).build());
        doReturn(dbQueues).when(queueService).getQueues(true);

        var stat = new QueueStatGuage(ignisMQManager::getAllQueues, Map::of).get().get(0);
        assertTrue(stat.isActive(), "a queue the gauge reports on is active by construction");
    }

    private double metadataBatchReads() {
        return meterRegistry.find("magazine.aerospike.calls")
                .tag("operation", "batch_read_metadata")
                .counters().stream().mapToDouble(io.micrometer.core.instrument.Counter::count).sum();
    }
}
