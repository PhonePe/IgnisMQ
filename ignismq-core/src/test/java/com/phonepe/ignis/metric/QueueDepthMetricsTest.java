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

package com.phonepe.ignis.metric;

import com.phonepe.ignis.config.QueueDepthMetricsConfig;
import com.phonepe.ignis.utils.Constants;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class QueueDepthMetricsTest {

    private static final QueueDepthMetricsConfig CONFIG = QueueDepthMetricsConfig.builder().build();
    private static final QueueStat Q1 = QueueStat.builder().name("Q1").active(true)
            .published(10).consumed(4).unConsumed(6).build();

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AtomicBoolean leader = new AtomicBoolean(true);
    private final AtomicInteger computes = new AtomicInteger();
    private final AtomicInteger reads = new AtomicInteger();
    private final AtomicReference<List<QueueStat>> stored = new AtomicReference<>(List.of());

    /** Stands in for the shared storage record. */
    private final QueueStatsStore store = new QueueStatsStore() {
        @Override
        public void storeQueueStats(final List<QueueStat> stats, final int ttlSeconds) {
            stored.set(stats);
        }

        @Override
        public List<QueueStat> getQueueStats() {
            reads.incrementAndGet();
            return stored.get();
        }
    };

    private QueueDepthMetrics depth(final IgnisMetrics metrics) {
        return new QueueDepthMetrics(metrics, () -> {
            computes.incrementAndGet();
            return List.of(Q1);
        }, store, leader::get, CONFIG);
    }

    /** A snapshot that can no longer be read must not keep refusing publishes. */
    @Test
    void aStatIsServedOnlyWhileReadsSucceed() throws Exception {
        final QueueDepthMetrics depth = depth(new IgnisMetrics(registry));
        stored.set(List.of(Q1));
        assertNull(depth.stat("Q1"), "nothing read yet");

        depth.refresh();
        assertEquals(Q1, depth.stat("Q1"));

        final Field readAt = QueueDepthMetrics.class.getDeclaredField("readAt");
        readAt.setAccessible(true);
        ((AtomicLong) readAt.get(depth)).set(System.currentTimeMillis()
                - CONFIG.getReadIntervalMs() * Constants.QUEUE_DEPTH_TTL_FACTOR - 1);
        assertNull(depth.stat("Q1"));
    }

    @Test
    void onlyTheLeaderComputesAndPublishes() {
        final QueueDepthMetrics depth = depth(new IgnisMetrics(registry));
        leader.set(false);
        depth.publish();
        assertEquals(0, computes.get());
        assertTrue(stored.get().isEmpty());

        leader.set(true);
        depth.publish();
        assertEquals(1, computes.get());
        assertEquals(List.of(Q1), stored.get());
    }

    @Test
    void everyInstanceServesTheSharedSnapshotButOnlyTheLeaderExportsGauges() {
        stored.set(List.of(Q1));
        leader.set(false);
        final QueueDepthMetrics follower = depth(new IgnisMetrics(registry));
        follower.refresh();

        assertEquals(List.of(Q1), follower.snapshot());
        assertNull(registry.find(IgnisMetrics.QUEUE_DEPTH).gauge(), "a follower exports no depth gauges");
        assertEquals(0, computes.get(), "a follower never reads queue metadata");
    }

    @Test
    void gaugePullsNeverReachStorage() {
        stored.set(List.of(Q1));
        final QueueDepthMetrics depth = depth(new IgnisMetrics(registry));
        depth.refresh();

        for (int i = 0; i < 10; i++) {
            assertEquals(6.0, gauge(IgnisMetrics.QUEUE_DEPTH, "Q1"));
            assertEquals(10.0, gauge(IgnisMetrics.QUEUE_PUBLISHED, "Q1"));
        }
        assertEquals(1, reads.get());
    }

    @Test
    void losingLeadershipRemovesTheGauges() {
        stored.set(List.of(Q1));
        final QueueDepthMetrics depth = depth(new IgnisMetrics(registry));
        depth.refresh();
        assertNotNull(registry.find(IgnisMetrics.QUEUE_DEPTH).gauge());

        leader.set(false);
        depth.refresh();
        assertNull(registry.find(IgnisMetrics.QUEUE_DEPTH).gauge());
    }

    /** A new leader takes over publishing and gauges at its next run; the old one stops at its next. */
    @Test
    void leadershipMovesBetweenInstances() {
        final AtomicBoolean other = new AtomicBoolean(false);
        final IgnisMetrics metrics = new IgnisMetrics(registry);
        final QueueDepthMetrics a = depth(metrics);
        final QueueDepthMetrics b = new QueueDepthMetrics(new IgnisMetrics(new SimpleMeterRegistry()),
                () -> List.of(Q1), store, other::get, CONFIG);

        a.publish();
        leader.set(false);
        other.set(true);
        stored.set(List.of());
        a.publish();
        assertTrue(stored.get().isEmpty(), "a former leader no longer publishes");
        b.publish();
        assertEquals(List.of(Q1), stored.get());

        a.refresh();
        assertNull(registry.find(IgnisMetrics.QUEUE_DEPTH).gauge(), "a former leader drops its gauges");
        assertEquals(List.of(Q1), a.snapshot(), "but still serves the snapshot");
    }

    /** Deactivated on the leader: its gauges must not come back from the not-yet-republished snapshot. */
    @Test
    void aDeregisteredQueueIsNotReGaugedFromTheSnapshot() {
        stored.set(List.of(Q1));
        final QueueDepthMetrics depth = depth(new IgnisMetrics(registry));
        depth.refresh();

        depth.deregister("Q1");
        depth.refresh();
        assertNull(registry.find(IgnisMetrics.QUEUE_DEPTH).tags(IgnisMetrics.TAG_QUEUE, "Q1").gauge());

        stored.set(List.of());
        depth.refresh();
        stored.set(List.of(Q1));
        depth.refresh();
        assertNotNull(registry.find(IgnisMetrics.QUEUE_DEPTH).tags(IgnisMetrics.TAG_QUEUE, "Q1").gauge(),
                "once republished without it, a same-named queue is gauged again");
    }

    @Test
    void aFailedComputeNeverPublishesAnEmptySnapshot() {
        stored.set(List.of(Q1));
        new QueueDepthMetrics(new IgnisMetrics(registry), () -> {
            throw new IllegalStateException("no queue readable");
        }, store, leader::get, CONFIG).publish();

        assertEquals(List.of(Q1), stored.get());
    }

    @Test
    void aQueueGoneFromTheSnapshotStopsReporting() {
        stored.set(List.of(Q1));
        final QueueDepthMetrics depth = depth(new IgnisMetrics(registry));
        depth.refresh();

        stored.set(List.of());
        depth.refresh();
        assertNull(registry.find(IgnisMetrics.QUEUE_DEPTH).tags(IgnisMetrics.TAG_QUEUE, "Q1").gauge());
    }

    /** The consumer count is registered by the queue; only deactivation knows the queue has gone. */
    @Test
    void deregisterRemovesDepthAndConsumerGauges() {
        final IgnisMetrics metrics = new IgnisMetrics(registry);
        stored.set(List.of(Q1));
        final QueueDepthMetrics depth = depth(metrics);
        depth.refresh();
        new QueueMeters(metrics, "Q1").gaugeConsumers(new AtomicInteger(4), AtomicInteger::doubleValue);

        depth.deregister("Q1");

        assertNull(registry.find(IgnisMetrics.QUEUE_DEPTH).tags(IgnisMetrics.TAG_QUEUE, "Q1").gauge());
        assertNull(registry.find(IgnisMetrics.QUEUE_CONSUMERS).tags(IgnisMetrics.TAG_QUEUE, "Q1").gauge());
    }

    @Test
    void storageFailuresKeepThePreviousSnapshotAndNeverThrow() {
        final AtomicBoolean down = new AtomicBoolean();
        final QueueStatsStore flaky = new QueueStatsStore() {
            @Override
            public void storeQueueStats(final List<QueueStat> stats, final int ttlSeconds) {
                throw new IllegalStateException("aerospike is down");
            }

            @Override
            public List<QueueStat> getQueueStats() {
                if (down.get()) {
                    throw new IllegalStateException("aerospike is down");
                }
                return List.of(Q1);
            }
        };
        final QueueDepthMetrics depth = new QueueDepthMetrics(new IgnisMetrics(registry), () -> List.of(Q1),
                flaky, leader::get, CONFIG);
        depth.refresh();
        down.set(true);

        assertDoesNotThrow(depth::publish);
        assertDoesNotThrow(depth::refresh);
        assertEquals(List.of(Q1), depth.snapshot());
    }

    @Test
    void metricsOffStillServesTheSnapshotButRegistersNoGauges() {
        stored.set(List.of(Q1));
        final QueueDepthMetrics depth = depth(new IgnisMetrics(registry, false));
        depth.refresh();

        assertEquals(List.of(Q1), depth.snapshot());
        assertTrue(registry.getMeters().isEmpty());
    }

    @Test
    void intervalsCannotBeTunedDownToNothing() {
        final IgnisMetrics metrics = new IgnisMetrics(registry);
        final QueueDepthMetricsConfig noPublish = QueueDepthMetricsConfig.builder().publishIntervalMs(0).build();
        final QueueDepthMetricsConfig noRead = QueueDepthMetricsConfig.builder().readIntervalMs(0).build();
        assertThrows(IllegalArgumentException.class,
                () -> new QueueDepthMetrics(metrics, List::of, store, leader::get, noPublish));
        assertThrows(IllegalArgumentException.class,
                () -> new QueueDepthMetrics(metrics, List::of, store, leader::get, noRead));
    }

    private double gauge(final String name, final String queue) {
        final Gauge gauge = registry.find(name).tags(IgnisMetrics.TAG_QUEUE, queue).gauge();
        assertNotNull(gauge, name + " should be registered for " + queue);
        return gauge.value();
    }
}
