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
import io.micrometer.core.instrument.Tags;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.function.ToDoubleFunction;

/**
 * Queue depth, computed once for the cluster.
 * <p>
 * The leader reads every queue's metadata on {@code publishIntervalMs} and writes one shared
 * snapshot; every instance reads that single record on {@code readIntervalMs}. Both run on the
 * caller's scheduler, never on a metrics reporter thread. Per-queue gauges are exported by the
 * leader only, so a dashboard sees each queue once rather than once per instance.
 */
@Slf4j
public final class QueueDepthMetrics {
    private static final List<String> GAUGES = List.of(IgnisMetrics.QUEUE_DEPTH, IgnisMetrics.QUEUE_PUBLISHED,
            IgnisMetrics.QUEUE_CONSUMED, IgnisMetrics.QUEUE_SIDELINED, IgnisMetrics.QUEUE_SHOVELLED,
            IgnisMetrics.QUEUE_DEAD, IgnisMetrics.QUEUE_LAG, IgnisMetrics.QUEUE_SIDELINED_LAG,
            IgnisMetrics.QUEUE_DEAD_LAG, IgnisMetrics.QUEUE_EXPIRY_HEADROOM, IgnisMetrics.QUEUE_MAX_DEPTH);

    private final IgnisMetrics metrics;
    private final Supplier<List<QueueStat>> compute;
    private final QueueStatsStore store;
    private final int ttlSeconds;
    private final BooleanSupplier leader;
    @Getter
    private final QueueDepthMetricsConfig config;
    private final Set<String> gauged = ConcurrentHashMap.newKeySet();
    /** Deactivated here but still in the snapshot until the next publish; never re-gauged. */
    private final Set<String> retired = ConcurrentHashMap.newKeySet();
    private final AtomicReference<Map<String, QueueStat>> snapshot = new AtomicReference<>(Map.of());
    /** When the snapshot was last read successfully; 0 before the first read. */
    private final AtomicLong readAt = new AtomicLong();

    /**
     * @param compute reads the depth of every queue held here; called on the leader only.
     * @param leader  whether this instance currently leads; checked on every run.
     */
    public QueueDepthMetrics(final IgnisMetrics metrics,
                             final Supplier<List<QueueStat>> compute,
                             final QueueStatsStore store,
                             final BooleanSupplier leader,
                             final QueueDepthMetricsConfig config) {
        if (config.getPublishIntervalMs() < Constants.MIN_QUEUE_DEPTH_PUBLISH_IN_MS
                || config.getReadIntervalMs() < Constants.MIN_QUEUE_DEPTH_READ_IN_MS) {
            throw new IllegalArgumentException("queueDepthMetrics intervals below the minimum: publish >= "
                    + Constants.MIN_QUEUE_DEPTH_PUBLISH_IN_MS + " ms, read >= "
                    + Constants.MIN_QUEUE_DEPTH_READ_IN_MS + " ms");
        }
        this.metrics = metrics;
        this.compute = compute;
        this.store = store;
        this.ttlSeconds = (int) (config.getPublishIntervalMs() * Constants.QUEUE_DEPTH_TTL_FACTOR / 1000);
        this.leader = leader;
        this.config = config;
    }

    /** The last shared snapshot read by this instance. */
    public List<QueueStat> snapshot() {
        return List.copyOf(snapshot.get().values());
    }

    /**
     * One queue from the last shared snapshot; null when it is not in it, or when reads have been
     * failing for {@link Constants#QUEUE_DEPTH_TTL_FACTOR} read intervals, so a stale FULL cannot
     * refuse publishes forever. Reads no storage.
     */
    public QueueStat stat(final String queueName) {
        final long staleAfter = config.getReadIntervalMs() * Constants.QUEUE_DEPTH_TTL_FACTOR;
        return System.currentTimeMillis() - readAt.get() > staleAfter ? null : snapshot.get().get(queueName);
    }

    /** Leader only: computes every queue's depth and writes the shared snapshot. */
    public void publish() {
        if (!leader.getAsBoolean()) {
            return;
        }
        try {
            store.storeQueueStats(compute.get(), ttlSeconds);
        } catch (Exception e) {
            log.warn("Could not publish queue depth; instances keep the previous snapshot", e);
        }
    }

    /** Every instance: reloads the shared snapshot and syncs the leader's gauges with it. */
    public void refresh() {
        try {
            final Map<String, QueueStat> loaded = new HashMap<>();
            store.getQueueStats().forEach(stat -> loaded.put(stat.getName(), stat));
            snapshot.set(Map.copyOf(loaded));
            readAt.set(System.currentTimeMillis());
        } catch (Exception e) {
            log.warn("Could not read queue depth; serving the previous snapshot", e);
        }
        syncGauges();
    }

    /**
     * Removes a deactivated queue's gauges, its consumer count included (registered by the queue,
     * but only deactivation knows it has gone).
     */
    public void deregister(final String queueName) {
        retired.add(queueName);
        gauged.remove(queueName);
        final Tags tags = Tags.of(IgnisMetrics.TAG_QUEUE, queueName);
        GAUGES.forEach(name -> metrics.remove(name, tags));
        metrics.remove(IgnisMetrics.QUEUE_CONSUMERS, tags);
    }

    private void syncGauges() {
        final Set<String> published = snapshot.get().keySet();
        retired.retainAll(published);
        final Set<String> wanted = new HashSet<>(metrics.isEnabled() && leader.getAsBoolean() ? published : Set.of());
        wanted.removeAll(retired);
        new HashSet<>(gauged).stream().filter(name -> !wanted.contains(name)).forEach(this::removeGauges);
        wanted.stream().filter(gauged::add).forEach(this::registerGauges);
    }

    private void registerGauges(final String queueName) {
        final Tags tags = Tags.of(IgnisMetrics.TAG_QUEUE, queueName);
        gauge(IgnisMetrics.QUEUE_DEPTH, tags, queueName, QueueStat::getUnConsumed);
        gauge(IgnisMetrics.QUEUE_PUBLISHED, tags, queueName, QueueStat::getPublished);
        gauge(IgnisMetrics.QUEUE_CONSUMED, tags, queueName, QueueStat::getConsumed);
        gauge(IgnisMetrics.QUEUE_SIDELINED, tags, queueName, QueueStat::getSidelined);
        gauge(IgnisMetrics.QUEUE_SHOVELLED, tags, queueName, QueueStat::getShovelled);
        gauge(IgnisMetrics.QUEUE_DEAD, tags, queueName, QueueStat::getDead);
        gauge(IgnisMetrics.QUEUE_LAG, tags, queueName, stat -> unknownAsNaN(stat.getLag()));
        gauge(IgnisMetrics.QUEUE_SIDELINED_LAG, tags, queueName, stat -> unknownAsNaN(stat.getSidelinedLag()));
        gauge(IgnisMetrics.QUEUE_DEAD_LAG, tags, queueName, stat -> unknownAsNaN(stat.getDeadLag()));
        gauge(IgnisMetrics.QUEUE_EXPIRY_HEADROOM, tags, queueName,
                stat -> unknownAsNaN(stat.getExpiryHeadroom()));
        gauge(IgnisMetrics.QUEUE_MAX_DEPTH, tags, queueName, stat -> Objects.isNull(stat.getBackpressure())
                ? Double.NaN : stat.getBackpressure().getMaxDepth());
    }

    private void removeGauges(final String queueName) {
        gauged.remove(queueName);
        final Tags tags = Tags.of(IgnisMetrics.TAG_QUEUE, queueName);
        GAUGES.forEach(name -> metrics.remove(name, tags));
    }

    /** NaN is dropped by registries, so an empty store reports no lag rather than zero. */
    private static double unknownAsNaN(final Long seconds) {
        return Objects.isNull(seconds) ? Double.NaN : seconds;
    }

    private void gauge(final String name, final Tags tags, final String queueName,
                       final ToDoubleFunction<QueueStat> value) {
        metrics.gauge(name, tags, this, self -> {
            final QueueStat stat = self.snapshot.get().get(queueName);
            return Objects.isNull(stat) ? 0.0 : value.applyAsDouble(stat);
        });
    }
}
