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

package com.phonepe.ignis.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.phonepe.ignis.IQueue;
import com.phonepe.ignis.IgnisMQManager;
import com.phonepe.ignis.IgnisMQSettings;
import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.QueueLag;
import com.phonepe.ignis.common.QueueMetaData;
import com.phonepe.ignis.common.ShardDepth;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.metric.QueueStat;
import com.phonepe.ignis.refresh.RefreshableQueue;
import com.phonepe.ignis.request.ShovelConfig;
import com.phonepe.ignis.response.ActionResult;
import com.phonepe.ignis.response.InstanceMetrics;
import com.phonepe.ignis.response.InstanceQueue;
import com.phonepe.ignis.response.InstanceView;
import com.phonepe.ignis.response.MeterSample;
import com.phonepe.ignis.response.QueueDepth;
import com.phonepe.ignis.response.QueueDetail;
import com.phonepe.ignis.response.QueueMessages;
import com.phonepe.ignis.response.QueueSummary;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.Utils;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;

import javax.ws.rs.BadRequestException;
import javax.ws.rs.ClientErrorException;
import javax.ws.rs.InternalServerErrorException;
import javax.ws.rs.NotFoundException;
import javax.ws.rs.core.Response;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * The two views, kept apart on purpose.
 * <p>
 * Cluster state comes from storage and is true wherever it is read. Instance state comes from this
 * process's own registry and is true of nothing else. Every method below belongs to exactly one of
 * the two, and the response types say which.
 */
public final class IgnisMQService {
    public static final String MAIN_STORE = "main";
    public static final String SIDELINE_STORE = "sideline";
    public static final String DEAD_STORE = "dead";
    private static final int MAX_PEEK = 100;
    private static final String SCOPE_CLUSTER = "cluster";
    private static final String SCOPE_INSTANCE = "instance";

    private final IgnisMQManager manager;
    private final String clientId;
    private final String farmId;
    private final IgnisMQSettings settings;
    private final MeterRegistry meterRegistry;
    private final LoadingCache<Boolean, Map<String, QueueEntity>> inventoryCache;
    private final LoadingCache<String, QueueDepth> depthCache;

    public IgnisMQService(final IgnisMQManager manager,
                          final String clientId,
                          final String farmId,
                          final IgnisMQSettings settings,
                          final MeterRegistry meterRegistry,
                          final int cacheSeconds) {
        this.manager = manager;
        this.clientId = clientId;
        this.farmId = farmId;
        this.settings = settings;
        this.meterRegistry = meterRegistry;
        if (cacheSeconds > 0) {
            final Duration window = Duration.ofSeconds(cacheSeconds);
            this.inventoryCache = Caffeine.newBuilder().expireAfterWrite(window).build(manager::getStoredQueues);
            this.depthCache = Caffeine.newBuilder().expireAfterWrite(window).build(this::readDepth);
        } else {
            this.inventoryCache = null;
            this.depthCache = null;
        }
    }

    public List<QueueSummary> queues() {
        final Map<String, IQueue<?>> held = manager.getAllQueues();
        final List<QueueSummary> summaries = new ArrayList<>();
        storedQueues(true).forEach((name, entity) -> summaries.add(toSummary(name, entity, held.containsKey(name))));
        storedQueues(false).forEach((name, entity) -> summaries.add(toSummary(name, entity, held.containsKey(name))));
        summaries.sort(Comparator.comparing(QueueSummary::name));
        return summaries;
    }

    public QueueDetail queue(final String name) {
        final QueueEntity entity = manager.getStoredQueue(name)
                .orElseThrow(() -> new NotFoundException("No such queue: " + name));
        final IQueue<?> queue = manager.getAllQueues().get(name);
        final QueueSummary summary = toSummary(name, entity, Objects.nonNull(queue));
        if (Objects.isNull(queue)) {
            return new QueueDetail(summary, null, null, null);
        }
        return new QueueDetail(summary, depth(name), queue.getShardDepths(), instanceQueue(name, queue));
    }

    public List<ShardDepth> shards(final String name) {
        return localQueue(name).getShardDepths();
    }

    public InstanceView instance() {
        final List<InstanceQueue> queues = new ArrayList<>();
        manager.getAllQueues().forEach((name, queue) -> queues.add(instanceQueue(name, queue)));
        queues.sort(Comparator.comparing(InstanceQueue::name));
        return new InstanceView(clientId, farmId, settings.getWorkerThreads(), settings.isMetricsEnabled(), queues,
                settings);
    }

    public InstanceMetrics metrics() {
        return metrics(null, false);
    }

    /**
     * Meters of this process, optionally narrowed. {@code meterCount} counts every ignisMQ and Magazine meter, unfiltered.
     *
     * @param queue       only this queue's meters, including both its magazines'.
     * @param processOnly only meters tied to no queue.
     */
    public InstanceMetrics metrics(final String queue, final boolean processOnly) {
        final List<Meter> ours = meterRegistry.getMeters().stream()
                .filter(IgnisMQService::isOurs)
                .toList();
        final Predicate<Meter> scope;
        if (Objects.nonNull(queue)) {
            final String sideline = Utils.getSidelineQueueName(queue);
            scope = meter -> {
                final String magazine = meter.getId().getTag(IgnisMetrics.TAG_MAGAZINE);
                return queue.equals(meter.getId().getTag(IgnisMetrics.TAG_QUEUE))
                        || queue.equals(magazine) || sideline.equals(magazine);
            };
        } else if (processOnly) {
            // Collapsed magazine=main/sideline meters belong to the process.
            scope = meter -> {
                final String magazine = meter.getId().getTag(IgnisMetrics.TAG_MAGAZINE);
                return Objects.isNull(meter.getId().getTag(IgnisMetrics.TAG_QUEUE))
                        && (Objects.isNull(magazine) || IgnisMetrics.MAIN.equals(magazine)
                        || IgnisMetrics.SIDELINE_MAGAZINE.equals(magazine));
            };
        } else {
            scope = meter -> true;
        }
        final List<MeterSample> samples = ours.stream()
                .filter(scope)
                .map(IgnisMQService::toSample)
                .sorted(Comparator.comparing(MeterSample::name).thenComparing(sample -> sample.tags().toString()))
                .toList();
        return new InstanceMetrics(clientId, farmId, settings.isMetricsEnabled(), ours.size(), samples);
    }

    public ActionResult shovel(final String name, final int concurrency) {
        if (concurrency < 1) {
            throw new BadRequestException("concurrency must be at least 1");
        }
        localQueue(name).shovelSidelinedMessages(concurrency);
        return new ActionResult(name, "shovel", SCOPE_INSTANCE,
                "Started a one-shot shovel with " + concurrency + " consumers on this instance.");
    }

    public ActionResult scheduleShovel(final String name, final int concurrency, final int intervalSeconds) {
        if (concurrency < 1) {
            throw new BadRequestException("concurrency must be at least 1");
        }
        requireStored(name);
        manager.scheduleShoveling(name, ShovelConfig.builder()
                .concurrency(concurrency)
                .timeIntervalInSecs(intervalSeconds)
                .build());
        return new ActionResult(name, "schedule-shovel", SCOPE_CLUSTER,
                "Stored a repeating shovel every " + intervalSeconds + "s; other instances adopt it on refresh.");
    }

    public ActionResult sweep(final String name) {
        requireStored(name);
        manager.sweepQueue(name);
        return new ActionResult(name, "sweep", SCOPE_CLUSTER, "Swept the queue once, from this instance.");
    }

    public ActionResult consumers(final String name, final int delta) {
        if (delta == 0) {
            throw new BadRequestException("delta must not be zero");
        }
        localQueue(name);
        if (delta > 0) {
            manager.increaseConsumers(name, delta);
        } else {
            manager.decreaseConsumers(name, -delta);
        }
        return new ActionResult(name, "consumers", SCOPE_INSTANCE,
                "This instance now runs " + consumerCount(name) + " consumers.");
    }

    public ActionResult deactivate(final String name, final String confirmation) {
        requireStored(name);
        if (!name.equals(confirmation)) {
            throw new BadRequestException("Deactivating '" + name + "' requires confirm=" + name);
        }
        manager.deactivateQueue(name);
        invalidate(name);
        return new ActionResult(name, "deactivate", SCOPE_CLUSTER,
                "Deactivated the queue. There is no supported way to activate it again.");
    }

    /** @param store {@link #MAIN_STORE}, {@link #SIDELINE_STORE} or {@link #DEAD_STORE}. */
    public QueueMessages messages(final String name, final String store, final int limit) {
        final IQueue<?> queue = localQueue(name);
        final int bounded = Math.min(Math.max(0, limit), MAX_PEEK);
        try {
            return switch (store) {
                case MAIN_STORE -> new QueueMessages(name, store, queue.getPendingMessageCount(),
                        queue.peekMessages(bounded));
                case SIDELINE_STORE -> new QueueMessages(name, store, queue.getSidelinedMessageCount(),
                        queue.peekSidelinedMessages(bounded));
                case DEAD_STORE -> new QueueMessages(name, store, queue.getDeadMessageCount(),
                        queue.peekDeadMessages(bounded));
                default -> throw new BadRequestException("store must be main, sideline or dead");
            };
        } catch (JsonProcessingException e) {
            throw new InternalServerErrorException("Could not read " + store + " messages of '" + name + "'", e);
        }
    }

    public ActionResult purgeSidelinedMessages(final String name, final String confirmation) {
        if (!name.equals(confirmation)) {
            throw new BadRequestException("Purging sidelined messages of '" + name + "' requires confirm=" + name);
        }
        final int purged = localQueue(name).purgeSidelinedMessages();
        return new ActionResult(name, "purge-sideline", SCOPE_CLUSTER, "Deleted " + purged + " sidelined message(s).");
    }

    public ActionResult increaseShards(final String name, final int count) {
        requireStored(name);
        manager.increaseShards(name, count);
        invalidate(name);
        return new ActionResult(name, "shards", SCOPE_CLUSTER, "The queue now has " + count + " shards here; "
                + "other instances rebuild it on their next refresh and serve the old shards until then.");
    }

    public ActionResult replayDeadMessages(final String name, final int count) {
        if (count < 1) {
            throw new BadRequestException("count must be at least 1");
        }
        final int replayed = localQueue(name).replayDeadMessages(count);
        return new ActionResult(name, "replay-dead", SCOPE_CLUSTER,
                "Moved " + replayed + " dead message(s) back to the queue with a fresh attempt count.");
    }

    public ActionResult purgeDeadMessages(final String name, final String confirmation) {
        if (!name.equals(confirmation)) {
            throw new BadRequestException("Purging dead messages of '" + name + "' requires confirm=" + name);
        }
        final int purged = localQueue(name).purgeDeadMessages();
        return new ActionResult(name, "purge-dead", SCOPE_CLUSTER, "Deleted " + purged + " dead message(s).");
    }

    /** Null {@code maxDepth} / {@code warnAtPct} take the defaults. */
    public ActionResult setBackpressure(final String name, final Long maxDepth, final Integer warnAtPct) {
        final Backpressure.BackpressureBuilder builder = Backpressure.builder();
        if (Objects.nonNull(maxDepth)) {
            builder.maxDepth(maxDepth);
        }
        if (Objects.nonNull(warnAtPct)) {
            builder.warnAtPct(warnAtPct);
        }
        final Backpressure backpressure = builder.build();
        requireStored(name);
        manager.updateBackpressure(name, backpressure);
        invalidate(name);
        return new ActionResult(name, "backpressure", SCOPE_CLUSTER, "Publish warns from "
                + backpressure.getWarnAtPct() + "% and is refused at a depth of " + backpressure.getMaxDepth()
                + "; every instance applies it with the next depth snapshot.");
    }

    public ActionResult removeBackpressure(final String name) {
        requireStored(name);
        manager.updateBackpressure(name, null);
        invalidate(name);
        return new ActionResult(name, "remove-backpressure", SCOPE_CLUSTER,
                "Removed the depth limit; every instance applies it with the next depth snapshot.");
    }

    private QueueEntity requireStored(final String name) {
        return manager.getStoredQueue(name)
                .orElseThrow(() -> new NotFoundException("No such queue: " + name));
    }

    private IQueue<?> localQueue(final String name) {
        final IQueue<?> queue = manager.getAllQueues().get(name);
        if (Objects.isNull(queue)) {
            requireStored(name);
            throw new ClientErrorException("Queue '" + name + "' exists but is not served by this instance",
                    Response.Status.CONFLICT);
        }
        return queue;
    }

    private Map<String, QueueEntity> storedQueues(final boolean active) {
        return Objects.isNull(inventoryCache)
                ? manager.getStoredQueues(active)
                : inventoryCache.get(active);
    }

    private QueueDepth depth(final String name) {
        return Objects.isNull(depthCache) ? readDepth(name) : depthCache.get(name);
    }

    /**
     * Lag and backpressure come from the leader's periodic snapshot: reading lag on request would
     * cost a storage read per shard, and publish decides backpressure from the snapshot too.
     */
    private QueueDepth readDepth(final String name) {
        final QueueMetaData metaData = localQueue(name).getMetaData();
        final QueueStat stat = manager.getQueueStats().stream()
                .filter(candidate -> candidate.getName().equals(name))
                .findFirst()
                .orElse(null);
        final QueueLag lag = Objects.isNull(stat) ? null
                : new QueueLag(stat.getLag(), stat.getSidelinedLag(), stat.getDeadLag(), stat.getExpiryHeadroom());
        final Backpressure.State backpressure = Objects.isNull(stat) || Objects.isNull(stat.getBackpressure())
                ? null : stat.getBackpressure().state(stat.depth());
        return new QueueDepth(metaData.getPublished(), metaData.getConsumed(),
                Math.max(metaData.getPublished() - metaData.getConsumed(), 0L),
                metaData.getSidelined(), metaData.getShovelled(), metaData.getDead(), lag, backpressure);
    }

    private void invalidate(final String name) {
        if (Objects.nonNull(depthCache)) {
            depthCache.invalidate(name);
        }
        if (Objects.nonNull(inventoryCache)) {
            inventoryCache.invalidateAll();
        }
    }

    private int consumerCount(final String name) {
        final IQueue<?> queue = manager.getAllQueues().get(name);
        return queue instanceof RefreshableQueue refreshable ? refreshable.getNoOfConsumers() : 0;
    }

    private static InstanceQueue instanceQueue(final String name, final IQueue<?> queue) {
        if (!(queue instanceof RefreshableQueue refreshable)) {
            return new InstanceQueue(name, 0, 0, 0, null, null);
        }
        final ShovelConfig shovelConfig = refreshable.getShovelConfig();
        return new InstanceQueue(name, refreshable.getShards(), refreshable.getNoOfConsumers(),
                refreshable.getNoOfShovelConsumers(),
                Objects.isNull(shovelConfig) ? null : shovelConfig.getConcurrency(),
                Objects.isNull(shovelConfig) ? null : shovelConfig.getTimeIntervalInSecs());
    }

    private static QueueSummary toSummary(final String name, final QueueEntity entity, final boolean heldHere) {
        return new QueueSummary(name, entity.isActive(), heldHere, entity.getShards(), entity.getConcurrency(),
                entity.getCreatedAt(), entity.getMessageExpiry(), entity.getQueueExpiry(),
                entity.getSweepDuration(), entity.getHandlerTimeout(),
                // -1 is how "no shovel configured" is stored, and reporting it as a concurrency of
                // minus one would be read as a value rather than an absence.
                positiveOrNull(entity.getShovelConcurrency()),
                positiveOrNull(entity.getShovelTimeIntervalInSecs()),
                Objects.isNull(entity.getBatchingConfig()) ? null : entity.getBatchingConfig().getMaxBatchSize(),
                Objects.isNull(entity.getBatchingConfig()) ? null : entity.getBatchingConfig().getMaxWaitTimeInSecs(),
                entity.getMessageHandlerType(), entity.type().name(),
                entity.hasDeadMagazine() ? entity.getMaxAttempts() : Constants.UNLIMITED_ATTEMPTS,
                entity.getBackpressure(), positiveOrNull(entity.getDedupeWindow()), entity.profile().name());
    }

    private static Integer positiveOrNull(final int value) {
        return value > 0 ? value : null;
    }

    /** ignisMQ's and Magazine's meters; the host application's are none of the console's business. */
    private static boolean isOurs(final Meter meter) {
        final String name = meter.getId().getName();
        return name.startsWith("ignismq.") || name.startsWith("magazine.") || name.startsWith("ignis.");
    }

    private static MeterSample toSample(final Meter meter) {
        final Map<String, String> tags = new LinkedHashMap<>();
        meter.getId().getTags().forEach(tag -> tags.put(tag.getKey(), tag.getValue()));
        final Map<String, Double> measurements = new LinkedHashMap<>();
        for (final Measurement measurement : meter.measure()) {
            measurements.put(measurement.getStatistic().name(), measurement.getValue());
        }
        return new MeterSample(meter.getId().getName(), tags, meter.getId().getType().name(), measurements);
    }
}
