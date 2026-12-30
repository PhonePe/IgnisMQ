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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.common.Envelope;
import com.phonepe.ignis.common.Message;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.common.QueueLag;
import com.phonepe.ignis.common.QueueMetaData;
import com.phonepe.ignis.common.ShardDepth;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.config.ConsumerConfig;
import com.phonepe.ignis.config.MagazineConfig;
import com.phonepe.ignis.consumer.MagazineConsumerTask;
import com.phonepe.ignis.consumer.PollBackoff;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.metric.QueueMeters;
import com.phonepe.ignis.metric.QueueStat;
import com.phonepe.ignis.refresh.RefreshableQueue;
import com.phonepe.ignis.request.ShovelConfig;
import com.phonepe.ignis.scheduler.HandlerExecutor;
import com.phonepe.ignis.scheduler.IgnisSchedulerCommands;
import com.phonepe.ignis.scheduler.ScheduledTask;
import com.phonepe.ignis.shovel.ShovelTask;
import com.phonepe.ignis.storage.BaseStorage;
import com.phonepe.ignis.storage.EnvelopeAttributes;
import com.phonepe.ignis.storage.FailedMessageRouter;
import com.phonepe.ignis.storage.MagazineStorageVisitor;
import com.phonepe.ignis.storage.PublishDeduper;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.ErrorMessage;
import com.phonepe.ignis.utils.Utils;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.core.BaseMagazineStorage;
import com.phonepe.magazine.entity.MagazineAttributes;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.entity.MetaData;
import com.phonepe.magazine.exception.MagazineException;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.phonepe.magazine.exception.ErrorCode.NOTHING_TO_FIRE;

/**
 * @author shantanu.tiwari
 */
@Slf4j
public final class MagazineQueue<M> implements IQueue<M>, RefreshableQueue {
    private final Magazine<String> magazine;
    private final Magazine<String> sidelineMagazine;
    /** Null when attempts are unlimited. */
    private final Magazine<String> deadMagazine;
    private final FailedMessageRouter failedMessageRouter;
    private final MessageHandler<M> messageHandler;
    private final int messageExpirySeconds;
    private final List<ScheduledTask> consumers = new ArrayList<>();
    private final List<ScheduledTask> sidelineConsumers = new ArrayList<>();
    private final IgnisSchedulerCommands scheduler;
    private final HandlerExecutor handlerExecutor;
    @Getter(AccessLevel.PACKAGE)
    private final long handlerTimeoutMillis;
    private final ObjectMapper mapper;
    private final Class<M> clazz;
    @Getter
    private final ShovelConfig shovelConfig;
    private final BatchingConfig batchingConfig;
    private final QueueMeters meters;
    private final PollBackoff pollBackoff;
    private final PublishGuard publishGuard;
    /** Set when the queue is being replaced or deactivated here; consumers then requeue what they hold. */
    private final AtomicBoolean retiring = new AtomicBoolean();
    /** Null when the queue does not dedupe. */
    private final PublishDeduper deduper;
    private final long pollPeriodMs;

    MagazineQueue(
            final String clientId,
            final String farmId,
            final String queueName,
            final int queueShards,
            final int recordTtlInSeconds,
            final int metaDataTtlInSeconds,
            final StorageClient client,
            final BaseStorage storage,
            final int concurrency,
            final MessageHandler<M> messageHandler,
            final ShovelConfig shovelConfig,
            final ObjectMapper mapper,
            final Class<M> clazz,
            final BatchingConfig batchingConfig,
            final long sweepDurationInMillis,
            final long handlerTimeoutInMillis,
            final IgnisSchedulerCommands scheduler,
            final HandlerExecutor handlerExecutor,
            final MeterRegistry meterRegistry,
            final IgnisMetrics metrics,
            final ConsumerConfig consumerConfig,
            final MagazineConfig magazineConfig,
            final int maxAttempts,
            final Supplier<QueueStat> depthSnapshot,
            final DeliveryProfile deliveryProfile,
            final int dedupeWindowSeconds) {
        this.meters = new QueueMeters(metrics, queueName);
        this.publishGuard = new PublishGuard(queueName, depthSnapshot, meters, System::currentTimeMillis);
        this.messageExpirySeconds = recordTtlInSeconds;
        this.pollBackoff = new PollBackoff(consumerConfig, deliveryProfile);
        this.pollPeriodMs = deliveryProfile.getPollPeriodMs();
        this.deduper = dedupeWindowSeconds > 0
                ? PublishDeduper.of(storage, client, farmId, clientId, queueName, dedupeWindowSeconds)
                : null;
        this.messageHandler = messageHandler;
        this.mapper = mapper;
        this.clazz = clazz;
        this.batchingConfig = batchingConfig;
        this.scheduler = scheduler;
        this.handlerExecutor = handlerExecutor;
        this.handlerTimeoutMillis = Utils.handlerTimeoutMillis(handlerTimeoutInMillis, sweepDurationInMillis);
        // One storage, two magazines. Every cache Magazine keeps - key layout, active shards,
        // checkpoint claims - is keyed by MagazineContext, so a storage is explicitly designed to
        // serve several magazines. Building one per magazine doubled the object graph and the
        // Caffeine caches held for the lifetime of the queue, and bought nothing.
        final BaseMagazineStorage<String> magazineStorage = storage.accept(new MagazineStorageVisitor(
                clientId, recordTtlInSeconds, metaDataTtlInSeconds, client, queueShards, farmId,
                meterRegistry, sweepDurationInMillis, magazineConfig, deliveryProfile));
        this.magazine = Magazine.<String>builder()
                .baseMagazineStorage(magazineStorage)
                .magazineIdentifier(queueName)
                .build();
        this.sidelineMagazine = Magazine.<String>builder()
                .baseMagazineStorage(magazineStorage)
                .magazineIdentifier(Utils.getSidelineQueueName(queueName))
                .build();
        this.deadMagazine = maxAttempts > 0
                ? Magazine.<String>builder()
                        .baseMagazineStorage(magazineStorage)
                        .magazineIdentifier(Utils.getDeadQueueName(queueName))
                        .build()
                : null;
        this.failedMessageRouter = new FailedMessageRouter(sidelineMagazine, deadMagazine, maxAttempts);
        meters.gaugeConsumers(this, queue -> queue.consumers.size());
        createConsumers(concurrency);
        this.shovelConfig = shovelConfig;
        if (Objects.nonNull(shovelConfig)) {
            scheduleShoveling(shovelConfig.getConcurrency(), shovelConfig.getTimeIntervalInSecs());
        }
    }

    @Override
    public boolean publish(final M message) throws JsonProcessingException {
        return publish(Message.of(message));
    }

    /**
     * @throws IgnisMQException QUEUE_FULL at the queue's backpressure limit; INVALID_REQUEST without
     *                          an id on a queue that dedupes.
     */
    @Override
    public boolean publish(final Message<M> published) throws JsonProcessingException {
        publishGuard.check();
        if (Objects.nonNull(deduper) && Objects.isNull(published.getId())) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.INVALID_REQUEST)
                    .message(ErrorMessage.MESSAGE_ID_REQUIRED)
                    .build();
        }
        final M message = published.getPayload();
        log.debug("Publishing '{}' message in queue '{}'", message, magazine.getMagazineIdentifier());
        // Timed by hand rather than through Timer.recordCallable, which would force the checked
        // JsonProcessingException through a wrapper and change what callers catch.
        final long startNanos = System.nanoTime();
        boolean failed = false;
        try {
            final String payload = mapper.writeValueAsString(message);
            final MagazineAttributes attributes = EnvelopeAttributes.forPublish(published.getId(),
                    published.getHeaders());
            if (Objects.nonNull(deduper) && deduper.seen(published.getId())) {
                meters.publishDuplicate();
                log.info("Dropped a duplicate publish of id '{}' to queue '{}'", published.getId(),
                        magazine.getMagazineIdentifier());
                return true;
            }
            final boolean loaded = magazine.load(payload, attributes);
            if (loaded && Objects.nonNull(deduper)) {
                deduper.remember(published.getId());
            }
            pollBackoff.wake();
            return loaded;
        } catch (RuntimeException | JsonProcessingException e) {
            failed = true;
            throw e;
        } finally {
            meters.recordPublish(System.nanoTime() - startNanos, failed);
        }
    }

    @Override
    public long getPendingMessageCount() {
        return pending(magazine);
    }

    @Override
    public List<Envelope<M>> peekMessages(final int limit) {
        return peek(magazine, limit);
    }

    @Override
    public QueueMetaData getMetaData() {
        return metaData(false);
    }

    /** Also reads one head record per shard and store; for the leader's periodic depth snapshot only. */
    public QueueMetaData getMetaDataWithLag() {
        return metaData(true);
    }

    @Override
    public List<ShardDepth> getShardDepths() {
        return ShardDepth.from(magazine.getMetaData());
    }

    @Override
    public long getSidelinedMessageCount() {
        return pending(sidelineMagazine);
    }

    @Override
    public void shovelSidelinedMessages(final int concurrency) {
        createShovel(concurrency, true, 0);
    }

    @Override
    public List<Envelope<M>> peekSidelinedMessages(final int limit) {
        return peek(sidelineMagazine, limit);
    }

    @Override
    public int purgeSidelinedMessages() {
        return drain(sidelineMagazine, Integer.MAX_VALUE, data -> true);
    }

    @Override
    public long getDeadMessageCount() {
        return Objects.isNull(deadMagazine) ? 0L : pending(deadMagazine);
    }

    @Override
    public List<Envelope<M>> peekDeadMessages(final int limit) {
        return Objects.isNull(deadMagazine) ? List.of() : peek(deadMagazine, limit);
    }

    @Override
    public int replayDeadMessages(final int count) {
        final int replayed = Objects.isNull(deadMagazine) ? 0 : drain(deadMagazine, count,
                data -> magazine.load(data.getData(), EnvelopeAttributes.forReplay(data.getAttributes())));
        if (replayed > 0) {
            pollBackoff.wake();
        }
        return replayed;
    }

    @Override
    public int purgeDeadMessages() {
        return Objects.isNull(deadMagazine) ? 0 : drain(deadMagazine, Integer.MAX_VALUE, data -> true);
    }

    @Override
    public void createConsumers(final int count) {
        if (consumers.size() + count > Constants.MAX_CONSUMERS_ALLOWED) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.MAX_ALLOWED_CONSUMERS_EXCEEDED)
                    .build();
        }

        IntStream.range(0, count).boxed()
                .forEach(i -> consumers.add(scheduler.scheduleRepeating(
                        new MagazineConsumerTask<>(magazine, failedMessageRouter, messageHandler,
                                mapper, clazz, batchingConfig, Constants.CONSUMER_RUN_BUDGET_IN_MS,
                                handlerExecutor, handlerTimeoutMillis, meters, pollBackoff,
                                () -> scheduler.isStopped() || retiring.get()),
                        Constants.INITIAL_DELAY_IN_MS,
                        pollPeriodMs)));
        log.info("Created {} new consumers of queue '{}', Total consumers = {}",
                count, magazine.getMagazineIdentifier(), consumers.size());
    }

    @Override
    public int getShards() {
        return magazine.getShards();
    }

    @Override
    public int getNoOfConsumers() {
        return consumers.size();
    }

    @Override
    public void stopConsumers(final int count) {
        final int consumerToStopCount = Math.min(count, consumers.size());
        IntStream.range(0, consumerToStopCount).boxed()
                // Through the scheduler, not the future: cancelling the future alone would stop the
                // task but leave the pool sized for it, so scaling a queue down and up repeatedly
                // would ratchet the thread count up for demand that no longer exists.
                .forEach(i -> scheduler.cancelRepeating(consumers.remove(consumers.size() - 1)));
        log.info("Stopped {} consumers of queue '{}', Total consumers = {}",
                consumerToStopCount, magazine.getMagazineIdentifier(), consumers.size());
    }

    @Override
    public void scheduleShoveling(int concurrency, int timeIntervalInSecs) {
        createShovel(concurrency, false, timeIntervalInSecs);
    }

    @Override
    public void stopShovelConsumers(final int count) {
        final int consumerToStopCount = Math.min(count, sidelineConsumers.size());
        IntStream.range(0, consumerToStopCount).boxed()
                .forEach(i -> scheduler.cancelRepeating(
                        sidelineConsumers.remove(sidelineConsumers.size() - 1)));
        log.info("Stopped {} consumers of sideline queue '{}', Total consumers = {}",
                consumerToStopCount, magazine.getMagazineIdentifier(), sidelineConsumers.size());
    }

    @Override
    public int getNoOfShovelConsumers() {
        releaseFinishedShovels();
        return sidelineConsumers.size();
    }

    /**
     * A one-shot shovel finishes and is never cancelled, so nothing would otherwise remove its
     * future. Left in place it holds a slot against the shovel cap for the life of the queue, and a
     * process that drains its sideline on demand would eventually be unable to shovel at all.
     * Repeating shovels are only done once cancelled, so this cannot drop a live one.
     */
    private void releaseFinishedShovels() {
        sidelineConsumers.removeIf(ScheduledTask::isDone);
    }

    /**
     * Stops every consumer and shovel as a drain would: a message whose handler is interrupted goes
     * back on the queue unchanged rather than counting as a failed attempt.
     */
    void retire() {
        retiring.set(true);
        stopConsumers(Constants.MAX_CONSUMERS_ALLOWED);
        stopShovelConsumers(Constants.MAX_CONSUMERS_ALLOWED);
    }

    /** @return number of meters removed: this queue's and its magazines'. */
    int closeMeters() {
        final List<String> magazines = new ArrayList<>(List.of(magazine.getMagazineIdentifier(),
                sidelineMagazine.getMagazineIdentifier()));
        if (Objects.nonNull(deadMagazine)) {
            magazines.add(deadMagazine.getMagazineIdentifier());
        }
        return meters.close(magazines);
    }

    /**
     * The live magazines behind this queue.
     * <p>
     * Package-private on purpose: the sweeper needs them, users of {@link IQueue} must not have
     * them. {@code IgnisMQManager} reaches these from the same package and exposes them no further
     * than the internal {@code MagazineRegistry} lambda.
     */
    Magazine<String> mainMagazine() {
        return magazine;
    }

    Magazine<String> sidelineMagazine() {
        return sidelineMagazine;
    }

    Magazine<String> deadMagazine() {
        return deadMagazine;
    }

    /**
     * Fires up to {@code count} messages from {@code store} and deletes each one {@code target}
     * accepted. One it refused, or failed on, is put back unchanged and the drain stops.
     */
    private int drain(final Magazine<String> store, final int count, final Predicate<MagazineData<String>> target) {
        int moved = 0;
        while (moved < count) {
            final MagazineData<String> data;
            try {
                data = store.fire();
            } catch (MagazineException e) {
                if (e.getErrorCode() == NOTHING_TO_FIRE) {
                    break;
                }
                throw e;
            }
            if (Objects.isNull(data)) {
                break;
            }
            if (!accepted(target, data)) {
                putBack(store, data);
                break;
            }
            store.delete(data);
            moved++;
        }
        return moved;
    }

    private static boolean accepted(final Predicate<MagazineData<String>> target, final MagazineData<String> data) {
        try {
            return target.test(data);
        } catch (RuntimeException e) {
            log.warn("Could not move message from '{}'; putting it back", data.getMagazineIdentifier(), e);
            return false;
        }
    }

    /** If this fails too the message stays claimed until it expires. */
    private static void putBack(final Magazine<String> store, final MagazineData<String> data) {
        try {
            store.reload(data.getData(), data.getAttributes());
            store.delete(data);
        } catch (RuntimeException e) {
            log.error("Could not put a message back into '{}'; it stays claimed until it expires",
                    store.getMagazineIdentifier(), e);
        }
    }

    /**
     * The oldest unclaimed slots of each shard in turn, up to {@code limit}. An empty slot (still
     * being written, or expired) is skipped; an unreadable payload is returned as null.
     */
    private List<Envelope<M>> peek(final Magazine<String> store, final int limit) {
        if (limit < 1) {
            return List.of();
        }
        final Map<String, MetaData> shards = store.getMetaData();
        final Map<Integer, Set<Long>> pointers = new HashMap<>();
        int remaining = limit;
        for (int shard = 0; shard < store.getShards() && remaining > 0; shard++) {
            final MetaData meta = shards.get(Utils.getShardId(shard));
            if (Objects.isNull(meta)) {
                continue;
            }
            final Set<Long> slots = new LinkedHashSet<>();
            for (long pointer = meta.getFirePointer() + 1; pointer <= meta.getLoadPointer() && remaining > 0;
                 pointer++) {
                slots.add(pointer);
                remaining--;
            }
            pointers.put(shard, slots);
        }
        final ObjectReader reader = mapper.readerFor(clazz);
        final List<Envelope<M>> envelopes = new ArrayList<>();
        for (MagazineData<String> data : store.peek(pointers)) {
            if (Objects.nonNull(data.getData())) {
                envelopes.add(EnvelopeAttributes.toEnvelope(data.getAttributes(), readOrNull(reader, data)));
            }
        }
        return envelopes;
    }

    private M readOrNull(final ObjectReader reader, final MagazineData<String> data) {
        try {
            return reader.readValue(data.getData());
        } catch (JsonProcessingException e) {
            log.warn("Unreadable message in '{}' shown without its payload", data.getMagazineIdentifier());
            return null;
        }
    }

    private QueueMetaData metaData(final boolean withLag) {
        final Map<String, MetaData> mainShards = magazine.getMetaData();
        final Map<String, MetaData> sidelineShards = sidelineMagazine.getMetaData();
        final Map<String, MetaData> deadShards = Objects.isNull(deadMagazine) ? Map.of() : deadMagazine.getMetaData();
        return QueueMetaData.builder()
                .published(Utils.getMagazineCount(mainShards.values(), MetaData::getLoadPointer))
                .consumed(Utils.getMagazineCount(mainShards.values(), MetaData::getFirePointer))
                .sidelined(pending(sidelineShards))
                .shovelled(Utils.getMagazineCount(sidelineShards.values(), MetaData::getFirePointer))
                .dead(pending(deadShards))
                .lag(withLag ? lag(mainShards, sidelineShards, deadShards) : null)
                .build();
    }

    private QueueLag lag(final Map<String, MetaData> mainShards,
                         final Map<String, MetaData> sidelineShards,
                         final Map<String, MetaData> deadShards) {
        final long now = System.currentTimeMillis();
        final Long pending = lagSeconds(magazine, mainShards, Envelope::getPublishedAt, now);
        final Long sidelined = lagSeconds(sidelineMagazine, sidelineShards, Envelope::getSidelinedAt, now);
        final Long dead = Objects.isNull(deadMagazine)
                ? null : lagSeconds(deadMagazine, deadShards, Envelope::getSidelinedAt, now);
        return new QueueLag(pending, sidelined, dead, expiryHeadroom(pending));
    }

    private Long expiryHeadroom(final Long pendingLag) {
        return Objects.isNull(pendingLag) || messageExpirySeconds < 0 ? null : messageExpirySeconds - pendingLag;
    }

    /** Age of the oldest message at the head of any shard, measured from {@code since}. */
    private static Long lagSeconds(final Magazine<String> store, final Map<String, MetaData> shards,
                                   final Function<Envelope<String>, Long> since, final long now) {
        final Map<Integer, Set<Long>> heads = new HashMap<>();
        for (int shard = 0; shard < store.getShards(); shard++) {
            final MetaData meta = shards.get(Utils.getShardId(shard));
            if (Objects.nonNull(meta) && meta.getFirePointer() < meta.getLoadPointer()) {
                heads.put(shard, Set.of(meta.getFirePointer() + 1));
            }
        }
        if (heads.isEmpty()) {
            return null;
        }
        return store.peek(heads).stream()
                .map(head -> since.apply(EnvelopeAttributes.<String>toEnvelope(head.getAttributes(), null)))
                .filter(Objects::nonNull)
                .min(Long::compare)
                .map(oldest -> Math.max(0L, (now - oldest) / 1000))
                .orElse(null);
    }

    private static long pending(final Magazine<String> magazine) {
        return pending(magazine.getMetaData());
    }

    private static long pending(final Map<String, MetaData> shards) {
        return Math.max(0L, Utils.getMagazineCount(shards.values(), MetaData::getLoadPointer)
                - Utils.getMagazineCount(shards.values(), MetaData::getFirePointer));
    }

    private void createShovel(int concurrency, boolean autoDelete, int timeIntervalInSecs) {
        if (timeIntervalInSecs > Constants.MAX_ALLOWED_SHOVEL_TIME_INTERVAL_IN_SECONDS || timeIntervalInSecs < 0) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.INVALID_SHOVEL_TIME_INTERVAL)
                    .build();
        }
        releaseFinishedShovels();
        if (sidelineConsumers.size() + concurrency > Constants.MAX_CONSUMERS_ALLOWED) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.MAX_ALLOWED_CONSUMERS_EXCEEDED)
                    .build();
        }
        log.info("Creating {} shoveling task for queue '{}'", concurrency, magazine.getMagazineIdentifier());
        IntStream.range(0, concurrency).boxed()
                .forEach(i -> {
                    final ShovelTask shovelTask =
                            new ShovelTask(magazine, sidelineMagazine, autoDelete, scheduler, meters);
                    sidelineConsumers.add(scheduleShovel(shovelTask, autoDelete, timeIntervalInSecs));
                });
        log.info("All shovels tasks scheduled.");
    }

    /**
     * An auto-deleting shovel drains once and stops; a configured one repeats on its interval, or
     * on the queue's poll period when no interval was given.
     */
    private ScheduledTask scheduleShovel(final ShovelTask shovelTask, final boolean autoDelete,
                                         final int timeIntervalInSecs) {
        if (autoDelete) {
            return scheduler.scheduleOnce(shovelTask, Constants.INITIAL_DELAY_IN_MS);
        }
        final long periodMillis = timeIntervalInSecs == 0
                ? pollPeriodMs
                : timeIntervalInSecs * 1000L;
        return scheduler.scheduleRepeating(shovelTask, Constants.INITIAL_DELAY_IN_MS, periodMillis);
    }

}
