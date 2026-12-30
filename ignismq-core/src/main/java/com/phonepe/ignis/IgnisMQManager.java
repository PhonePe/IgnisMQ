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

import com.aerospike.client.IAerospikeClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.client.impl.AerospikeStoreClient;
import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.common.MagazineRegistry;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.common.QueueType;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.config.ConsumerConfig;
import com.phonepe.ignis.config.MagazineConfig;
import com.phonepe.ignis.config.QueueDepthMetricsConfig;
import com.phonepe.ignis.config.RegistryConfig;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.guage.QueueStatGuage;
import com.phonepe.ignis.leadership.TaskInitializer;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.metric.QueueDepthMetrics;
import com.phonepe.ignis.metric.QueueStat;
import com.phonepe.ignis.refresh.QueueRefresher;
import com.phonepe.ignis.refresh.RefreshableQueue;
import com.phonepe.ignis.request.CreateQueueRequest;
import com.phonepe.ignis.request.ShovelConfig;
import com.phonepe.ignis.scheduler.IgnisSchedulers;
import com.phonepe.ignis.service.AerospikeQueueService;
import com.phonepe.ignis.service.QueueService;
import com.phonepe.ignis.storage.BaseStorage;
import com.phonepe.ignis.storage.MagazineStorageVisitor;
import com.phonepe.ignis.sweep.QueueSweeper;
import com.phonepe.ignis.sweep.SweepTarget;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.ErrorMessage;
import com.phonepe.ignis.utils.Utils;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.core.BaseMagazineStorage;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;

import javax.validation.Valid;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

/**
 * @author shantanu.tiwari
 */
@Slf4j
public final class IgnisMQManager {
    private final String clientId;
    private final String farmId;
    private final BaseStorage storage;
    private final ObjectMapper mapper;
    private final ConsumerConfig consumerConfig;
    private final long drainTimeoutMs;
    private final MagazineConfig magazineConfig;

    private final IgnisMetrics metrics;
    private final MeterRegistry meterRegistry;
    private final IgnisSchedulers schedulers;

    private final StorageClient storageClient;
    private final boolean ownsStorageClient;
    private final QueueService queueService;

    @Getter
    private final TaskInitializer taskInitializer;
    private final QueueSweeper queueSweeper;
    private final QueueRefresher queueRefresher;

    private final QueueDepthMetrics queueDepthMetrics;

    private final Map<String, IQueue<?>> ignisMQMap = new ConcurrentHashMap<>();
    // Per-name guard on create, adopt and deactivate, so a queue is built once; striped so unrelated
    // queues never wait on each other and no per-name lock has to be cleaned up.
    private final Object[] queueLocks = IntStream.range(0, Constants.QUEUE_LOCK_STRIPES)
            .mapToObj(i -> new Object()).toArray();
    private Map<String, Map.Entry<Class, MessageHandler>> messageHandlers = new HashMap<>();

    /**
     * The manager builds a storage client and closes it on {@link #stop()}.
     */
    public IgnisMQManager(final String clientId, final BaseStorage storage, final ObjectMapper mapper,
                          final MeterRegistry meterRegistry, final CuratorFramework curatorFramework,
                          final String farmId, final IgnisMQSettings settings) {
        this(clientId, storage, mapper, meterRegistry, null, curatorFramework, farmId, settings);
    }

    /**
     * @param storageClient the caller keeps ownership, so {@link #stop()} leaves it open. Null to
     *                      have the manager build and own one.
     * @param settings      null for {@link IgnisMQSettings#defaults()}.
     */
    public IgnisMQManager(final String clientId, final BaseStorage storage, final ObjectMapper mapper,
                          final MeterRegistry meterRegistry, final StorageClient storageClient,
                          final CuratorFramework curatorFramework, final String farmId,
                          final IgnisMQSettings settings) {
        final IgnisMQSettings effective = Objects.isNull(settings) ? IgnisMQSettings.defaults() : settings;
        this.clientId = clientId;
        this.farmId = farmId;
        this.storage = storage;
        this.mapper = mapper;
        this.consumerConfig = effective.getConsumer();
        if (effective.getDrainTimeoutMs() < 0) {
            throw new IllegalArgumentException("drainTimeoutMs must be >= 0");
        }
        this.drainTimeoutMs = effective.getDrainTimeoutMs();
        this.magazineConfig = effective.getMagazine();

        // Metrics first: the storage-meter filter must exist before any queue or storage is built.
        this.metrics = buildMetrics(meterRegistry, effective);
        // Magazine's meters go to the same registry, so disabling metrics silences them too.
        this.meterRegistry = metrics.getRegistry();
        this.schedulers = buildSchedulers(effective.getWorkerThreads());

        this.ownsStorageClient = Objects.isNull(storageClient);
        this.storageClient = ownsStorageClient ? buildStorageClient() : storageClient;
        this.queueService = buildQueueService(effective.getRegistry());

        this.taskInitializer = new TaskInitializer(curatorFramework, queueService, clientId, storage,
                this.storageClient, farmId, metrics, schedulers.getControl(), this::lookupMagazines,
                magazineConfig, effective.getSweeper());
        this.queueSweeper = new QueueSweeper(queueService,
                new SweepTarget(clientId, farmId, storage, this.storageClient), metrics, this::lookupMagazines,
                magazineConfig);
        this.queueRefresher = new QueueRefresher(queueService, new ManagedQueues());

        this.queueDepthMetrics = new QueueDepthMetrics(metrics, new QueueStatGuage(this::getAllQueues,
                () -> queueService.getQueues(true)), queueService,
                taskInitializer::isLeader, effective.getQueueDepthMetrics());

        scheduleWatcher();
        scheduleQueueDepth();
    }

    public void initialiseMessageHandlers(final Map<String, Map.Entry<Class, MessageHandler>> messageHandlers) {
        Objects.requireNonNull(messageHandlers, "Message handler map cannot be null");
        if (!this.messageHandlers.isEmpty()) {
            throw new IllegalArgumentException("Message handler map is already initialised.");
        }
        this.messageHandlers = messageHandlers;
        refreshQueues();
    }

    /**
     * Every active queue's depth from the cluster-wide snapshot the leader publishes.
     */
    public List<QueueStat> getQueueStats() {
        return queueDepthMetrics.snapshot();
    }

    /**
     * A queue created on another instance and not yet adopted here is adopted on this call, so
     * callers need no {@link #refreshQueues()} on a miss. The registry read behind a miss, found or
     * not, is reused for {@code registry.lookupCacheMs}.
     *
     * @param name: Name of the queue
     * @return IQueue -> Instance of Magazine queue which can be used to publish the message.
     * @throws IgnisMQException with ErrorCode QUEUE_NOT_FOUND if the queue is not stored, inactive or expired.
     */
    public <M> IQueue<M> getQueue(final String name) {
        final IQueue<M> queue = (IQueue<M>) ignisMQMap.get(name);
        return Objects.nonNull(queue) ? queue : (IQueue<M>) adoptStored(name);
    }

    /**
     * To get all the active queues in particular instance
     *
     * @return ignisMQMap
     */
    public Map<String, IQueue<?>> getAllQueues() {
        return ignisMQMap;
    }

    /**
     * To get all the active queue names across all instances
     *
     * @return ignisMQMap
     */
    public Set<String> getAllQueuesFromDB() {
        return new HashSet<>(queueService.getQueues(true).keySet());
    }

    /**
     * Every queue in storage and what was persisted about it, which is the only view that is true
     * of the cluster rather than of this process. A queue no instance has adopted still appears.
     *
     * @param active whether to list the active or the deactivated queues.
     * @return queue name to its stored definition.
     */
    public Map<String, QueueEntity> getStoredQueues(final boolean active) {
        return queueService.getQueues(active);
    }

    /**
     * @return the stored definition of one queue, whether or not it is active or held here.
     */
    public Optional<QueueEntity> getStoredQueue(final String queueName) {
        return queueService.get(queueName);
    }

    /**
     * This method will create the magazine queue
     *
     * @param queueRequest -> The request for creating the queue
     * @throws IgnisMQException with ErrorCode INVALID_REQUEST if queueRequest is invalid
     * @throws IgnisMQException with ErrorCode QUEUE_ALREADY_EXISTS if queue already exists in the ignisMQMap.
     * @throws Exception        if magazine creation has failed.
     */
    public void createQueue(final CreateQueueRequest queueRequest) throws Exception {
        metrics.time(IgnisMetrics.QUEUE_CREATE, Tags.empty(), () -> doCreateQueue(queueRequest));
    }

    /**
     * This function is to stop the consumers and shovel tasks and remove queue from active queues.
     * <p>
     * Irreversible: there is no way to activate the queue again, and a queue of the same name
     * cannot be created while the deactivated record exists. Stops here at once; other instances
     * stop on their next watcher pass (up to {@link Constants#REFRESH_INTERVAL_IN_MS}), so they may
     * consume until then. Unconsumed messages are not delivered afterwards.
     *
     * @param queueName: Name of the queue to be deleted
     */
    public void deactivateQueue(final String queueName) {
        log.info("Deactivating queue '{}'", queueName);
        synchronized (lockFor(queueName)) {
            final MagazineQueue<?> queue = (MagazineQueue<?>) ignisMQMap.remove(queueName);
            if (Objects.nonNull(queue)) {
                queue.retire();
                queueDepthMetrics.deregister(queueName);

                final int removed = queue.closeMeters();
                log.info("Removed {} meters of queue '{}'", removed, queueName);
            }
        }
        queueService.get(queueName).ifPresent(queueEntity -> {
            if (queueEntity.isActive()) {
                queueService.updateState(queueName, false);
            }
        });
        log.info("Queue '{}' successfully deactivated", queueName);
    }

    /**
     * To create new consumers of a queue.
     *
     * @param queueName -> Name of the queue
     * @param count     -> The number of consumers to be created
     */
    public void increaseConsumers(final String queueName, final int count) {
        final MagazineQueue queue = (MagazineQueue) getQueue(queueName);
        queue.createConsumers(count);
        queueService.updateConcurrency(queueName, queue.getNoOfConsumers());
    }

    /**
     * To stop consumers of main queue.
     *
     * @param queueName -> Name of the queue
     * @param count     -> The number of consumers to be stopped
     */
    public void decreaseConsumers(final String queueName, final int count) {
        final MagazineQueue queue = (MagazineQueue) getQueue(queueName);
        queue.stopConsumers(count);
        queueService.updateConcurrency(queueName, queue.getNoOfConsumers());
    }

    /**
     * To shovel the messages from sideline magazine to main magazine every x seconds.
     * If any queue shoveling config is missed during queue creation then shoveling can be scheduled using this method.
     *
     * @param queueName    -> Name of the queue
     * @param shovelConfig -> Shovel config
     */
    public void scheduleShoveling(final String queueName, @Valid final ShovelConfig shovelConfig) {
        final MagazineQueue queue = (MagazineQueue) getQueue(queueName);
        queue.scheduleShoveling(shovelConfig.getConcurrency(), shovelConfig.getTimeIntervalInSecs());
        queueService.updateShovelConfig(queueName, queue.getNoOfShovelConsumers(),
                shovelConfig.getTimeIntervalInSecs());
    }

    /**
     * Sets or, with null, removes the queue's depth limit. Every instance applies it from the next
     * depth snapshot (within {@code queueDepthMetrics.publishIntervalMs + readIntervalMs}).
     *
     * @throws IgnisMQException INVALID_REQUEST for an invalid limit; QUEUE_NOT_FOUND if the queue
     *                          is not stored or inactive.
     */
    public void updateBackpressure(final String queueName, final Backpressure backpressure) {
        if (Objects.nonNull(backpressure) && !backpressure.isValid()) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.INVALID_REQUEST)
                    .message(ErrorMessage.BACKPRESSURE_VALIDATION_MESSAGE)
                    .build();
        }
        final boolean active = queueService.get(queueName).map(QueueEntity::isActive).orElse(false);
        if (!active) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.QUEUE_NOT_FOUND)
                    .build();
        }
        queueService.updateBackpressure(queueName, backpressure);
        log.info("Queue '{}' backpressure set to {}", queueName, backpressure);
    }

    /**
     * Raises the queue's shard count; it can never be lowered. Rebuilds the queue here at once;
     * other instances rebuild on their next refresh and keep serving the old shards until then.
     *
     * @throws IgnisMQException INVALID_REQUEST unless {@code shards} is above the current count and
     *                          at most {@link Constants#MAX_SHARDS}; QUEUE_NOT_FOUND if not active.
     */
    public void increaseShards(final String queueName, final int shards) {
        final QueueEntity entity = queueService.get(queueName).filter(QueueEntity::isActive)
                .orElseThrow(() -> IgnisMQException.builder().errorCode(ErrorCode.QUEUE_NOT_FOUND).build());
        if (shards <= entity.getShards() || shards > Constants.MAX_SHARDS) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.INVALID_REQUEST)
                    .message(String.format(ErrorMessage.SHARD_INCREASE_FORMAT, entity.getShards(),
                            Constants.MAX_SHARDS))
                    .build();
        }
        final int current = entity.getShards();
        entity.setShards(shards);
        raiseStoredShards(queueName, entity);
        queueService.updateShards(queueName, shards);
        rebuild(queueName, entity);
        log.info("Queue '{}' shards increased from {} to {}", queueName, current, shards);
    }

    public void sweepQueue(final String queueName) {
        final QueueEntity queueEntity = queueService.get(queueName).orElse(null);
        if (Objects.isNull(queueEntity)) {
            log.info("Queue {} doesn't exist", queueName);
            return;
        }
        queueSweeper.sweepQueue(queueName, queueEntity);
    }

    /**
     * Drains consumers and shovels for up to {@code drainTimeoutMs}, then releases everything this
     * manager owns: every scheduled task - consumers, shovels, the queue watcher - and, when the
     * manager created the storage client itself, the client's connection pool. Safe to call more
     * than once. A caller that supplied its own {@link StorageClient} keeps ownership of it.
     */
    public void stop() {
        final long startNanos = System.nanoTime();
        final boolean drained = schedulers.drainAndStop(drainTimeoutMs);
        metrics.timer(IgnisMetrics.DRAIN, Tags.of(IgnisMetrics.TAG_OUTCOME,
                drained ? IgnisMetrics.CLEAN : IgnisMetrics.REASON_TIMEOUT))
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        if (ownsStorageClient && Objects.nonNull(storageClient)) {
            try {
                storageClient.stop();
            } catch (Exception e) {
                log.error("Error while closing the storage client", e);
            }
        }
    }

    public void refreshQueues() {
        try {
            metrics.time(IgnisMetrics.QUEUE_REFRESH, Tags.empty(), this::doRefreshQueues);
        } catch (Exception e) {
            // doRefreshQueues does not throw; the checked signature comes from the timing helper,
            // and refreshQueues has never been a throwing method for its callers.
            throw IgnisMQException.propagate(e);
        }
    }

    /**
     * A queue is created once, anywhere; this is how every other instance finds out and how a
     * deactivation elsewhere takes effect here.
     */
    private void scheduleWatcher() {
        schedulers.getControl().scheduleRepeating(this::refreshQueues,
                Constants.WATCHER_INITIAL_DELAY_IN_MS, Constants.REFRESH_INTERVAL_IN_MS);
    }

    private void scheduleQueueDepth() {
        final QueueDepthMetricsConfig depth = queueDepthMetrics.getConfig();
        schedulers.getControl().scheduleRepeating(queueDepthMetrics::publish,
                Constants.INITIAL_DELAY_IN_MS, depth.getPublishIntervalMs());
        schedulers.getControl().scheduleRepeating(queueDepthMetrics::refresh,
                Constants.INITIAL_DELAY_IN_MS, depth.getReadIntervalMs());
    }

    private MagazineRegistry.QueueMagazines lookupMagazines(final String queueName) {
        final IQueue<?> queue = ignisMQMap.get(queueName);
        if (!(queue instanceof MagazineQueue<?> magazineQueue)) {
            return null;
        }
        return new MagazineRegistry.QueueMagazines(magazineQueue.mainMagazine(),
                magazineQueue.sidelineMagazine(), magazineQueue.deadMagazine());
    }

    private void doCreateQueue(final CreateQueueRequest queueRequest) throws Exception {
        synchronized (lockFor(queueRequest.getName())) {
            storeAndStart(queueRequest);
        }
    }

    private void storeAndStart(final CreateQueueRequest queueRequest) throws Exception {
        validateRequest(queueRequest);
        final long sweepDuration = queueRequest.getSweepDurationInMins() * 60 * 1000L;
        final long handlerTimeout = queueRequest.getHandlerTimeoutInMins() * 60 * 1000L;
        final QueueType queueType = queueRequest.getQueueType();
        final int queueExpiry = queueRequest.queueExpirySeconds();
        final int messageExpiry = queueRequest.getMessageExpiry().toSeconds();
        final int dedupeWindow = Objects.isNull(queueRequest.getDedupe())
                ? 0 : queueRequest.getDedupe().getWindow().toSeconds();
        IQueue<?> queue = createMagazine(
                queueRequest.getName(), queueRequest.getShards(), messageExpiry,
                queueType.metaDataTtl(queueExpiry),
                queueRequest.getConcurrency(), queueRequest.getMessageHandlerType(), queueRequest.getShovelConfig(),
                queueRequest.getBatchingConfig(), sweepDuration, handlerTimeout, queueRequest.getMaxAttempts(),
                queueRequest.getDeliveryProfile(), dedupeWindow
        );

        //Storing the queue details
        queueService.store(
                queueRequest.getName(),
                QueueEntity.builder()
                        .shards(queueRequest.getShards())
                        .queueExpiry(queueExpiry)
                        .messageExpiry(messageExpiry)
                        .queueType(queueType)
                        .maxAttempts(queueRequest.getMaxAttempts())
                        .backpressure(queueRequest.getBackpressure())
                        .dedupeWindow(dedupeWindow)
                        .deliveryProfile(queueRequest.getDeliveryProfile())
                        .concurrency(queueRequest.getConcurrency())
                        .shovelConcurrency(Objects.nonNull(queueRequest.getShovelConfig())
                                ? queueRequest.getShovelConfig().getConcurrency() : -1)
                        .shovelTimeIntervalInSecs(Objects.nonNull(queueRequest.getShovelConfig())
                                ? queueRequest.getShovelConfig().getTimeIntervalInSecs() : -1)
                        .messageHandlerType(queueRequest.getMessageHandlerType())
                        .active(true)
                        .sweepDuration(sweepDuration)
                        .handlerTimeout(handlerTimeout)
                        .createdAt(System.currentTimeMillis())
                        .batchingConfig(queueRequest.getBatchingConfig())
                        .build(),
                // Ephemeral: kept for queueExpiry * 2 (>= queueExpiry + messageExpiry) to avoid name clashes.
                queueType.registryTtl(queueExpiry)
        );
        ignisMQMap.put(queueRequest.getName(), queue);
        log.info("Queue '{}' successfully created", queueRequest.getName());
    }

    private IQueue<?> adoptStored(final String name) {
        final QueueEntity entity = queueService.lookup(name).orElse(null);
        if (Objects.isNull(entity) || !entity.isActive() || QueueRefresher.hasExpired(entity)) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.QUEUE_NOT_FOUND)
                    .build();
        }
        return adopt(name, entity);
    }

    /** Builds a stored queue here unless it is already live; the watcher and getQueue both land here. */
    private IQueue<?> adopt(final String queueName, final QueueEntity entity) {
        synchronized (lockFor(queueName)) {
            final IQueue<?> live = ignisMQMap.get(queueName);
            if (Objects.nonNull(live)) {
                return live;
            }
            final IQueue<?> queue = fromEntity(queueName, entity);
            ignisMQMap.put(queueName, queue);
            log.info("Queue '{}' successfully adopted", queueName);
            return queue;
        }
    }

    /**
     * Raises Magazine's stored count for the queue's stores before the registry says so, so a
     * refused increase (a one-shard queue that still holds messages) changes nothing anywhere.
     */
    private void raiseStoredShards(final String queueName, final QueueEntity entity) {
        final BaseMagazineStorage<String> magazineStorage = storage.accept(new MagazineStorageVisitor(clientId,
                entity.getMessageExpiry(), entity.metaDataTtl(), storageClient, entity.getShards(), farmId,
                metrics.transientStorageRegistry(), entity.getSweepDuration(), magazineConfig, entity.profile()));
        final List<String> stores = new ArrayList<>(List.of(queueName, Utils.getSidelineQueueName(queueName)));
        if (entity.hasDeadMagazine()) {
            stores.add(Utils.getDeadQueueName(queueName));
        }
        stores.forEach(store -> Magazine.<String>builder()
                .baseMagazineStorage(magazineStorage)
                .magazineIdentifier(store)
                .build());
    }

    /**
     * Retires the queue running here, if any, and starts one built from {@code entity}. Its
     * messages stay in storage; consumers of the new queue pick them up.
     */
    private void rebuild(final String queueName, final QueueEntity entity) {
        synchronized (lockFor(queueName)) {
            final MagazineQueue<?> old = (MagazineQueue<?>) ignisMQMap.remove(queueName);
            if (Objects.isNull(old)) {
                return;
            }
            old.retire();
            old.closeMeters();
            ignisMQMap.put(queueName, fromEntity(queueName, entity));
            log.info("Queue '{}' rebuilt with {} shards", queueName, entity.getShards());
        }
    }

    private Object lockFor(final String queueName) {
        return queueLocks[Math.floorMod(queueName.hashCode(), queueLocks.length)];
    }

    private IQueue<?> fromEntity(final String queueName, final QueueEntity entity) {
        final ShovelConfig shovelConfig = entity.getShovelConcurrency() > 0
                && entity.getShovelTimeIntervalInSecs() > 0
                ? ShovelConfig.builder()
                .concurrency(entity.getShovelConcurrency())
                .timeIntervalInSecs(entity.getShovelTimeIntervalInSecs())
                .build()
                : null;
        return createMagazine(queueName, entity.getShards(), entity.getMessageExpiry(),
                entity.metaDataTtl(),
                entity.getConcurrency(), entity.getMessageHandlerType(), shovelConfig,
                entity.getBatchingConfig(), entity.getSweepDuration(),
                // Queues created before the timeout was configurable have no such bin, and read
                // back as 0.
                entity.getHandlerTimeout() > 0
                        ? entity.getHandlerTimeout()
                        : Constants.DEFAULT_HANDLER_TIMEOUT_IN_MINS * 60 * 1000L,
                entity.getMaxAttempts(), entity.profile(), entity.getDedupeWindow());
    }

    private static IgnisMetrics buildMetrics(final MeterRegistry meterRegistry, final IgnisMQSettings settings) {
        return new IgnisMetrics(Objects.requireNonNull(meterRegistry, "Meter registry is required."),
                settings.isMetricsEnabled(), !settings.isPerQueueStorageMetrics());
    }

    private IgnisSchedulers buildSchedulers(final int workerThreads) {
        final IgnisSchedulers built = new IgnisSchedulers(workerThreads);
        built.bindTo(metrics);
        return built;
    }

    private StorageClient buildStorageClient() {
        return storage.accept(aerospikeStorage ->
                new AerospikeStoreClient(aerospikeStorage.getConfiguration()));
    }

    private void doRefreshQueues() {
        if (messageHandlers.isEmpty()) {
            log.info("No message handlers registered, so queue refreshing is not possible, gracefully ignoring.");
            return;
        }
        queueRefresher.refresh();
    }

    private <M> IQueue<M> createMagazine(final String queueName,
                                         final int queueShards,
                                         final int recordTtlInSeconds,
                                         final int metaDataTtlInSeconds,
                                         final int concurrency,
                                         final String messageHandlerType,
                                         final ShovelConfig shovelConfig,
                                         final BatchingConfig batchingConfig,
                                         final long sweepDurationInMillis,
                                         final long handlerTimeoutInMillis,
                                         final int maxAttempts,
                                         final DeliveryProfile deliveryProfile,
                                         final int dedupeWindowSeconds) {
        if (!messageHandlers.containsKey(messageHandlerType)) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.INVALID_MESSAGE_HANDLER)
                    .message(ErrorMessage.MESSAGE_HANDLER_NOT_REGISTERED)
                    .build();
        }

        return new MagazineQueue<M>(
                clientId, farmId, queueName, queueShards, recordTtlInSeconds, metaDataTtlInSeconds,
                storageClient, storage, concurrency, messageHandlers.get(messageHandlerType).getValue(),
                shovelConfig, mapper, messageHandlers.get(messageHandlerType).getKey(),
                batchingConfig, sweepDurationInMillis, handlerTimeoutInMillis, schedulers.getWorker(),
                schedulers.getHandler(), meterRegistry, metrics, consumerConfig, magazineConfig, maxAttempts,
                () -> queueDepthMetrics.stat(queueName), deliveryProfile, dedupeWindowSeconds
        );
    }

    private QueueService buildQueueService(final RegistryConfig registry) {
        return storage.accept(aerospikeStorage -> new AerospikeQueueService(
                (IAerospikeClient) storageClient.getClient(),
                registry,
                aerospikeStorage.getNamespace(),
                clientId,
                farmId));
    }

    private void validateRequest(final CreateQueueRequest queueRequest) {
        if (!queueRequest.isValid()) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.INVALID_REQUEST)
                    .message(ErrorMessage.QUEUE_EXPIRY_VALIDATION_MESSAGE)
                    .build();
        }

        if (ignisMQMap.containsKey(queueRequest.getName()) || queueService.exists(queueRequest.getName())) {
            throw IgnisMQException.builder()
                    .errorCode(ErrorCode.QUEUE_ALREADY_EXISTS)
                    .build();
        }
    }

    /**
     * The manager owns the live queue set, so a refresh pass goes through this rather than the map.
     */
    private final class ManagedQueues implements QueueRefresher.QueueLifecycle {

        @Override
        public Set<String> liveQueueNames() {
            return Set.copyOf(ignisMQMap.keySet());
        }

        @Override
        public RefreshableQueue queue(final String queueName) {
            final IQueue<?> queue = ignisMQMap.get(queueName);
            return queue instanceof RefreshableQueue refreshable ? refreshable : null;
        }

        @Override
        public void adopt(final String queueName, final QueueEntity entity) {
            IgnisMQManager.this.adopt(queueName, entity);
        }

        @Override
        public void deactivate(final String queueName) {
            deactivateQueue(queueName);
        }

        @Override
        public void rebuild(final String queueName, final QueueEntity entity) {
            IgnisMQManager.this.rebuild(queueName, entity);
        }
    }
}
