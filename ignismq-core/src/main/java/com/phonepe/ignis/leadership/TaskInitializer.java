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

package com.phonepe.ignis.leadership;

import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.LoadBalancer;
import com.phonepe.ignis.common.MagazineRegistry;
import com.phonepe.ignis.config.MagazineConfig;
import com.phonepe.ignis.config.SweeperConfig;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.scheduler.IgnisSchedulerCommands;
import com.phonepe.ignis.scheduler.ScheduledTask;
import com.phonepe.ignis.service.QueueService;
import com.phonepe.ignis.storage.BaseStorage;
import com.phonepe.ignis.sweep.QueueSweeper;
import com.phonepe.ignis.sweep.SweepTarget;
import com.phonepe.ignis.sweep.Sweeper;
import com.phonepe.ignis.utils.Constants;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.Set;

/**
 * @author shantanu.tiwari
 * Created on 14/03/22
 */
@Slf4j
public class TaskInitializer {
    private final MagazineConfig magazineConfig;
    private final SweeperConfig sweeperConfig;
    private final CuratorFramework curatorFramework;
    private final QueueService queueService;
    private final String clientId;
    private final BaseStorage storage;
    private final StorageClient client;
    private final AtomicReference<LeaderElector> leaderElector = new AtomicReference<>();
    private ScheduledTask sweeperTask;
    private final String farmId;
    private final IgnisSchedulerCommands scheduler;
    /**
     * True when this initializer created the scheduler and must therefore shut it down.
     */
    private final boolean ownsScheduler;
    private final MagazineRegistry magazineRegistry;
    private final IgnisMetrics metrics;

    public TaskInitializer(final CuratorFramework curatorFramework,
                           final QueueService queueService,
                           final String clientId,
                           final BaseStorage storage,
                           final StorageClient client,
                           final String farmId,
                           final IgnisMetrics metrics,
                           final IgnisSchedulerCommands scheduler,
                           final MagazineRegistry magazineRegistry,
                           final MagazineConfig magazineConfig,
                           final SweeperConfig sweeperConfig) {
        if (sweeperConfig.getPeriodMs() < Constants.MIN_SWEEPER_PERIOD_IN_MS || sweeperConfig.getInitialDelayMs() < 0) {
            throw new IllegalArgumentException("sweeper.periodMs must be >= " + Constants.MIN_SWEEPER_PERIOD_IN_MS
                    + " and sweeper.initialDelayMs >= 0");
        }
        this.sweeperConfig = sweeperConfig;
        this.magazineRegistry = magazineRegistry;
        this.magazineConfig = Objects.requireNonNull(magazineConfig, "magazineConfig");
        this.ownsScheduler = Objects.isNull(scheduler);
        // Standalone, this is the control plane in its own right, so it gets the control pool's
        // fixed shape rather than a growable worker pool it would never grow.
        this.scheduler = ownsScheduler
                ? new IgnisSchedulerCommands("ignismq-control", Constants.SCHEDULER_CONTROL_THREADS,
                Constants.SCHEDULER_CONTROL_THREADS)
                : scheduler;
        this.curatorFramework = curatorFramework;
        this.queueService = queueService;
        this.clientId = clientId;
        this.storage = storage;
        this.client = client;
        this.farmId = farmId;
        this.metrics = Objects.requireNonNull(metrics, "Metrics are required.");
    }

    public void start() throws Exception {
        if (Objects.nonNull(leaderElector.get())) {
            log.info("Already initialised... Gracefully ignoring...");
            return;
        }

        final Sweeper sweeper = new Sweeper(queueService, new QueueSweeper(queueService,
                new SweepTarget(clientId, farmId, storage, client), metrics, magazineRegistry, magazineConfig));
        final Map<Integer, Set<LoadBalancer>> workers = Map.of(1, Set.of(sweeper));
        final LeaderElector elector = new LeaderElector(clientId, curatorFramework, workers);
        leaderElector.set(elector);
        elector.start();
        scheduleSweeperTask(sweeper);
    }

    public boolean isLeader() {
        final LeaderElector elector = leaderElector.get();
        return Objects.nonNull(elector) && elector.isLeader();
    }

    /**
     * Safe to call without a preceding {@link #start()}, and safe to call twice: a framework
     * lifecycle will invoke stop even when startup failed part way through.
     */
    public void stop() {
        if (Objects.nonNull(sweeperTask)) {
            scheduler.cancelRepeating(sweeperTask);
            sweeperTask = null;
        }
        if (ownsScheduler) {
            scheduler.stop();
        }
        final LeaderElector elector = leaderElector.getAndSet(null);
        if (Objects.isNull(elector)) {
            log.info("Task initializer was never started, nothing to stop.");
            return;
        }
        elector.stop();
    }

    private void scheduleSweeperTask(final Sweeper sweeper) {
        sweeperTask = scheduler.scheduleRepeating(sweeper,
                sweeperConfig.getInitialDelayMs(), sweeperConfig.getPeriodMs());
    }
}
