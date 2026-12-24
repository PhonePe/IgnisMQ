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

import com.phonepe.ignis.config.ConsumerConfig;
import com.phonepe.ignis.config.MagazineConfig;
import com.phonepe.ignis.config.QueueDepthMetricsConfig;
import com.phonepe.ignis.config.RegistryConfig;
import com.phonepe.ignis.config.SweeperConfig;
import com.phonepe.ignis.utils.Constants;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

/** Tunables for an {@link IgnisMQManager}. Everything here has a working default. */
@Value
@Builder(toBuilder = true)
@Jacksonized
public class IgnisMQSettings {

    /**
     * Ceiling on threads running consumers and shovels, and on those running message handlers. Size
     * it as concurrently-active queues x their concurrency, not total configured consumers. A
     * queue's {@code concurrency} is a target rather than a guarantee.
     */
    @Builder.Default
    int workerThreads = Constants.DEFAULT_WORKER_THREADS;

    /**
     * Makes every {@code ignismq.*} meter a no-op when false, and Magazine's {@code magazine.*}
     * meters with it - a caller cannot be asked to configure a dependency they never chose.
     */
    @Builder.Default
    boolean metricsEnabled = Constants.DEFAULT_METRICS_ENABLED;

    /**
     * Keep Magazine's {@code magazine.*} meters per queue. Off by default: folded into
     * {@code magazine=main}/{@code sideline}. {@code ignismq.*} meters are per queue either way.
     */
    @Builder.Default
    boolean perQueueStorageMetrics = false;

    /** Queue registry caching and retries. */
    @Builder.Default
    RegistryConfig registry = RegistryConfig.builder().build();

    /** Consumer polling, e.g. the pause after a transient storage failure. */
    @Builder.Default
    ConsumerConfig consumer = ConsumerConfig.builder().build();

    @Builder.Default
    MagazineConfig magazine = MagazineConfig.builder().build();

    /** Queue depth: leader-computed, shared snapshot; see {@link QueueDepthMetricsConfig}. */
    @Builder.Default
    QueueDepthMetricsConfig queueDepthMetrics = QueueDepthMetricsConfig.builder().build();

    /** How often the leader sweeps for messages abandoned by a dead consumer. */
    @Builder.Default
    SweeperConfig sweeper = SweeperConfig.builder().build();

    /** On stop, how long consumers may finish claimed messages before being interrupted. */
    @Builder.Default
    long drainTimeoutMs = Constants.DEFAULT_DRAIN_TIMEOUT_IN_MS;

    public static IgnisMQSettings defaults() {
        return IgnisMQSettings.builder().build();
    }
}
