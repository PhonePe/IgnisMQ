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

import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.exception.ErrorCode;
import com.phonepe.ignis.exception.IgnisMQException;
import com.phonepe.ignis.metric.QueueMeters;
import com.phonepe.ignis.metric.QueueStat;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Backpressure on publish, decided from the leader's depth snapshot held in memory; reads no storage.
 * A queue missing from the snapshot, or without a limit, is never refused.
 */
@Slf4j
@RequiredArgsConstructor
final class PublishGuard {
    static final long WARN_LOG_INTERVAL_MS = 60_000L;

    private final String queueName;
    private final Supplier<QueueStat> snapshot;
    private final QueueMeters meters;
    private final LongSupplier clock;
    private final AtomicLong lastWarnLog = new AtomicLong();

    /** @throws IgnisMQException {@link ErrorCode#QUEUE_FULL} when the queue is at its max depth. */
    void check() {
        final QueueStat stat = snapshot.get();
        if (Objects.isNull(stat) || Objects.isNull(stat.getBackpressure())) {
            return;
        }
        final Backpressure backpressure = stat.getBackpressure();
        final long depth = stat.depth();
        switch (backpressure.state(depth)) {
            case FULL -> {
                meters.publishRejected();
                throw IgnisMQException.builder()
                        .errorCode(ErrorCode.QUEUE_FULL)
                        .message(String.format("Queue %s is full: depth %d, max depth %d", queueName, depth,
                                backpressure.getMaxDepth()))
                        .build();
            }
            case WARN -> {
                meters.publishDepthWarn();
                warnRateLimited(depth, backpressure);
            }
            case OK -> {
            }
        }
    }

    private void warnRateLimited(final long depth, final Backpressure backpressure) {
        final long now = clock.getAsLong();
        final long last = lastWarnLog.get();
        if (now - last >= WARN_LOG_INTERVAL_MS && lastWarnLog.compareAndSet(last, now)) {
            log.warn("Queue {} is at {}% of its max depth: depth {}, max depth {}", queueName,
                    depth * 100 / backpressure.getMaxDepth(), depth, backpressure.getMaxDepth());
        }
    }
}
