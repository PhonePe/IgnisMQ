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
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.metric.QueueMeters;
import com.phonepe.ignis.metric.QueueStat;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PublishGuardTest {

    private static final Backpressure LIMIT = Backpressure.builder().maxDepth(100).warnAtPct(70).build();

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AtomicReference<QueueStat> stat = new AtomicReference<>();
    private final PublishGuard guard = new PublishGuard("Q", stat::get,
            new QueueMeters(new IgnisMetrics(registry), "Q"), System::currentTimeMillis);

    @Test
    void aQueueMissingFromTheSnapshotOrWithoutALimitIsNeverRefused() {
        assertDoesNotThrow(guard::check);
        stat.set(depth(1_000, null));
        assertDoesNotThrow(guard::check);
        assertEquals(0, count(IgnisMetrics.PUBLISH_REJECTED) + count(IgnisMetrics.PUBLISH_DEPTH_WARN));
    }

    @Test
    void belowTheWarnThresholdNothingIsRecorded() {
        stat.set(depth(69, LIMIT));
        guard.check();
        assertEquals(0, count(IgnisMetrics.PUBLISH_DEPTH_WARN));
    }

    @Test
    void fromTheWarnThresholdEveryPublishIsCountedButAccepted() {
        stat.set(depth(70, LIMIT));
        guard.check();
        guard.check();
        assertEquals(2, count(IgnisMetrics.PUBLISH_DEPTH_WARN));
    }

    @Test
    void atMaxDepthPublishIsRejectedWithQueueFull() {
        stat.set(QueueStat.builder().name("Q").unConsumed(60).sidelined(30).dead(10).backpressure(LIMIT).build());

        final IgnisMQException e = assertThrows(IgnisMQException.class, guard::check);

        assertEquals(ErrorCode.QUEUE_FULL, e.getErrorCode());
        assertEquals(1, count(IgnisMetrics.PUBLISH_REJECTED));
    }

    private static QueueStat depth(final long pending, final Backpressure backpressure) {
        return QueueStat.builder().name("Q").unConsumed(pending).backpressure(backpressure).build();
    }

    private double count(final String name) {
        return registry.find(name).counters().stream().mapToDouble(c -> c.count()).sum();
    }
}
