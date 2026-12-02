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

package com.phonepe.ignis.consumer;

import com.phonepe.ignis.config.ConsumerConfig;
import com.phonepe.ignis.utils.Constants;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-queue poll pause, shared by all consumers of one queue on this instance.
 * <p>
 * A transient storage failure (KEY_BUSY, timeout, overload, retries exhausted) pauses the queue's
 * polls for a random number of consumer ticks ({@link ConsumerConfig}), so consumers stop
 * hammering a hot record in lockstep.
 */
public final class PollBackoff {

    private final long minPauseMs;
    private final long maxPauseMs;
    private final AtomicLong resumeAt = new AtomicLong();
    private final AtomicLong nextWarnAt = new AtomicLong();
    private final AtomicInteger suppressed = new AtomicInteger();

    public PollBackoff(final ConsumerConfig config) {
        if (config.getBusyPauseMinTicks() < 1 || config.getBusyPauseMaxTicks() < config.getBusyPauseMinTicks()) {
            throw new IllegalArgumentException("busyPause ticks must satisfy 1 <= min <= max");
        }
        this.minPauseMs = (long) config.getBusyPauseMinTicks() * Constants.DELAY_PERIOD_IN_MS;
        this.maxPauseMs = (long) config.getBusyPauseMaxTicks() * Constants.DELAY_PERIOD_IN_MS;
    }

    public boolean paused() {
        return System.currentTimeMillis() < resumeAt.get();
    }

    void pause() {
        resumeAt.set(System.currentTimeMillis()
                + ThreadLocalRandom.current().nextLong(minPauseMs, maxPauseMs + 1));
    }

    /**
     * @return -1 when the warning should stay quiet, else the number of failures suppressed since
     * the last warning.
     */
    int warnable() {
        final long now = System.currentTimeMillis();
        final long due = nextWarnAt.get();
        if (now < due || !nextWarnAt.compareAndSet(due, now + Constants.BUSY_WARN_INTERVAL_IN_MS)) {
            suppressed.incrementAndGet();
            return -1;
        }
        return suppressed.getAndSet(0);
    }
}
