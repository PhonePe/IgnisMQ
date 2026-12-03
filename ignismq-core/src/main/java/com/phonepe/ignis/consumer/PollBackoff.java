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

import java.util.OptionalInt;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Per-queue poll pause, shared by all consumers of one queue on this instance.
 * <p>
 * A transient storage failure (KEY_BUSY, timeout, overload, retries exhausted) pauses the queue's
 * polls for a random number of consumer ticks ({@link ConsumerConfig}), so consumers stop
 * hammering a hot record in lockstep.
 * <p>
 * A queue that finds nothing to fire backs off too: 1 s, doubling to
 * {@link ConsumerConfig#getIdleMaxPauseMs()}. Magazine refreshes active shards only on a fire, so
 * this also slows the idle refresh reads. Woken by a delivered message, a local publish or a cached
 * active-shard count above 0; the idle poll itself triggers that refresh, so data published
 * elsewhere is seen within about one cap. Never reports a queue empty; it only delays the next look.
 */
public final class PollBackoff {

    private final long minPauseMs;
    private final long maxPauseMs;
    private final long idleMaxPauseMs;
    private final AtomicLong resumeAt = new AtomicLong();
    private final AtomicLong idleUntil = new AtomicLong();
    private final AtomicLong idleStepMs = new AtomicLong();
    private final AtomicLong nextWarnAt = new AtomicLong();
    private final AtomicInteger suppressed = new AtomicInteger();

    public PollBackoff(final ConsumerConfig config) {
        if (config.getBusyPauseMinTicks() < 1 || config.getBusyPauseMaxTicks() < config.getBusyPauseMinTicks()) {
            throw new IllegalArgumentException("busyPause ticks must satisfy 1 <= min <= max");
        }
        if (config.getIdleMaxPauseMs() < 0) {
            throw new IllegalArgumentException("idleMaxPauseMs must be >= 0");
        }
        this.idleMaxPauseMs = config.getIdleMaxPauseMs();
        this.minPauseMs = (long) config.getBusyPauseMinTicks() * Constants.DELAY_PERIOD_IN_MS;
        this.maxPauseMs = (long) config.getBusyPauseMaxTicks() * Constants.DELAY_PERIOD_IN_MS;
    }

    /**
     * @param activeShards Magazine's cached active-shard count; above 0 ends an idle pause.
     */
    public boolean paused(final OptionalInt activeShards) {
        if (activeShards.isPresent() && activeShards.getAsInt() > 0) {
            wake();
        }
        final long now = System.currentTimeMillis();
        return now < resumeAt.get() || now < idleUntil.get();
    }

    /** Ends an idle pause; a busy pause stands. */
    public void wake() {
        if (idleStepMs.get() != 0) {
            idleStepMs.set(0);
            idleUntil.set(0);
        }
    }

    /** A run found nothing to fire. Escalates once per pause, however many consumers report it. */
    synchronized void idle() {
        final long now = System.currentTimeMillis();
        if (idleMaxPauseMs == 0 || now < idleUntil.get()) {
            return;
        }
        final long step = Math.min(idleMaxPauseMs, Math.max(Constants.DELAY_PERIOD_IN_MS, idleStepMs.get() * 2));
        idleStepMs.set(step);
        idleUntil.set(now + step);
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
