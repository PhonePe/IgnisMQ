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

import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.config.ConsumerConfig;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.OptionalInt;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

class PollBackoffTest {

    private static final ConsumerConfig CONSUMER = ConsumerConfig.builder().build();

    @Test
    void pauseLastsTheConfiguredPollPeriods() {
        final PollBackoff backoff = new PollBackoff(
                ConsumerConfig.builder().busyPauseMinTicks(1).busyPauseMaxTicks(1).build(), DeliveryProfile.STANDARD);
        assertFalse(backoff.paused(OptionalInt.empty()));
        backoff.pause();
        assertTrue(backoff.paused(OptionalInt.empty()));
        await().atMost(Duration.ofMillis(1_500L)).until(() -> !backoff.paused(OptionalInt.empty()));
    }

    @Test
    void idlePauseStartsAtOnePollPeriodDoublesToTheCapAndEscalatesOncePerPause() {
        final PollBackoff backoff = new PollBackoff(CONSUMER, DeliveryProfile.LOW_LATENCY);
        backoff.idle();
        backoff.idle(); // a second consumer reporting the same pause does not escalate
        assertTrue(backoff.paused(OptionalInt.empty()));
        await().atMost(Duration.ofMillis(500L)).until(() -> !backoff.paused(OptionalInt.empty()));
        backoff.idle(); // 500 ms
        await().atMost(Duration.ofMillis(900L)).until(() -> !backoff.paused(OptionalInt.empty()));
        backoff.idle(); // 1 s, the cap
        await().atMost(Duration.ofMillis(1_400L)).until(() -> !backoff.paused(OptionalInt.empty()));
        backoff.idle(); // 2 s, capped at 1 s
        final long start = System.currentTimeMillis();
        await().atMost(Duration.ofMillis(2_000L)).until(() -> !backoff.paused(OptionalInt.empty()));
        final long paused = System.currentTimeMillis() - start;
        assertTrue(paused >= 900L && paused < 1_400L, "paused " + paused + " ms");
    }

    @Test
    void wakeEndsAnIdlePauseButNotABusyOne() {
        final PollBackoff backoff = new PollBackoff(CONSUMER, DeliveryProfile.STANDARD);
        backoff.idle();
        assertFalse(backoff.paused(OptionalInt.of(1)));
        backoff.idle();
        backoff.pause();
        backoff.wake();
        assertTrue(backoff.paused(OptionalInt.empty()));
    }

    @Test
    void invalidTicksAreRejected() {
        final ConsumerConfig zeroMin = ConsumerConfig.builder().busyPauseMinTicks(0).build();
        final ConsumerConfig maxBelowMin = ConsumerConfig.builder().busyPauseMinTicks(3).busyPauseMaxTicks(2).build();
        assertThrows(IllegalArgumentException.class, () -> new PollBackoff(zeroMin, DeliveryProfile.STANDARD));
        assertThrows(IllegalArgumentException.class, () -> new PollBackoff(maxBelowMin, DeliveryProfile.STANDARD));
    }

    @Test
    void warningIsRateLimitedAndCountsWhatItSuppressed() {
        final PollBackoff backoff = new PollBackoff(CONSUMER, DeliveryProfile.STANDARD);
        assertEquals(0, backoff.warnable());
        assertEquals(-1, backoff.warnable());
        assertEquals(-1, backoff.warnable());
    }
}
