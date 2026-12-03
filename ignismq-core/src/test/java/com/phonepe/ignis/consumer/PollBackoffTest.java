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
import org.junit.jupiter.api.Test;

import java.util.OptionalInt;

import static org.junit.jupiter.api.Assertions.*;

class PollBackoffTest {

    @Test
    void pauseLastsTheConfiguredTicks() throws InterruptedException {
        final PollBackoff backoff = new PollBackoff(
                ConsumerConfig.builder().busyPauseMinTicks(1).busyPauseMaxTicks(1).build());
        assertFalse(backoff.paused(OptionalInt.empty()));
        backoff.pause();
        assertTrue(backoff.paused(OptionalInt.empty()));
        Thread.sleep(Constants.DELAY_PERIOD_IN_MS + 50L);
        assertFalse(backoff.paused(OptionalInt.empty()));
    }

    @Test
    void idlePauseDoublesUpToTheCapAndEscalatesOncePerPause() throws InterruptedException {
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().idleMaxPauseMs(1_500L).build());
        backoff.idle();
        backoff.idle(); // a second consumer reporting the same pause does not escalate
        assertTrue(backoff.paused(OptionalInt.empty()));
        Thread.sleep(Constants.DELAY_PERIOD_IN_MS + 50L);
        assertFalse(backoff.paused(OptionalInt.empty()));
        backoff.idle(); // 2 s, capped at 1.5 s
        Thread.sleep(1_000L);
        assertTrue(backoff.paused(OptionalInt.empty()));
        Thread.sleep(600L);
        assertFalse(backoff.paused(OptionalInt.empty()));
    }

    @Test
    void wakeEndsAnIdlePauseButNotABusyOne() {
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build());
        backoff.idle();
        assertFalse(backoff.paused(OptionalInt.of(1)));
        backoff.idle();
        backoff.pause();
        backoff.wake();
        assertTrue(backoff.paused(OptionalInt.empty()));
    }

    @Test
    void idleBackoffCanBeDisabled() {
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().idleMaxPauseMs(0).build());
        backoff.idle();
        assertFalse(backoff.paused(OptionalInt.empty()));
        assertThrows(IllegalArgumentException.class, () -> new PollBackoff(
                ConsumerConfig.builder().idleMaxPauseMs(-1).build()));
    }

    @Test
    void invalidTicksAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new PollBackoff(
                ConsumerConfig.builder().busyPauseMinTicks(0).build()));
        assertThrows(IllegalArgumentException.class, () -> new PollBackoff(
                ConsumerConfig.builder().busyPauseMinTicks(3).busyPauseMaxTicks(2).build()));
    }

    @Test
    void warningIsRateLimitedAndCountsWhatItSuppressed() {
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build());
        assertEquals(0, backoff.warnable());
        assertEquals(-1, backoff.warnable());
        assertEquals(-1, backoff.warnable());
    }
}
