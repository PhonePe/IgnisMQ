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

import static org.junit.jupiter.api.Assertions.*;

class PollBackoffTest {

    @Test
    void pauseLastsTheConfiguredTicks() throws InterruptedException {
        final PollBackoff backoff = new PollBackoff(
                ConsumerConfig.builder().busyPauseMinTicks(1).busyPauseMaxTicks(1).build());
        assertFalse(backoff.paused());
        backoff.pause();
        assertTrue(backoff.paused());
        Thread.sleep(Constants.DELAY_PERIOD_IN_MS + 50L);
        assertFalse(backoff.paused());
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
