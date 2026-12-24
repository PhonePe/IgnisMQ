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

package com.phonepe.ignis.common;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DeliveryProfileTest {

    @Test
    void eachProfileTradesLatencyForReads() {
        assertProfile(DeliveryProfile.LOW_LATENCY, 250L, 1_000L, 2);
        assertProfile(DeliveryProfile.STANDARD, 1_000L, 32_000L, 8);
        assertProfile(DeliveryProfile.BACKGROUND, 5_000L, 60_000L, 30);
    }

    @Test
    void anUnsetProfileIsStandard() {
        assertEquals(DeliveryProfile.STANDARD, DeliveryProfile.orDefault(null));
        assertEquals(DeliveryProfile.BACKGROUND, DeliveryProfile.orDefault(DeliveryProfile.BACKGROUND));
    }

    private static void assertProfile(final DeliveryProfile profile, final long pollPeriodMs,
                                      final long idleMaxPauseMs, final int activeShardRefreshSeconds) {
        assertEquals(pollPeriodMs, profile.getPollPeriodMs());
        assertEquals(idleMaxPauseMs, profile.getIdleMaxPauseMs());
        assertEquals(activeShardRefreshSeconds, profile.getActiveShardRefreshSeconds());
    }
}
