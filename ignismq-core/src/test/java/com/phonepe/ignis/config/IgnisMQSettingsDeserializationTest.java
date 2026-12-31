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

package com.phonepe.ignis.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.ignis.IgnisMQSettings;
import com.phonepe.magazine.entity.MetadataMode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Settings are bound from application config (YAML via Jackson), so partial input must keep defaults. */
class IgnisMQSettingsDeserializationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void partialInputKeepsBuilderDefaults() throws Exception {
        String json = "{"
                + "\"registry\":{\"cacheMs\":5000},"
                + "\"consumer\":{\"busyPauseMaxTicks\":3},"
                + "\"sweeper\":{\"periodMs\":300000},"
                + "\"magazine\":{\"metadataMode\":\"POINTERS_AND_COUNTERS\",\"retry\":{\"maxAttempts\":3}}"
                + "}";

        IgnisMQSettings settings = MAPPER.readValue(json, IgnisMQSettings.class);
        IgnisMQSettings defaults = IgnisMQSettings.defaults();

        // Top-level fields not in the input.
        assertEquals(defaults.getWorkerThreads(), settings.getWorkerThreads());
        assertEquals(defaults.isMetricsEnabled(), settings.isMetricsEnabled());
        assertEquals(defaults.isPerQueueStorageMetrics(), settings.isPerQueueStorageMetrics());
        assertEquals(defaults.getQueueDepthMetrics(), settings.getQueueDepthMetrics());

        // Nested: set fields bind, missing fields keep their defaults.
        assertEquals(5000L, settings.getRegistry().getCacheMs());
        assertEquals(defaults.getRegistry().getMaxAttempts(), settings.getRegistry().getMaxAttempts());
        assertEquals(defaults.getRegistry().getRetryMinDelayMs(), settings.getRegistry().getRetryMinDelayMs());
        assertEquals(defaults.getRegistry().getRetryMaxDelayMs(), settings.getRegistry().getRetryMaxDelayMs());

        assertEquals(3, settings.getConsumer().getBusyPauseMaxTicks());
        assertEquals(defaults.getConsumer().getBusyPauseMinTicks(), settings.getConsumer().getBusyPauseMinTicks());

        assertEquals(300_000L, settings.getSweeper().getPeriodMs());
        assertEquals(defaults.getSweeper().getInitialDelayMs(), settings.getSweeper().getInitialDelayMs());

        MagazineConfig magazine = settings.getMagazine();
        assertEquals(MetadataMode.POINTERS_AND_COUNTERS, magazine.getMetadataMode());
        assertEquals(3, magazine.getRetry().getMaxAttempts());
        assertEquals(defaults.getMagazine().getActiveShardRefreshJitterPercent(),
                magazine.getActiveShardRefreshJitterPercent());
        assertEquals(defaults.getMagazine().isFireHistoryEnabled(), magazine.isFireHistoryEnabled());
        assertEquals(defaults.getMagazine().getFireHistoryEntries(), magazine.getFireHistoryEntries());
        assertEquals(defaults.getMagazine().getInFlightWriteWaitMs(), magazine.getInFlightWriteWaitMs());
    }

    @Test
    void emptyInputEqualsDefaults() throws Exception {
        assertEquals(IgnisMQSettings.defaults(), MAPPER.readValue("{}", IgnisMQSettings.class));
    }
}
