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

import com.phonepe.ignis.utils.Constants;
import com.phonepe.magazine.entity.MagazineSettings;
import com.phonepe.magazine.entity.MetadataMode;
import com.phonepe.magazine.impl.aerospike.AerospikeRetryConfig;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

/**
 * Magazine storage tuning for every queue of a manager. Defaults are the recommended values;
 * Magazine validates them when a queue's storage is built.
 */
@Value
@Builder(toBuilder = true)
@Jacksonized
public class MagazineConfig {

    @Builder.Default
    int activeShardRefreshSeconds = MagazineSettings.DEFAULT_ACTIVE_SHARD_REFRESH_SECONDS;

    @Builder.Default
    int activeShardRefreshJitterPercent = MagazineSettings.DEFAULT_ACTIVE_SHARD_REFRESH_JITTER_PERCENT;

    @Builder.Default
    boolean fireHistoryEnabled = true;

    @Builder.Default
    int fireHistoryEntries = Constants.FIRE_HISTORY_ENTRIES;

    @Builder.Default
    long inFlightWriteWaitMs = MagazineSettings.DEFAULT_IN_FLIGHT_WRITE_WAIT_MS;

    @Builder.Default
    AerospikeRetryConfig retry = new AerospikeRetryConfig();

    @Builder.Default
    MetadataMode metadataMode = MetadataMode.POINTERS_ONLY;

    /** Deletes leave tombstones. Enterprise Edition only: set false on Community Edition. */
    @Builder.Default
    boolean durableDelete = true;
}
