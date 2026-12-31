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

package com.phonepe.ignis.storage;

import com.aerospike.client.IAerospikeClient;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.config.MagazineConfig;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.Utils;
import com.phonepe.magazine.core.BaseMagazineStorage;
import com.phonepe.magazine.entity.MagazineScope;
import com.phonepe.magazine.entity.MagazineSettings;
import com.phonepe.magazine.impl.aerospike.AerospikeStorageConfig;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.AllArgsConstructor;

/**
 * Builds the Magazine storage every ignisMQ magazine sits on, from a queue's stored configuration.
 * <p>
 * Lives here rather than nested in {@code MagazineQueue} because the sweeper needs it too, and a
 * queue type owning the storage recipe made the sweep package depend back on the queue - a genuine
 * package cycle, caught by the architecture rules.
 */
@AllArgsConstructor
public final class MagazineStorageVisitor implements StorageVisitor<BaseMagazineStorage<String>> {
    private final String clientId;
    private final int recordTtlInSeconds;
    private final int metaDataTtlInSeconds;
    private final StorageClient client;
    private final int shards;
    private final String farmId;
    private final MeterRegistry meterRegistry;
    private final long sweepDurationInMillis;
    private final MagazineConfig config;
    private final DeliveryProfile profile;

    @Override
    public BaseMagazineStorage<String> visit(final AerospikeStorage storage) {
        return com.phonepe.magazine.impl.aerospike.AerospikeStorage.<String>builder()
                .clazz(String.class)
                .storageConfig(AerospikeStorageConfig.builder()
                        .dataSetName(Utils.getMagazineSet(clientId, Constants.AEROSPIKE_DATA_SET))
                        .metaSetName(Utils.getMagazineSet(clientId, Constants.AEROSPIKE_META_SET))
                        .namespace(storage.getNamespace())
                        .shards(shards)
                        // The registry's count is the target: a higher one raises Magazine's
                        // stored count; a lower one is ignored, as shards never decrease.
                        .allowShardIncrease(true)
                        .recordTtl(recordTtlInSeconds)
                        .metaDataTtl(metaDataTtlInSeconds)
                        .retry(config.getRetry())
                        .durableDelete(config.isDurableDelete())
                        .settings(MagazineSettings.builder()
                                // Creation-time only: Magazine persists the mode with a new magazine
                                // and an existing one keeps its own, whatever is passed here.
                                .metadataMode(config.getMetadataMode())
                                .activeShardRefreshSeconds(profile.getActiveShardRefreshSeconds())
                                .activeShardRefreshJitterPercent(config.getActiveShardRefreshJitterPercent())
                                // Delivery-time watermarking: checkpoints are written from Magazine's
                                // own active-shard refresh, so every magazine ignisMQ builds records them.
                                .fireHistoryEnabled(config.isFireHistoryEnabled())
                                .fireHistoryWindowSeconds(Utils.fireHistoryWindowSeconds(sweepDurationInMillis))
                                .fireHistoryEntries(config.getFireHistoryEntries())
                                .inFlightWriteWaitMs(config.getInFlightWriteWaitMs())
                                .build())
                        .build())
                .aerospikeClient((IAerospikeClient) client.getClient())
                .enableDeDupe(false)
                .farmId(farmId)
                .scope(MagazineScope.LOCAL)
                .clientId(clientId)
                .meterRegistry(meterRegistry)
                .build();
    }
}
