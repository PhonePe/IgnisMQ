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

import com.aerospike.client.Record;
import com.aerospike.client.policy.ScanPolicy;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.config.MagazineConfig;
import com.phonepe.ignis.util.AerospikeTestBase;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.Utils;
import com.aerospike.client.Info;
import com.aerospike.client.cluster.Node;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.core.BaseMagazineStorage;
import com.phonepe.magazine.entity.MetadataMode;
import com.phonepe.magazine.impl.aerospike.common.AerospikeConstants;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MagazineStorageVisitorTest extends AerospikeTestBase {

    @Test
    void newQueuesArePointersOnlyByDefault() {
        loadOne(MagazineConfig.builder().build(), "POINTERS_Q");
        assertEquals(0, metadataRecordsWith(AerospikeConstants.LOAD_COUNTER));
        assertTrue(metadataRecordsWith(AerospikeConstants.LOAD_POINTER) > 0);
    }

    /**
     * Ignis passes the configured mode to every magazine it builds; this is what makes that safe.
     */
    @Test
    void anExistingQueueKeepsItsModeWhateverTheConfig() {
        loadOne(MagazineConfig.builder().metadataMode(MetadataMode.POINTERS_AND_COUNTERS).build(), "COUNTERS_Q");
        loadOne(MagazineConfig.builder().metadataMode(MetadataMode.POINTERS_ONLY).build(), "COUNTERS_Q");
        assertEquals(2L, loadCounter(), "counters are still kept for both loads");
    }

    @Test
    void configReachesMagazine() {
        final MagazineConfig invalid = MagazineConfig.builder().activeShardRefreshJitterPercent(101).build();
        assertThrows(Exception.class, () -> visitor(invalid).visit((AerospikeStorage) createBaseStorage()));
    }

    @Test
    void durableDeleteIsOnByDefaultAndCanBeDisabled() throws Exception {
        assertTrue(MagazineConfig.builder().build().isDurableDelete());
        assertEquals(1, tombstonesAfterOneDelete(MagazineConfig.builder().build(), "DURABLE_DELETE_Q"));
        assertEquals(0, tombstonesAfterOneDelete(MagazineConfig.builder().durableDelete(false).build(),
                "PLAIN_DELETE_Q"));
    }

    private long tombstonesAfterOneDelete(final MagazineConfig config, final String queue) throws Exception {
        final Magazine<String> magazine = magazine(config, queue);
        assertTrue(magazine.load("payload"));
        final long before = tombstones();
        magazine.delete(magazine.fire());
        return tombstones() - before;
    }

    private long tombstones() {
        long total = 0;
        for (Node node : aerospikeClient.getNodes()) {
            for (String stat : Info.request(node, "namespace/" + AEROSPIKE_NAMESPACE).split(";")) {
                if (stat.startsWith("tombstones=")) {
                    total += Long.parseLong(stat.substring("tombstones=".length()));
                }
            }
        }
        return total;
    }

    private Magazine<String> magazine(final MagazineConfig config, final String queue) {
        return Magazine.<String>builder()
                .baseMagazineStorage(visitor(config).visit((AerospikeStorage) createBaseStorage()))
                .magazineIdentifier(queue).build();
    }

    private void loadOne(final MagazineConfig config, final String queue) {
        final BaseMagazineStorage<String> storage = visitor(config).visit((AerospikeStorage) createBaseStorage());
        final Magazine<String> magazine = Magazine.<String>builder()
                .baseMagazineStorage(storage).magazineIdentifier(queue).build();
        assertTrue(magazine.load("payload"));
    }

    private MagazineStorageVisitor visitor(final MagazineConfig config) {
        final StorageClient client = mock(StorageClient.class);
        when(client.getClient()).thenReturn(aerospikeClient);
        return new MagazineStorageVisitor(CLIENT_ID, 300, 600, client, 1, FARM_ID,
                new SimpleMeterRegistry(), 20 * 60 * 1000L, config, DeliveryProfile.STANDARD);
    }

    private long loadCounter() {
        final AtomicLong total = new AtomicLong();
        scanMetadata(meta -> total.addAndGet(meta.getLong(AerospikeConstants.LOAD_COUNTER)));
        return total.get();
    }

    private int metadataRecordsWith(final String bin) {
        final AtomicInteger count = new AtomicInteger();
        scanMetadata(meta -> {
            if (meta.bins.containsKey(bin)) {
                count.incrementAndGet();
            }
        });
        return count.get();
    }

    private void scanMetadata(final Consumer<Record> visit) {
        // Magazine prefixes the farm id to the set name.
        aerospikeClient.scanAll(new ScanPolicy(), AEROSPIKE_NAMESPACE,
                FARM_ID + "_" + Utils.getMagazineSet(CLIENT_ID, Constants.AEROSPIKE_META_SET),
                (key, meta) -> visit.accept(meta));
    }
}
