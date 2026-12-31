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

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.policy.WritePolicy;
import com.phonepe.ignis.client.StorageClient;
import com.phonepe.ignis.util.AerospikeTestBase;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PublishDeduperTest extends AerospikeTestBase {

    @Test
    void anIdIsSeenOnlyOnceRememberedAndOnlyOnItsQueue() {
        final PublishDeduper deduper = deduper(aerospikeClient, "DEDUPE_Q");

        assertFalse(deduper.seen("order-1"));
        deduper.remember("order-1");
        assertTrue(deduper.seen("order-1"));
        assertFalse(deduper(aerospikeClient, "OTHER_Q").seen("order-1"));
    }

    @Test
    void theMarkerLivesForTheWindow() {
        deduper(aerospikeClient, "TTL_Q").remember("order-1");

        final Record marker = aerospikeClient.get(null,
                new Key(AEROSPIKE_NAMESPACE, FARM_ID + "_" + CLIENT_ID + "_ignis_dedupe", "TTL_Q:order-1"));
        assertTrue(marker.getTimeToLive() > 3_500 && marker.getTimeToLive() <= 3_600,
                "ttl was " + marker.getTimeToLive());
    }

    /** The message is already stored; a lost marker may only cost a duplicate. */
    @Test
    void aFailedRememberDoesNotFailThePublish() {
        final IAerospikeClient client = mock(IAerospikeClient.class);
        when(client.getWritePolicyDefault()).thenReturn(new WritePolicy());
        doThrow(new AerospikeException(ResultCode.TIMEOUT))
                .when(client).put(any(WritePolicy.class), any(Key.class), any(Bin.class));

        assertDoesNotThrow(() -> deduper(client, "FAIL_Q").remember("order-1"));
    }

    @Test
    void aFailedLookupLetsThePublishThrough() {
        final IAerospikeClient client = mock(IAerospikeClient.class);
        when(client.getWritePolicyDefault()).thenReturn(new WritePolicy());
        when(client.exists(any(), any(Key.class))).thenThrow(new AerospikeException(ResultCode.TIMEOUT));

        assertFalse(deduper(client, "LOOKUP_Q").seen("order-1"));
    }

    private PublishDeduper deduper(final IAerospikeClient client, final String queue) {
        final StorageClient<IAerospikeClient> storageClient = mock(StorageClient.class);
        when(storageClient.getClient()).thenReturn(client);
        return PublishDeduper.of(createBaseStorage(), storageClient, FARM_ID, CLIENT_ID, queue, 3_600);
    }
}
