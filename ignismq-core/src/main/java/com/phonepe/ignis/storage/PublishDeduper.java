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
import com.aerospike.client.policy.WritePolicy;
import com.phonepe.ignis.client.StorageClient;
import lombok.extern.slf4j.Slf4j;

/**
 * Best-effort dedupe of one queue's published ids. An id is remembered only after its message is
 * stored, so a failure here can let a duplicate through but can never drop a message. Concurrent
 * publishes of one id may both be stored.
 */
@Slf4j
public final class PublishDeduper {
    private static final String MARKER_BIN = "m";
    private static final String SET_FORMAT = "%s_%s_ignis_dedupe";

    private final IAerospikeClient client;
    private final String namespace;
    private final String setName;
    private final String queueName;
    private final WritePolicy rememberPolicy;

    private PublishDeduper(final IAerospikeClient client, final String namespace, final String setName,
                           final String queueName, final int windowSeconds) {
        this.client = client;
        this.namespace = namespace;
        this.setName = setName;
        this.queueName = queueName;
        this.rememberPolicy = new WritePolicy(client.getWritePolicyDefault());
        this.rememberPolicy.expiration = windowSeconds;
    }

    public static PublishDeduper of(final BaseStorage storage, final StorageClient client, final String farmId,
                                    final String clientId, final String queueName, final int windowSeconds) {
        return storage.accept(aerospike -> new PublishDeduper((IAerospikeClient) client.getClient(),
                aerospike.getNamespace(), String.format(SET_FORMAT, farmId, clientId), queueName, windowSeconds));
    }

    /**
     * Whether a message with this id was stored within the window. A failed lookup counts as not
     * seen: the publish goes ahead and may store a duplicate, never fail.
     */
    public boolean seen(final String id) {
        try {
            return client.exists(client.getReadPolicyDefault(), key(id));
        } catch (AerospikeException e) {
            log.warn("Could not check id '{}' of queue '{}'; publishing it, which may store a duplicate",
                    id, queueName, e);
            return false;
        }
    }

    /**
     * Records a stored message's id for the window. Never throws: the message is already stored, and
     * a missed record costs at most a duplicate.
     */
    public void remember(final String id) {
        try {
            client.put(rememberPolicy, key(id), new Bin(MARKER_BIN, 1));
        } catch (AerospikeException e) {
            log.warn("Stored message id '{}' of queue '{}' but could not record it; a republish within the "
                    + "dedupe window will be stored again", id, queueName, e);
        }
    }

    private Key key(final String id) {
        return new Key(namespace, setName, queueName + ":" + id);
    }
}
