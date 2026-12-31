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

import com.phonepe.ignis.utils.Constants;

import java.util.Objects;

/**
 * Fixed at creation. An {@link #EPHEMERAL} queue expires after {@code queueExpiry}; a
 * {@link #PERSISTENT} queue lives until deleted, and only its messages expire.
 */
public enum QueueType {
    EPHEMERAL,
    PERSISTENT;

    public static QueueType orDefault(final QueueType queueType) {
        return Objects.isNull(queueType) ? EPHEMERAL : queueType;
    }

    public int registryTtl(final int queueExpirySeconds) {
        return this == PERSISTENT
                ? Constants.NEVER_EXPIRE
                : queueExpirySeconds * Constants.TTL_FACTOR_FOR_QUEUE_EXPIRY;
    }

    /** Same rule as the registry: the bookkeeping must outlive the queue's messages. */
    public int metaDataTtl(final int queueExpirySeconds) {
        return registryTtl(queueExpirySeconds);
    }
}
