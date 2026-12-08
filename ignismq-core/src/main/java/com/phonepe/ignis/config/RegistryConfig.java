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
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

/**
 * Reads and writes of the queue registry. Separate from the application's Aerospike retries: a
 * registry listing is a secondary-index query that fans out to every node.
 */
@Value
@Builder(toBuilder = true)
@Jacksonized
public class RegistryConfig {

    /**
     * How long a queue listing is reused. A local write updates that queue in it at once; a change
     * made on another instance is seen at most this late.
     */
    @Builder.Default
    long cacheMs = Constants.DEFAULT_REGISTRY_CACHE_IN_MS;

    /**
     * How long one queue's registry read, found or not, is reused when {@code getQueue} misses the
     * local map. Bounds repeated lookups of a wrong name to one read per name per this interval.
     */
    @Builder.Default
    long lookupCacheMs = Constants.DEFAULT_REGISTRY_LOOKUP_CACHE_IN_MS;

    /** Attempts per registry call, the first included. */
    @Builder.Default
    int maxAttempts = Constants.DEFAULT_REGISTRY_MAX_ATTEMPTS;

    /** Random wait between attempts lies in [min, max); max must be greater than min. */
    @Builder.Default
    long retryMinDelayMs = Constants.DEFAULT_REGISTRY_RETRY_MIN_DELAY_IN_MS;

    @Builder.Default
    long retryMaxDelayMs = Constants.DEFAULT_REGISTRY_RETRY_MAX_DELAY_IN_MS;
}
