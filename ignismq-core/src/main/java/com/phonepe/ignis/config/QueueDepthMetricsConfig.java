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
 * Queue depth is computed by the leader alone and shared through one storage record that every
 * instance reads. Always on: the intervals tune its cost, they cannot switch it off.
 */
@Value
@Builder(toBuilder = true)
@Jacksonized
public class QueueDepthMetricsConfig {

    /** How often the leader reads every queue's metadata and writes the shared snapshot. */
    @Builder.Default
    long publishIntervalMs = Constants.DEFAULT_QUEUE_DEPTH_PUBLISH_IN_MS;

    /** How often each instance re-reads the shared snapshot (one key). */
    @Builder.Default
    long readIntervalMs = Constants.DEFAULT_QUEUE_DEPTH_READ_IN_MS;
}
