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

/** Consumer polling behaviour, shared by every queue of a manager. */
@Value
@Builder(toBuilder = true)
@Jacksonized
public class ConsumerConfig {

    /**
     * After a transient storage failure (KEY_BUSY, timeout, retries exhausted) the queue's polls on
     * this instance pause for a random number of consumer ticks in [min, max]. One tick is
     * {@link Constants#DELAY_PERIOD_IN_MS}.
     */
    @Builder.Default
    int busyPauseMinTicks = Constants.DEFAULT_BUSY_PAUSE_MIN_TICKS;

    @Builder.Default
    int busyPauseMaxTicks = Constants.DEFAULT_BUSY_PAUSE_MAX_TICKS;

    /**
     * Cap on an idle queue's poll pause: 1 s doubling up to this. Also the worst-case delay before
     * a message published on another instance is picked up here. 0 disables.
     */
    @Builder.Default
    long idleMaxPauseMs = Constants.DEFAULT_IDLE_MAX_PAUSE_IN_MS;
}
