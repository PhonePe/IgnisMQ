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
 * The leader's sweep of every queue for messages claimed by a consumer that died. A message is
 * redelivered between {@code sweepDurationInMins} and that plus {@code periodMs} after its claim.
 */
@Value
@Builder(toBuilder = true)
@Jacksonized
public class SweeperConfig {

    /** Pause between sweep passes; at least {@link Constants#MIN_SWEEPER_PERIOD_IN_MS}. */
    @Builder.Default
    long periodMs = Constants.DEFAULT_SWEEPER_PERIOD_IN_MS;

    /** Delay before the first pass after start. */
    @Builder.Default
    long initialDelayMs = Constants.DEFAULT_SWEEPER_INITIAL_DELAY_IN_MS;
}
