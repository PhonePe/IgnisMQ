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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.phonepe.ignis.utils.ErrorMessage;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

import javax.validation.constraints.AssertTrue;

/**
 * Per-queue publish limit on depth (pending + sidelined + dead). A queue without one has no limit.
 */
@Value
@Builder
@Jacksonized
public class Backpressure {
    public static final long DEFAULT_MAX_DEPTH = 10_000_000L;
    public static final int DEFAULT_WARN_AT_PCT = 70;

    /** Publishes are rejected with {@code QUEUE_FULL} at this depth. */
    @Builder.Default
    long maxDepth = DEFAULT_MAX_DEPTH;
    /** Publishes are counted and logged as a warning from this percentage of {@code maxDepth}. */
    @Builder.Default
    int warnAtPct = DEFAULT_WARN_AT_PCT;

    @AssertTrue(message = ErrorMessage.BACKPRESSURE_VALIDATION_MESSAGE)
    @JsonIgnore
    public boolean isValid() {
        return maxDepth >= 1 && warnAtPct >= 1 && warnAtPct <= 99;
    }

    public State state(final long depth) {
        if (depth >= maxDepth) {
            return State.FULL;
        }
        return depth * 100 >= maxDepth * warnAtPct ? State.WARN : State.OK;
    }

    public enum State {
        OK,
        WARN,
        FULL
    }
}
