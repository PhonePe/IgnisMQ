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
import java.util.Objects;

/**
 * Per-queue publish dedupe on the message id. A queue without it never checks ids; a queue with it
 * refuses publishes that carry no id.
 */
@Value
@Builder
@Jacksonized
public class Dedupe {
    public static final TimeToLive DEFAULT_WINDOW = new TimeToLive(TimeUnit.DAY, 1);

    /** How long a published id is remembered, whether or not its message has been consumed. */
    @Builder.Default
    TimeToLive window = DEFAULT_WINDOW;

    @AssertTrue(message = ErrorMessage.DEDUPE_VALIDATION_MESSAGE)
    @JsonIgnore
    public boolean isValid() {
        return Objects.nonNull(window) && !window.isNever() && window.isValid();
    }
}
