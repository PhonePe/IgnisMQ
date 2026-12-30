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

package com.phonepe.ignis.utils;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * @author shantanu.tiwari
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class ErrorMessage {
    public static final String BACKPRESSURE_VALIDATION_MESSAGE
            = "backpressure maxDepth must be at least 1 and warnAtPct between 1 and 99";
    public static final String SHARD_INCREASE_FORMAT = "shards must be above the current %d and at most %d; "
            + "shards can never be decreased";
    public static final String DEDUPE_VALIDATION_MESSAGE = "dedupe window must be a finite, valid duration";
    public static final String MESSAGE_ID_REQUIRED = "This queue dedupes on the message id, so a publish must carry one";
    public static final String QUEUE_EXPIRY_VALIDATION_MESSAGE
            = "Expiry must be less than allowed expiry and Queue expiry cannot be less than message expiry. "
            + "A persistent queue must not set a queue expiry; only a persistent queue may use a never-expiring "
            + "message expiry (-1); maxAttempts must be at least 1, or -1 for unlimited; "
            + BACKPRESSURE_VALIDATION_MESSAGE + "; " + DEDUPE_VALIDATION_MESSAGE;
    public static final String MESSAGE_HANDLER_NOT_REGISTERED = "Message Handler not registered for the specified type in queue request.";
}
