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

import lombok.Builder;
import lombok.Value;

import java.util.Map;

/** A message to publish. Everything else on the {@link Envelope} is set by the queue. */
@Value
@Builder
public class Message<M> {
    /** Optional; generated when null. A business key makes a good idempotency key. */
    String id;
    Map<String, String> headers;
    M payload;

    public static <M> Message<M> of(final M payload) {
        return Message.<M>builder().payload(payload).build();
    }
}
