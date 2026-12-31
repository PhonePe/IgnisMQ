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

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * @author shantanu.tiwari
 */
public interface MessageHandler<M> {
    Set<Class<?>> getIgnorableExceptions();

    boolean handle(M message) throws Exception;

    boolean handle(List<M> messages) throws Exception;

    /** Override to see the message's metadata; by default hands over the payload. */
    default boolean handleEnvelope(final Envelope<M> envelope) throws Exception {
        return handle(envelope.getPayload());
    }

    /** Override to see the messages' metadata; by default hands over the payloads. */
    default boolean handleEnvelopes(final List<Envelope<M>> envelopes) throws Exception {
        return handle(envelopes.stream().map(Envelope::getPayload).collect(Collectors.toList()));
    }
}