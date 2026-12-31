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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.ignis.request.CreateQueueRequest;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DedupeTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void anEmptyBlockRemembersIdsForADay() throws Exception {
        assertEquals(86_400, MAPPER.readValue("{}", Dedupe.class).getWindow().toSeconds());
    }

    @Test
    void aQueueDoesNotDedupeAndIsStandardUnlessItAsks() throws Exception {
        final CreateQueueRequest request = MAPPER.readValue(
                "{\"name\":\"Q\",\"concurrency\":1,\"messageHandler\":\"h\"}", CreateQueueRequest.class);

        assertNull(request.getDedupe());
        assertEquals(DeliveryProfile.STANDARD, request.getDeliveryProfile());
    }

    @Test
    void theWindowMustBeFiniteAndValid() {
        assertTrue(request(Dedupe.builder().build()).isValid());
        assertFalse(request(Dedupe.builder().window(TimeToLive.never()).build()).isValid());
        assertFalse(request(Dedupe.builder().window(new TimeToLive(TimeUnit.MINUTE, 0)).build()).isValid());
        assertFalse(request(Dedupe.builder().window(null).build()).isValid());
    }

    private static CreateQueueRequest request(final Dedupe dedupe) {
        return CreateQueueRequest.builder().name("Q").concurrency(1).messageHandlerType("h").dedupe(dedupe).build();
    }
}
