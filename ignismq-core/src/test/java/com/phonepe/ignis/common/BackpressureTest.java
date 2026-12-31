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

class BackpressureTest {

    @Test
    void anEmptyBlockTakesTheDefaults() throws Exception {
        final Backpressure backpressure = new ObjectMapper().readValue("{}", Backpressure.class);

        assertEquals(10_000_000L, backpressure.getMaxDepth());
        assertEquals(70, backpressure.getWarnAtPct());
    }

    @Test
    void stateFollowsTheThresholds() {
        final Backpressure backpressure = Backpressure.builder().maxDepth(100).warnAtPct(70).build();

        assertEquals(Backpressure.State.OK, backpressure.state(69));
        assertEquals(Backpressure.State.WARN, backpressure.state(70));
        assertEquals(Backpressure.State.WARN, backpressure.state(99));
        assertEquals(Backpressure.State.FULL, backpressure.state(100));
        assertEquals(Backpressure.State.FULL, backpressure.state(150));
    }

    @Test
    void aQueueHasNoBackpressureUnlessItAsksForIt() throws Exception {
        final CreateQueueRequest request = new ObjectMapper().readValue(
                "{\"name\":\"Q\",\"concurrency\":1,\"messageHandler\":\"h\"}", CreateQueueRequest.class);

        assertNull(request.getBackpressure());
    }

    @Test
    void outOfRangeValuesAreInvalid() {
        assertTrue(request(Backpressure.builder().build()).isValid());
        assertFalse(request(Backpressure.builder().maxDepth(0).build()).isValid());
        assertFalse(request(Backpressure.builder().warnAtPct(0).build()).isValid());
        assertFalse(request(Backpressure.builder().warnAtPct(100).build()).isValid());
    }

    private static CreateQueueRequest request(final Backpressure backpressure) {
        return CreateQueueRequest.builder().name("Q").concurrency(1).messageHandlerType("h")
                .backpressure(backpressure).build();
    }
}
