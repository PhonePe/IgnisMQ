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

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IgnisIdGeneratorTest {

    @Test
    void idsAreVersion7AndCarryTheirCreationTime() {
        final long before = System.currentTimeMillis();
        final UUID id = IgnisIdGenerator.timeOrderedUuid();
        final long millis = id.getMostSignificantBits() >>> 16;
        assertEquals(7, id.version());
        assertEquals(2, id.variant());
        assertTrue(millis >= before && millis <= System.currentTimeMillis());
    }

    @Test
    void bytesRoundTripAndIdsDiffer() {
        final UUID id = IgnisIdGenerator.timeOrderedUuid();
        assertEquals(id, IgnisIdGenerator.fromBytes(IgnisIdGenerator.toBytes(id)));
        assertNotEquals(id, IgnisIdGenerator.timeOrderedUuid());
    }
}
