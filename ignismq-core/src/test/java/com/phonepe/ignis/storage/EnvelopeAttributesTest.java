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
package com.phonepe.ignis.storage;

import com.phonepe.ignis.common.Envelope;
import com.phonepe.magazine.entity.MagazineAttributes;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnvelopeAttributesTest {

    @Test
    void generatedIdIsStoredAsSixteenBytesAndReadAsAUuid() {
        final MagazineAttributes attributes = EnvelopeAttributes.forPublish(null, null);
        assertEquals(16, attributes.getBytes(EnvelopeAttributes.ID).length);
        assertNull(attributes.getLong(EnvelopeAttributes.ATTEMPT), "attempt 0 is not stored");
        assertNull(attributes.getStrings(EnvelopeAttributes.HEADERS), "empty headers are not stored");

        final Envelope<String> envelope = EnvelopeAttributes.toEnvelope(attributes, "p");
        assertEquals(7, UUID.fromString(envelope.getId()).version());
        assertNotNull(envelope.getPublishedAt());
        assertEquals(0, envelope.getAttempt());
    }

    @Test
    void publisherIdAndHeadersArePreserved() {
        final Envelope<String> envelope = EnvelopeAttributes.toEnvelope(
                EnvelopeAttributes.forPublish("order-1", Map.of("tenant", "t1")), "p");
        assertEquals("order-1", envelope.getId());
        assertEquals(Map.of("tenant", "t1"), envelope.getHeaders());
    }

    @Test
    void failureAddsAnAttemptAndRecordsWhenAndWhy() {
        final MagazineAttributes published = EnvelopeAttributes.forPublish("order-1", null);
        final MagazineAttributes twice = EnvelopeAttributes.failed(
                EnvelopeAttributes.failed(published, "first"), "x".repeat(1000));

        final Envelope<String> envelope = EnvelopeAttributes.toEnvelope(twice, "p");
        assertEquals("order-1", envelope.getId());
        assertEquals(2, envelope.getAttempt());
        assertNotNull(envelope.getSidelinedAt());
        assertEquals(EnvelopeAttributes.MAX_LAST_ERROR_LENGTH, envelope.getLastError().length());
    }

    @Test
    void legacyMessagesHaveAnEmptyEnvelopeAndCountFailures() {
        final Envelope<String> legacy = EnvelopeAttributes.toEnvelope(null, "p");
        assertNull(legacy.getId());
        assertNull(legacy.getPublishedAt());
        assertEquals(0, legacy.getAttempt());

        final Envelope<String> failed = EnvelopeAttributes.toEnvelope(
                EnvelopeAttributes.failed(null, EnvelopeAttributes.ABANDONED), "p");
        assertNull(failed.getId());
        assertEquals(1, failed.getAttempt());
        assertTrue(failed.getLastError().startsWith(EnvelopeAttributes.ABANDONED));
    }
}
