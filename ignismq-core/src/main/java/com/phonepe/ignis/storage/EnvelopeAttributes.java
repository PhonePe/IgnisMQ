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
import com.phonepe.ignis.utils.IgnisIdGenerator;
import com.phonepe.magazine.entity.MagazineAttributes;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.util.Map;
import java.util.Objects;

/** Envelope fields stored as message attributes. Keys are part of the storage format: never reuse one. */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EnvelopeAttributes {

    static final int ID = 0;
    static final int PUBLISHED_AT = 1;
    static final int ATTEMPT = 2;
    static final int HEADERS = 3;
    static final int SIDELINED_AT = 4;
    static final int LAST_ERROR = 5;

    public static final int MAX_LAST_ERROR_LENGTH = 256;
    public static final String ABANDONED = "ABANDONED";

    /** Attributes for a new message; {@code id} is generated when null. */
    public static MagazineAttributes forPublish(final String id, final Map<String, String> headers) {
        final MagazineAttributes.Builder builder = MagazineAttributes.builder();
        if (Objects.isNull(id)) {
            builder.putBytes(ID, IgnisIdGenerator.toBytes(IgnisIdGenerator.timeOrderedUuid()));
        } else {
            builder.putString(ID, id);
        }
        builder.putLong(PUBLISHED_AT, System.currentTimeMillis());
        if (Objects.nonNull(headers) && !headers.isEmpty()) {
            builder.putStrings(HEADERS, headers);
        }
        return builder.build();
    }

    /** Attributes for a failed delivery: one more attempt, when and why. Null input is a legacy message. */
    public static MagazineAttributes failed(final MagazineAttributes attributes, final String error) {
        final MagazineAttributes.Builder builder = Objects.isNull(attributes)
                ? MagazineAttributes.builder() : attributes.toBuilder();
        return builder.putLong(ATTEMPT, attempt(attributes) + 1L)
                .putLong(SIDELINED_AT, System.currentTimeMillis())
                .putString(LAST_ERROR, truncate(error))
                .build();
    }

    public static <M> Envelope<M> toEnvelope(final MagazineAttributes attributes, final M payload) {
        if (Objects.isNull(attributes)) {
            return Envelope.<M>builder().payload(payload).build();
        }
        return Envelope.<M>builder()
                .id(id(attributes))
                .publishedAt(attributes.getLong(PUBLISHED_AT))
                .attempt((int) attempt(attributes))
                .headers(attributes.getStrings(HEADERS))
                .sidelinedAt(attributes.getLong(SIDELINED_AT))
                .lastError(attributes.getString(LAST_ERROR))
                .payload(payload)
                .build();
    }

    private static String id(final MagazineAttributes attributes) {
        return attributes.typeOf(ID) == MagazineAttributes.ValueType.BYTES
                ? IgnisIdGenerator.fromBytes(attributes.getBytes(ID)).toString()
                : attributes.getString(ID);
    }

    /** Attributes for a message replayed from the dead store: a fresh set of attempts. */
    public static MagazineAttributes forReplay(final MagazineAttributes attributes) {
        return attributes == null ? null : attributes.toBuilder().putLong(ATTEMPT, 0L).build();
    }

    public static long attempt(final MagazineAttributes attributes) {
        final Long attempt = Objects.isNull(attributes) ? null : attributes.getLong(ATTEMPT);
        return Objects.isNull(attempt) ? 0L : attempt;
    }

    private static String truncate(final String error) {
        final String text = Objects.isNull(error) ? "" : error;
        return text.length() <= MAX_LAST_ERROR_LENGTH ? text : text.substring(0, MAX_LAST_ERROR_LENGTH);
    }
}
