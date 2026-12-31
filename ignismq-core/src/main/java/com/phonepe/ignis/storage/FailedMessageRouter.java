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

import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.entity.MagazineAttributes;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.Objects;

/**
 * Where a failed delivery goes: the sideline, or the dead store once {@code maxAttempts} is
 * reached. Records the attempt, time and error on the way.
 */
@Slf4j
@RequiredArgsConstructor
public final class FailedMessageRouter {

    public enum Outcome { SIDELINED, DEAD, NOT_STORED }

    private final Magazine<String> sidelineMagazine;
    /** Null when attempts are unlimited. */
    private final Magazine<String> deadMagazine;
    private final int maxAttempts;

    /** A message without a payload has nothing to keep and counts as sidelined. */
    public Outcome route(final String message, final MagazineAttributes attributes, final String error) {
        if (Objects.isNull(message) || message.isEmpty()) {
            return Outcome.SIDELINED;
        }
        final MagazineAttributes failed = EnvelopeAttributes.failed(attributes, error);
        final boolean dead = Objects.nonNull(deadMagazine) && EnvelopeAttributes.attempt(failed) >= maxAttempts;
        try {
            final boolean stored = dead
                    ? deadMagazine.load(message, failed)
                    : sidelineMagazine.load(message, failed);
            if (!stored) {
                return Outcome.NOT_STORED;
            }
            return dead ? Outcome.DEAD : Outcome.SIDELINED;
        } catch (Exception e) {
            log.error("Could not store failed message in the {} store", dead ? "dead" : "sideline", e);
            return Outcome.NOT_STORED;
        }
    }
}
