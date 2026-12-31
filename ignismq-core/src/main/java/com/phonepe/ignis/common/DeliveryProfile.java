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

import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.util.Objects;

/**
 * How quickly a queue's consumers notice new messages, against how many background reads they
 * make. Fixed at creation.
 */
@Getter
@RequiredArgsConstructor
public enum DeliveryProfile {
    LOW_LATENCY(250L, 1_000L, 2),
    STANDARD(1_000L, 32_000L, 8),
    BACKGROUND(5_000L, 60_000L, 30);

    /** Pause between a consumer's polls; also the unit of the busy pause after a storage failure. */
    private final long pollPeriodMs;
    /**
     * Cap on an idle queue's poll pause, which starts at one poll period and doubles. Also the
     * worst-case delay before a message published on another instance is picked up.
     */
    private final long idleMaxPauseMs;
    /**
     * How often the shards holding messages are re-read. Jittered by
     * {@code magazine.activeShardRefreshJitterPercent}.
     */
    private final int activeShardRefreshSeconds;

    /** Queues stored before delivery profiles existed are standard. */
    public static DeliveryProfile orDefault(final DeliveryProfile profile) {
        return Objects.isNull(profile) ? STANDARD : profile;
    }
}
