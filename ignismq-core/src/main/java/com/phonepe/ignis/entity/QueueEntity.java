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

package com.phonepe.ignis.entity;

import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.common.QueueType;
import com.phonepe.ignis.config.BatchingConfig;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * @author shantanu.tiwari
 */
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class QueueEntity {
    private String messageHandlerType;
    private int shards;
    private int queueExpiry;
    private int messageExpiry;
    private int concurrency;
    private int shovelConcurrency;
    private int shovelTimeIntervalInSecs;
    private long createdAt;
    private boolean active;
    private Map<String, Long> sweepPointers;
    private Map<String, Long> sidelineSweepPointers;
    private long sweptCounter;
    private long sidelineSweptCounter;
    private long sweepDuration;
    private long handlerTimeout;
    private BatchingConfig batchingConfig;
    private QueueType queueType;
    /** 0 for queues stored before max attempts existed, which are unlimited. */
    private int maxAttempts;
    /** Null = no depth limit. */
    private Backpressure backpressure;
    /** Seconds a published id is remembered; 0 = no dedupe. */
    private int dedupeWindow;
    private DeliveryProfile deliveryProfile;

    /** Queues stored before queue types existed are ephemeral. */
    public QueueType type() {
        return QueueType.orDefault(queueType);
    }

    /** Queues stored before delivery profiles existed are standard. */
    public DeliveryProfile profile() {
        return DeliveryProfile.orDefault(deliveryProfile);
    }

    public boolean hasDeadMagazine() {
        return maxAttempts > 0;
    }

    public int metaDataTtl() {
        return type().metaDataTtl(queueExpiry);
    }
}
