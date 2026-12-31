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

package com.phonepe.ignis.request;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.Dedupe;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.common.QueueType;
import com.phonepe.ignis.common.TimeToLive;
import com.phonepe.ignis.common.TimeUnit;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.ignis.utils.ErrorMessage;
import lombok.Builder;
import lombok.Data;

import javax.validation.Valid;
import javax.validation.constraints.Max;
import javax.validation.constraints.Min;
import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import javax.validation.constraints.AssertTrue;
import java.util.Objects;

/**
 * @author shantanu.tiwari
 */
@Data
public class CreateQueueRequest {
    private static final int DEFAULT_SWEEP_DURATION_IN_MINS = 20;
    @NotBlank
    private final String name;
    @Min(1)
    @Max(Constants.MAX_SHARDS)
    private final Integer shards;
    private final TimeToLive messageExpiry;
    private final TimeToLive queueExpiry;
    @Min(1)
    @Max(Constants.MAX_CONSUMERS_ALLOWED)
    private final int concurrency;
    @NotNull
    private final String messageHandlerType;
    @Valid
    private final ShovelConfig shovelConfig;
    @Min(5)
    @Max(300)
    private final int sweepDurationInMins;
    @Min(1)
    @Max(Constants.MAX_HANDLER_TIMEOUT_IN_MINS)
    private final int handlerTimeoutInMins;
    @Valid
    private final BatchingConfig batchingConfig;
    @NotNull
    private final QueueType queueType;
    /** Failed deliveries before a message goes to the dead store; {@code -1} = unlimited. */
    private final int maxAttempts;
    /** Null = no depth limit. */
    @Valid
    private final Backpressure backpressure;
    /** Null = ids are not checked. */
    @Valid
    private final Dedupe dedupe;
    @NotNull
    private final DeliveryProfile deliveryProfile;

    @Builder
    @JsonCreator
    public CreateQueueRequest(@JsonProperty("name") final String name,
                              @JsonProperty("shards") final Integer shards,
                              @JsonProperty("messageExpiry") final TimeToLive messageExpiry,
                              @JsonProperty("queueExpiry") final TimeToLive queueExpiry,
                              @JsonProperty("concurrency") final int concurrency,
                              @JsonProperty("messageHandler") final String messageHandlerType,
                              @JsonProperty("shovelConfig") final ShovelConfig shovelConfig,
                              @JsonProperty("sweepDurationInMins") final Integer sweepDurationInMins,
                              @JsonProperty("handlerTimeoutInMins") final Integer handlerTimeoutInMins,
                              @JsonProperty("batchingConfig") final BatchingConfig batchingConfig,
                              @JsonProperty("queueType") final QueueType queueType,
                              @JsonProperty("maxAttempts") final Integer maxAttempts,
                              @JsonProperty("backpressure") final Backpressure backpressure,
                              @JsonProperty("dedupe") final Dedupe dedupe,
                              @JsonProperty("deliveryProfile") final DeliveryProfile deliveryProfile) {
        this.name = name;
        this.shards = Objects.nonNull(shards) ? shards : Constants.DEFAULT_SHARDS;
        this.messageExpiry = Objects.nonNull(messageExpiry) ? messageExpiry : getDefaultTimeToLive();
        this.queueType = QueueType.orDefault(queueType);
        this.maxAttempts = Objects.nonNull(maxAttempts) ? maxAttempts : Constants.DEFAULT_MAX_ATTEMPTS;
        this.queueExpiry = Objects.nonNull(queueExpiry) || this.queueType == QueueType.PERSISTENT
                ? queueExpiry : getDefaultTimeToLive();
        this.concurrency = concurrency;
        this.messageHandlerType = messageHandlerType;
        this.shovelConfig = shovelConfig;
        this.sweepDurationInMins = Objects.nonNull(sweepDurationInMins)
                ? sweepDurationInMins : DEFAULT_SWEEP_DURATION_IN_MINS;
        this.handlerTimeoutInMins = Objects.nonNull(handlerTimeoutInMins)
                ? handlerTimeoutInMins : Constants.DEFAULT_HANDLER_TIMEOUT_IN_MINS;
        this.batchingConfig = batchingConfig;
        this.backpressure = backpressure;
        this.dedupe = dedupe;
        this.deliveryProfile = DeliveryProfile.orDefault(deliveryProfile);
    }

    public TimeToLive getDefaultTimeToLive() {
        return TimeToLive.builder()
                .timeUnit(TimeUnit.DAY)
                .duration(Constants.DEFAULT_DURATION_DAY)
                .build();
    }

    @AssertTrue(message = ErrorMessage.QUEUE_EXPIRY_VALIDATION_MESSAGE)
    @JsonIgnore
    public boolean isValid() {
        if (!messageExpiry.isValid() || maxAttempts < 1 && maxAttempts != Constants.UNLIMITED_ATTEMPTS
                || Objects.nonNull(backpressure) && !backpressure.isValid()
                || Objects.nonNull(dedupe) && !dedupe.isValid()) {
            return false;
        }
        if (queueType == QueueType.PERSISTENT) {
            return Objects.isNull(queueExpiry);
        }
        return Objects.nonNull(queueExpiry)
                && !messageExpiry.isNever()
                && !queueExpiry.isNever()
                && queueExpiry.isValid()
                && queueExpiry.toSeconds() >= messageExpiry.toSeconds();
    }

    @JsonIgnore
    public int queueExpirySeconds() {
        return queueType == QueueType.PERSISTENT ? Constants.NEVER_EXPIRE : queueExpiry.toSeconds();
    }
}
