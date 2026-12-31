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

/**
 * How long the oldest message currently waiting in each store has waited, in seconds; null when
 * the store is empty or its oldest messages predate envelopes. Not the oldest message ever.
 *
 * @param pending          oldest unconsumed message in the queue, since it was published.
 * @param sidelined        oldest sidelined message, since it was sidelined.
 * @param dead             oldest dead message, since it died.
 * @param expiryHeadroom   messageExpiry minus {@code pending}: time until the oldest waiting
 *                         message expires unconsumed; null when messages never expire. A lower
 *                         bound: a shovelled or requeued message keeps its publish time.
 */
public record QueueLag(Long pending, Long sidelined, Long dead, Long expiryHeadroom) {
}
