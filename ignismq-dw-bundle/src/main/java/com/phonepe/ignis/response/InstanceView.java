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

package com.phonepe.ignis.response;
import com.phonepe.ignis.IgnisMQSettings;

import java.util.List;

/**
 * This process, and nothing beyond it. Aggregating across instances is the metrics backend's job:
 * ignisMQ has no broker and therefore no register of live instances.
 */
public record InstanceView(String clientId,
                           String farmId,
                           int workerThreads,
                           boolean metricsEnabled,
                           List<InstanceQueue> queues,
                           IgnisMQSettings settings) {
}
