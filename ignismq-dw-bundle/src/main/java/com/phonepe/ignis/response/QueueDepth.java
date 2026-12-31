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

import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.QueueLag;

/**
 * Totals across every shard of a queue, main, sideline and dead; {@code lag} as in {@link QueueLag}.
 * {@code backpressure} is what publish currently applies, from the leader's snapshot; null when the
 * queue has no limit or is not in the snapshot yet.
 */
public record QueueDepth(long published,
                         long consumed,
                         long unconsumed,
                         long sidelined,
                         long shovelled,
                         long dead,
                         QueueLag lag,
                         Backpressure.State backpressure) {
}
