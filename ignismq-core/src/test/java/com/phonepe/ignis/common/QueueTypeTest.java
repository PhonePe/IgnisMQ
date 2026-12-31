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

import com.phonepe.ignis.utils.Constants;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class QueueTypeTest {

    @Test
    void absentTypeIsEphemeral() {
        assertEquals(QueueType.EPHEMERAL, QueueType.orDefault(null));
        assertEquals(QueueType.PERSISTENT, QueueType.orDefault(QueueType.PERSISTENT));
    }

    @Test
    void ephemeralTtlsFollowQueueExpiry() {
        assertEquals(1200, QueueType.EPHEMERAL.registryTtl(600));
        assertEquals(1200, QueueType.EPHEMERAL.metaDataTtl(600));
    }

    @Test
    void persistentQueueNeverExpires() {
        assertEquals(Constants.NEVER_EXPIRE, QueueType.PERSISTENT.registryTtl(Constants.NEVER_EXPIRE));
        assertEquals(Constants.NEVER_EXPIRE, QueueType.PERSISTENT.metaDataTtl(Constants.NEVER_EXPIRE));
    }
}
