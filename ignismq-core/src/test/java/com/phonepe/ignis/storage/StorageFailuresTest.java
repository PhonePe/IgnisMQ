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

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class StorageFailuresTest {

    @Test
    void transientFailuresAreRecognisedThroughTheCauseChain() {
        assertTrue(StorageFailures.isTransient(MagazineException.propagate(new AerospikeException(ResultCode.KEY_BUSY))));
        assertTrue(StorageFailures.isTransient(new AerospikeException.Timeout(null, 200, 1000, 0)));
        assertTrue(StorageFailures.isTransient(new MagazineException(ErrorCode.RETRIES_EXHAUSTED, "gave up", null)));
        assertFalse(StorageFailures.isTransient(MagazineException.propagate(new AerospikeException(ResultCode.PARAMETER_ERROR))));
        assertFalse(StorageFailures.isTransient(new IllegalStateException()));
    }
}
