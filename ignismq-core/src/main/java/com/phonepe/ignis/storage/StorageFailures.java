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
import com.phonepe.ignis.utils.Constants;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineException;
import com.phonepe.magazine.impl.aerospike.common.AerospikeConstants;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.util.Objects;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class StorageFailures {

    /**
     * Contention or a passing outage (KEY_BUSY, timeout, overload, Magazine retries exhausted),
     * worth backing off from rather than reporting as a fault.
     */
    public static boolean isTransient(final Throwable failure) {
        if (failure instanceof MagazineException e && e.getErrorCode() == ErrorCode.RETRIES_EXHAUSTED) {
            return true;
        }
        Throwable cause = failure;
        for (int depth = 0; depth < Constants.MAX_CAUSE_DEPTH && Objects.nonNull(cause); depth++, cause = cause.getCause()) {
            if (cause instanceof AerospikeException e
                    && AerospikeConstants.RETRYABLE_RESULT_CODES.contains(e.getResultCode())) {
                return true;
            }
        }
        return false;
    }
}
