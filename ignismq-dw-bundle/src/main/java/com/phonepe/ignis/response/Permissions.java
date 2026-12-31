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

/**
 * What the caller may do, so the console can disable the rest rather than letting it fail with a 403.
 * <p>
 * Capability only. No principal and no role list: this endpoint is open, and it must not become a way
 * to read identities out of an application's authoriser. Every field here is something the caller
 * could already establish by attempting the action.
 *
 * @param authenticated whether any principal reached the resource at all. Separate from the grants
 *                      because "send a token" and "ask for a role" are different remedies.
 * @param readMessages  whether message payloads, which may hold personal data, may be read.
 */
public record Permissions(boolean authenticated, boolean operate, boolean deactivate, boolean readMessages) {
}
