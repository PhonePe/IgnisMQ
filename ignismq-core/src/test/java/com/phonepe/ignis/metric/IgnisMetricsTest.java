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

package com.phonepe.ignis.metric;

import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The metrics switch, and the one meter whose value costs a storage read.
 */
class IgnisMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    @Test
    @DisplayName("metrics are on unless asked otherwise")
    void enabledByDefault() {
        final IgnisMetrics metrics = new IgnisMetrics(registry);
        assertTrue(metrics.isEnabled());

        metrics.counter(IgnisMetrics.SIDELINE, Tags.of(IgnisMetrics.TAG_QUEUE, "Q")).increment();

        assertEquals(1.0, registry.get(IgnisMetrics.SIDELINE).tags(IgnisMetrics.TAG_QUEUE, "Q")
                .counter().count());
    }

    @Test
    @DisplayName("disabling keeps every call working but publishes nothing to the caller's registry")
    void disabledPublishesNothing() throws Exception {
        final IgnisMetrics metrics = new IgnisMetrics(registry, false);
        assertFalse(metrics.isEnabled());

        // Everything still has to be callable: disabling instrumentation must never become a second
        // code path with its own null checks for the rest of the codebase to get wrong.
        metrics.counter(IgnisMetrics.SIDELINE, Tags.of(IgnisMetrics.TAG_QUEUE, "Q")).increment();
        metrics.timer(IgnisMetrics.CONSUME, Tags.empty()).record(java.time.Duration.ofMillis(1));
        metrics.summary(IgnisMetrics.HANDLER_BATCH_SIZE, Tags.empty()).record(5);
        metrics.gauge(IgnisMetrics.QUEUE_DEPTH, Tags.empty(), this, self -> 1.0);
        assertEquals("ok", metrics.time(IgnisMetrics.QUEUE_CREATE, Tags.empty(), () -> "ok"));

        assertTrue(registry.getMeters().isEmpty(),
                "a disabled registry must leave the application's own registry untouched");
    }

    @Test
    @DisplayName("a disabled timing helper still propagates the exception it did not record")
    void disabledStillPropagates() {
        final IgnisMetrics metrics = new IgnisMetrics(registry, false);

        assertThrowsIllegalState(() -> metrics.time(IgnisMetrics.QUEUE_CREATE, Tags.empty(),
                () -> {
                    throw new IllegalStateException("boom");
                }));
    }

    private static void assertThrowsIllegalState(final Executable executable) {
        try {
            executable.run();
        } catch (IllegalStateException e) {
            return;
        } catch (Exception e) {
            throw new AssertionError("expected IllegalStateException, got " + e);
        }
        throw new AssertionError("expected IllegalStateException");
    }

    @FunctionalInterface
    private interface Executable {
        void run() throws Exception;
    }

    @Test
    @DisplayName("Magazine's per-queue meters fold into main and sideline, and aggregate there")
    void magazineMetersCollapseToMainAndSideline() {
        registry.config().meterFilter(IgnisMetrics.collapseMagazineTag());

        registry.counter("magazine.aerospike.calls", "magazine", "orders", "operation", "read_data").increment();
        registry.counter("magazine.aerospike.calls", "magazine", "payments", "operation", "read_data").increment(2);
        registry.counter("magazine.aerospike.calls", "magazine", "orders_SIDELINE", "operation", "read_data")
                .increment(5);
        // ignisMQ's own meters use magazine=main/sideline already and carry the queue; untouched.
        registry.counter(IgnisMetrics.SWEEP_REHOMED, "queue", "orders", "magazine", "sideline").increment();

        assertEquals(3.0, registry.get("magazine.aerospike.calls").tags("magazine", "main").counter().count());
        assertEquals(5.0, registry.get("magazine.aerospike.calls").tags("magazine", "sideline").counter().count());
        assertEquals(1.0, registry.get(IgnisMetrics.SWEEP_REHOMED).tags("queue", "orders").counter().count());
        assertEquals(3, registry.getMeters().size(), "two storage series for every queue, not two per queue");
    }

    @Test
    @DisplayName("storage built for a queue not run here records into the folded series, or nowhere")
    void transientStorageRegistryFollowsFolding() {
        final IgnisMetrics folded = new IgnisMetrics(registry, true, true);
        assertSame(registry, folded.transientStorageRegistry(), "folded meters are shared series, so keep them");

        final IgnisMetrics perQueue = new IgnisMetrics(new SimpleMeterRegistry(), true, false);
        assertNotSame(perQueue.getRegistry(), perQueue.transientStorageRegistry(),
                "per-queue meters for a queue never deactivated here would never be removed");
        assertNotSame(perQueue.transientStorageRegistry(), perQueue.transientStorageRegistry(),
                "and a shared discarding registry would still hold them");

        final IgnisMetrics disabled = new IgnisMetrics(registry, false, true);
        assertFalse(disabled.isStorageMetersFolded(), "no filter is installed when metrics are off");
        assertNotSame(registry, disabled.transientStorageRegistry());
    }
}
