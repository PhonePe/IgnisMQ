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

package com.phonepe.ignis.shovel;

import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.metric.QueueMeters;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ShovelTaskTest {

    private Magazine<String> magazine;
    private Magazine<String> sidelineMagazine;

    @BeforeEach
    void setUp() {
        magazine = mock(Magazine.class);
        sidelineMagazine = mock(Magazine.class);
        when(magazine.getMagazineIdentifier()).thenReturn("TEST_QUEUE");
    }

    @Test
    void testShovelSuccessfullyMovesMessages() {
        MagazineData<String> data1 = buildMagazineData("msg1");
        MagazineData<String> data2 = buildMagazineData("msg2");

        when(sidelineMagazine.fire()).thenReturn(data1, data2)
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(magazine.load(any(), any())).thenReturn(true);

        ShovelTask task = shovel(false);
        task.run();

        verify(magazine, times(2)).load(any(), any());
        verify(sidelineMagazine, times(2)).delete(any());
    }

    @Test
    void testShovelReloadsOnFailedLoad() {
        MagazineData<String> data1 = buildMagazineData("msg1");

        when(sidelineMagazine.fire()).thenReturn(data1)
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(magazine.load(eq("msg1"), any())).thenReturn(false);
        when(sidelineMagazine.reload(eq("msg1"), any())).thenReturn(true);

        ShovelTask task = shovel(false);
        task.run();

        // The reload put a fresh copy at the tail of the sideline, so the source record may go.
        verify(sidelineMagazine, times(1)).reload(eq("msg1"), any());
        verify(sidelineMagazine, times(1)).delete(data1);
    }

    @Test
    void testShovelReloadsOnException() {
        MagazineData<String> data1 = buildMagazineData("msg1");

        when(sidelineMagazine.fire()).thenReturn(data1)
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(magazine.load(eq("msg1"), any())).thenThrow(new RuntimeException("load failed"));
        when(sidelineMagazine.reload(eq("msg1"), any())).thenReturn(true);

        ShovelTask task = shovel(false);
        task.run();

        verify(sidelineMagazine, times(1)).reload(eq("msg1"), any());
        verify(sidelineMagazine, times(1)).delete(data1);
    }

    /**
     * Transfer then delete: the source record fired out of the sideline is the last copy of the
     * message. If it could not be moved into the main magazine and could not be put back on the
     * sideline either, deleting it destroys the message.
     */
    @Test
    void testShovelKeepsSourceRecordWhenLoadAndReloadBothFail() {
        MagazineData<String> data1 = buildMagazineData("msg1");

        when(sidelineMagazine.fire()).thenReturn(data1)
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(magazine.load(eq("msg1"), any())).thenReturn(false);
        when(sidelineMagazine.reload(eq("msg1"), any())).thenReturn(false);

        final SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new ShovelTask(magazine, sidelineMagazine, false, null,
                new QueueMeters(new IgnisMetrics(registry), "TEST_QUEUE")).run();

        verify(sidelineMagazine, times(1)).reload(eq("msg1"), any());
        verify(sidelineMagazine, never()).delete(any());
        assertEquals(1.0, registry.get(IgnisMetrics.SHOVEL_FAILED).counter().count());
    }

    /**
     * The same contract when the fallback reload throws rather than returning false. Against
     * Magazine 2's Aerospike storage this is the reachable failure mode; the boolean rarely is.
     */
    @Test
    void testShovelKeepsSourceRecordWhenReloadThrows() {
        MagazineData<String> data1 = buildMagazineData("msg1");

        when(sidelineMagazine.fire()).thenReturn(data1)
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(magazine.load(eq("msg1"), any())).thenThrow(new RuntimeException("load failed"));
        when(sidelineMagazine.reload(eq("msg1"), any())).thenThrow(new RuntimeException("reload failed"));

        shovel(false).run();

        verify(sidelineMagazine, never()).delete(any());
    }

    /**
     * A failure on one message must not abandon the rest of the drain.
     */
    @Test
    void testShovelContinuesAfterAFailedMessage() {
        MagazineData<String> data1 = buildMagazineData("msg1");
        MagazineData<String> data2 = buildMagazineData("msg2");

        when(sidelineMagazine.fire()).thenReturn(data1, data2)
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(magazine.load(eq("msg1"), any())).thenThrow(new RuntimeException("load failed"));
        when(sidelineMagazine.reload(eq("msg1"), any())).thenReturn(false);
        when(magazine.load(eq("msg2"), any())).thenReturn(true);

        shovel(false).run();

        verify(sidelineMagazine, never()).delete(data1);
        verify(sidelineMagazine, times(1)).delete(data2);
    }

    @Test
    void testShovelNothingToFire() {
        when(sidelineMagazine.fire())
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));

        ShovelTask task = shovel(false);
        task.run();

        verify(magazine, never()).load(any(), any());
    }

    @Test
    void testShovelWithNullDataSkipsLoad() {
        MagazineData<String> nullData = buildMagazineData(null);

        when(sidelineMagazine.fire()).thenReturn(nullData)
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));

        ShovelTask task = shovel(false);
        task.run();

        verify(magazine, never()).load(any(), any());
        verify(sidelineMagazine, times(1)).delete(nullData);
    }

    @Test
    void testShovelWithAutoDeleteOnFatalException() {
        when(sidelineMagazine.fire()).thenThrow(new RuntimeException("fatal"));

        ShovelTask task = shovel(true);
        task.run();

        verify(magazine, never()).load(any(), any());
    }

    @Test
    void testShovelWithAutoDeleteFalseOnFatalException() {
        when(sidelineMagazine.fire()).thenThrow(new RuntimeException("fatal"));

        ShovelTask task = shovel(false);
        task.run();

        verify(magazine, never()).load(any(), any());
    }

    @Test
    void testShovelFireNonNothingToFireException() {
        when(sidelineMagazine.fire())
                .thenThrow(new MagazineException(ErrorCode.INTERNAL_ERROR, "some error", null));

        ShovelTask task = shovel(false);
        task.run();

        verify(magazine, never()).load(any(), any());
    }

    @Test
    void testShovelRetriesExhaustedDoesNotDeleteData() {
        when(sidelineMagazine.fire())
                .thenThrow(new MagazineException(ErrorCode.RETRIES_EXHAUSTED, "data may remain", null));

        shovel(false).run();

        verify(magazine, never()).load(any(), any());
        verify(sidelineMagazine, never()).delete(any());
    }

    private <T> MagazineData<T> buildMagazineData(final T data) {
        return MagazineData.<T>builder()
                .magazineIdentifier("TEST_QUEUE_SIDELINE")
                .shard(1)
                .data(data)
                .firePointer(100)
                .build();
    }

    private ShovelTask shovel(final boolean autoDelete) {
        return new ShovelTask(magazine, sidelineMagazine, autoDelete, null,
                QueueMeters.unmetered("TEST_QUEUE"));
    }
}
