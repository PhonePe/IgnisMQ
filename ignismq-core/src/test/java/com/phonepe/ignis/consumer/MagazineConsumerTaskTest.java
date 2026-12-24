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

package com.phonepe.ignis.consumer;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.phonepe.ignis.common.Envelope;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.common.DeliveryProfile;
import com.phonepe.ignis.config.ConsumerConfig;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.metric.QueueMeters;
import com.phonepe.ignis.scheduler.HandlerExecutor;
import com.phonepe.ignis.storage.EnvelopeAttributes;
import com.phonepe.ignis.storage.FailedMessageRouter;
import com.phonepe.ignis.util.TestMessageHandler;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.entity.MagazineAttributes;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;

import java.util.*;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Covers the transfer-then-delete contract of the consumer: a message may only leave the main
 * magazine once the handler has accepted it or the sideline magazine has taken responsibility for it.
 */
class MagazineConsumerTaskTest {

    private Magazine<String> magazine;
    private Magazine<String> sidelineMagazine;
    private static final long HANDLER_TIMEOUT_IN_MS = 30_000L;

    private final HandlerExecutor handlerExecutor = new HandlerExecutor(4);
    private QueueMeters meters;

    @BeforeEach
    void setUp() {
        magazine = mock(Magazine.class);
        sidelineMagazine = mock(Magazine.class);
        meters = QueueMeters.unmetered("TEST_QUEUE");
        when(magazine.getMagazineIdentifier()).thenReturn("TEST_QUEUE");
    }

    @Test
    void testSuccessfulHandlingDeletesWithoutSidelining() {
        firesThen("msg1");

        task(handler(true)).run();

        verify(sidelineMagazine, never()).load(any(), any());
        assertEquals(1, messagesRetired(magazine));
    }

    @Test
    void testRejectedMessageIsSidelinedThenDeleted() {
        firesThen("msg1");
        when(sidelineMagazine.load(eq(stored("msg1")), any())).thenReturn(true);

        task(handler(false)).run();

        verify(sidelineMagazine, times(1)).load(eq(stored("msg1")), any());
        verify(magazine, times(1)).delete(any());
    }

    /**
     * Transfer then delete: the handler rejected the message and the sideline would not take it.
     * The record in the main magazine is the only copy left, so it must survive for the sweeper to
     * retry.
     */
    @Test
    void testRejectedMessageIsNotDeletedWhenSidelineLoadReturnsFalse() {
        firesThen("msg1");
        when(sidelineMagazine.load(eq(stored("msg1")), any())).thenReturn(false);

        task(handler(false)).run();

        verify(sidelineMagazine, times(1)).load(eq(stored("msg1")), any());
        verify(magazine, never()).delete(any());
    }

    /**
     * The same contract when the sideline load throws, which is the reachable failure mode against
     * Magazine 2's Aerospike storage.
     */
    @Test
    void testRejectedMessageIsNotDeletedWhenSidelineLoadThrows() {
        firesThen("msg1");
        when(sidelineMagazine.load(eq(stored("msg1")), any())).thenThrow(new RuntimeException("sideline down"));

        task(handler(false)).run();

        verify(magazine, never()).delete(any());
    }

    /**
     * A handler that throws takes the same route. Previously the delete happened regardless of
     * whether the sideline had accepted the message.
     */
    @Test
    void testThrowingHandlerDoesNotDeleteWhenSidelineRefuses() {
        firesThen("msg1");
        when(sidelineMagazine.load(eq(stored("msg1")), any())).thenReturn(false);

        task(throwingHandler(Collections.emptySet())).run();

        verify(magazine, never()).delete(any());
    }

    /**
     * An ignorable exception means the message is deliberately dropped, so no sideline write is
     * attempted and the delete must still happen.
     */
    @Test
    void testIgnorableExceptionDeletesWithoutSidelining() {
        firesThen("msg1");

        task(throwingHandler(Set.of(IllegalStateException.class))).run();

        verify(sidelineMagazine, never()).load(any(), any());
        verify(magazine, times(1)).delete(any());
    }

    /**
     * One undeliverable message must not prevent the rest of the batch from being retired.
     */
    @Test
    void testOneFailedSidelineDoesNotBlockTheRestOfTheBatch() {
        when(magazine.fire())
                .thenReturn(stringData("msg1"), stringData("msg2"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(sidelineMagazine.load(eq(stored("msg1")), any())).thenReturn(false);
        when(sidelineMagazine.load(eq(stored("msg2")), any())).thenReturn(true);

        task(handler(false)).run();

        verify(sidelineMagazine, times(1)).load(eq(stored("msg1")), any());
        verify(sidelineMagazine, times(1)).load(eq(stored("msg2")), any());
        verify(magazine, times(1)).delete(any());
    }

    /**
     * The old depth check used {@code <=}, so a queue holding exactly one full batch was judged
     * not ready and the consumer slept for another five seconds - contradicting its own comment.
     * A full batch must go straight to the handler.
     */
    @Test
    void testAFullBatchIsHandedOverWithoutWaiting() {
        when(magazine.fire())
                .thenReturn(stringData("msg1"), stringData("msg2"), stringData("msg3"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final CapturingHandler handler = new CapturingHandler(true);

        final long started = System.currentTimeMillis();
        batchTask(handler, 3, 30).run();
        final long elapsed = System.currentTimeMillis() - started;

        assertEquals(List.of(3), handler.batchSizes);
        assertTrue(elapsed < 5_000, "a full batch must not wait for the batching deadline; waited " + elapsed + "ms");
    }

    /**
     * A batch that never fills is still delivered once the caller's stated wait has elapsed, and
     * the wait is not overshot. The previous fixed five-second sleep could overrun a one-second
     * deadline by almost its whole length.
     */
    @Test
    void testAPartialBatchIsHandedOverAtTheDeadlineWithoutOvershooting() {
        when(magazine.fire())
                .thenReturn(stringData("msg1"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final CapturingHandler handler = new CapturingHandler(true);

        final long started = System.currentTimeMillis();
        batchTask(handler, 10, 1).run();
        final long elapsed = System.currentTimeMillis() - started;

        assertEquals(List.of(1), handler.batchSizes);
        assertTrue(elapsed >= 900, "must wait for the deadline, waited only " + elapsed + "ms");
        assertTrue(elapsed < 3_000, "must not overshoot the deadline, waited " + elapsed + "ms");
    }

    /**
     * Draining more than one batch's worth emits full batches as they fill rather than accumulating
     * everything and flushing once.
     */
    @Test
    void testABacklogIsEmittedAsSuccessiveFullBatches() {
        when(magazine.fire())
                .thenReturn(stringData("m1"), stringData("m2"), stringData("m3"), stringData("m4"), stringData("m5"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final CapturingHandler handler = new CapturingHandler(true);

        batchTask(handler, 2, 1).run();

        assertEquals(List.of(2, 2, 1), handler.batchSizes);
    }

    /**
     * An empty magazine must not be interrogated for depth. The old path issued one metadata batch
     * read per consumer per five-second wait even with nothing to do.
     */
    @Test
    void testAnEmptyMagazineIsNeverAskedForItsDepth() {
        when(magazine.fire())
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));

        batchTask(new CapturingHandler(true), 5, 1).run();

        verify(magazine, never()).getMetaData();
    }

    /**
     * The bug that made the shared pool unsafe: a queue with a standing backlog never returned.
     * <p>
     * The batching loop consulted its deadline only once {@code fire()} came back empty, so while
     * messages kept arriving it emitted full batches forever. Under thread-per-consumer
     * {@code Timer}s that was survivable - the consumer owned its thread. On a bounded shared pool
     * it takes a thread out of circulation for as long as the backlog lasts, and enough of them
     * starve every other consumer on the pool.
     * <p>
     * Mutation check: this fails against the previous implementation not by assertion but by
     * hanging - {@code fire()} never returns null here, which is exactly the production case.
     */
    @Test
    @Timeout(value = 30000, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
    void testABackloggedBatchingConsumerReturnsAtItsDeadline() {
        when(magazine.fire()).thenAnswer(invocation -> stringData("endless"));
        final CapturingHandler handler = new CapturingHandler(true);

        final long started = System.currentTimeMillis();
        batchTask(handler, 2, 1, 1_000L).run();
        final long elapsed = System.currentTimeMillis() - started;

        assertTrue(elapsed < 15_000, "a backlogged consumer must hand its thread back; ran for " + elapsed + "ms");
        assertTrue(!handler.batchSizes.isEmpty(), "it must still have done real work before yielding");
    }

    /**
     * The same unbounded drain in the non-batching path, which had no deadline at all: it looped
     * while {@code fire()} kept returning.
     */
    @Test
    @Timeout(value = 30000, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
    void testABackloggedSingleMessageConsumerReturnsAtItsBudget() {
        when(magazine.fire()).thenAnswer(invocation -> stringData("endless"));

        final long started = System.currentTimeMillis();
        // A one-second budget rather than the production thirty: the property under test is that
        // the loop terminates on the budget at all, and asserting it against the real value would
        // cost this suite thirty seconds to learn nothing extra.
        new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler(true), new ObjectMapper(),
                String.class, null, 1_000L, handlerExecutor, HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false).run();
        final long elapsed = System.currentTimeMillis() - started;

        assertTrue(elapsed < 15_000, "a backlogged consumer must hand its thread back; ran for " + elapsed + "ms");
        assertTrue(messagesRetired(magazine) > 0, "a backlogged consumer must still retire what it consumed");
    }

    /**
     * The production default is what an unconfigured consumer actually gets.
     */
    @Test
    void testTheDefaultRunBudgetIsTheProductionConstant() {
        assertEquals(30_000L, Constants.CONSUMER_RUN_BUDGET_IN_MS);
    }

    /**
     * The budget bounds the turn; it must never cost a delivery. A message is claimed the moment
     * {@code fire()} returns it, so yielding before consuming it would strand it below the fire
     * pointer with no consumer coming - recoverable only by the sweeper, one sweepDuration later.
     */
    @Test
    @Timeout(value = 30000, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
    void testEveryClaimedMessageIsConsumedEvenWhenTheBudgetExpires() {
        when(magazine.fire()).thenAnswer(invocation -> stringData("endless"));
        final CapturingHandler handler = new CapturingHandler(true);

        batchTask(handler, 2, 1, 1_000L).run();

        final int handedOver = handler.batchSizes.stream().mapToInt(Integer::intValue).sum();
        verify(magazine, times(handedOver)).fire();
        assertEquals(handedOver, messagesRetired(magazine));
    }

    @Test
    @Timeout(value = 30000, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
    void testSuccessiveBatchesArriveWholeAndInOrder() {
        when(magazine.fire())
                .thenReturn(stringData("msg1"), stringData("msg2"), stringData("msg3"), stringData("msg4"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final RetainingHandler handler = new RetainingHandler();

        batchTask(handler, 2, 1, 10_000L).run();

        assertEquals(2, handler.batches.size());
        assertEquals(List.of("msg1", "msg2"), handler.batches.get(0));
        assertEquals(List.of("msg3", "msg4"), handler.batches.get(1));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testAnAcceptedBatchIsRetiredInOneCall() {
        when(magazine.fire()).thenReturn(stringData("a"), stringData("b"), stringData("c"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));

        batchTask(handler(true), 3, 1).run();

        final ArgumentCaptor<Collection<MagazineData<String>>> batches =
                ArgumentCaptor.forClass(Collection.class);
        verify(magazine, times(1)).deleteAll(batches.capture());
        assertEquals(3, batches.getValue().size());
        verify(magazine, never()).delete(any());
    }

    /**
     * A handler that never returns must not hold the thread, and the batch it was given must be
     * sidelined rather than lost or silently deleted.
     */
    @Test
    @Timeout(value = 60000, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
    void testATimedOutHandlerSidelinesTheBatchAndReleasesTheThread() {
        firesThen("msg1");
        when(sidelineMagazine.load(any(), any())).thenReturn(true);
        final HandlerExecutor executor = new HandlerExecutor(4);
        final CountDownLatch release = new CountDownLatch(1);
        final MessageHandler<String> hanging = new MessageHandler<>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                return Collections.emptySet();
            }

            @Override
            public boolean handle(String message) throws Exception {
                return handle(List.of(message));
            }

            @Override
            public boolean handle(List<String> messages) throws Exception {
                release.await();
                return true;
            }
        };

        try {
            final long started = System.currentTimeMillis();
            new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), hanging, new ObjectMapper(),
                    String.class, null, 1_000L, executor, 300L, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false).run();
            final long elapsed = System.currentTimeMillis() - started;

            assertTrue(elapsed < 20_000, "the consumer must not wait out a hung handler; waited " + elapsed + "ms");
            verify(sidelineMagazine, atLeastOnce()).load(any(), any());
            verify(magazine, atLeastOnce()).delete(any());
        } finally {
            release.countDown();
            executor.stop();
        }
    }

    /**
     * A timeout must never be treated as ignorable, whatever the handler declares. "Ignorable"
     * means "delete without sidelining", and a timeout says nothing about whether the work was
     * done - the handler may still be running. Applying it would destroy the only copy on a guess.
     */
    @Test
    @Timeout(value = 60000, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
    void testATimeoutIsNeverIgnorableEvenWhenTheHandlerSaysSo() {
        firesThen("msg1");
        when(sidelineMagazine.load(any(), any())).thenReturn(true);
        final HandlerExecutor executor = new HandlerExecutor(4);
        final CountDownLatch release = new CountDownLatch(1);
        final MessageHandler<String> hanging = new MessageHandler<>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                // Declares the broadest possible ignorable set.
                return Set.of(Exception.class, RuntimeException.class);
            }

            @Override
            public boolean handle(String message) throws Exception {
                return handle(List.of(message));
            }

            @Override
            public boolean handle(List<String> messages) throws Exception {
                release.await();
                return true;
            }
        };

        try {
            new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), hanging, new ObjectMapper(),
                    String.class, null, 1_000L, executor, 300L, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false).run();

            verify(sidelineMagazine, atLeastOnce()).load(any(), any());
        } finally {
            release.countDown();
            executor.stop();
        }
    }

    /**
     * The run budget must never cut a linger short. A consumer may be configured to wait up to 300
     * seconds for a batch to fill, which is far beyond the default budget, and the caller's stated
     * latency has to win - so the budget is the greater of the two, not the batching wait alone.
     */
    @Test
    @Timeout(value = 30000, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
    void testTheRunBudgetNeverCutsTheBatchingWaitShort() {
        when(magazine.fire())
                .thenReturn(stringData("msg1"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final CapturingHandler handler = new CapturingHandler(true);

        final long started = System.currentTimeMillis();
        // Budget far shorter than the batching wait: the partial batch must still linger the full
        // two seconds the caller asked for.
        batchTask(handler, 10, 2, 50L).run();
        final long elapsed = System.currentTimeMillis() - started;

        assertEquals(List.of(1), handler.batchSizes);
        assertTrue(elapsed >= 1_900, "the run budget must not truncate the caller's batching wait; waited only "
                + elapsed + "ms");
    }

    /**
     * Moved from IgnisMQManagerTest, which built a manager, a scheduler pool and an Aerospike
     * container per test to exercise a task that needs none of them. These use one mock as both the
     * main and the sideline magazine, so a load and a delete land on the same counter.
     */
    @Test
    void testAMixedDrainDeletesAcceptedAndSidelinesRejectedMessages() {
        final Magazine<String> selfSidelining = mock(Magazine.class);
        when(selfSidelining.load(any(), any())).thenReturn(true);
        when(selfSidelining.fire())
                .thenReturn(stringData("true"), stringData("false"), data(null), null);

        selfSidelinedTask(selfSidelining, new TestMessageHandler(), String.class).run();

        verify(selfSidelining, times(4)).fire();
        verify(selfSidelining, times(1)).load(any(), any());
        assertEquals(3, messagesRetired(selfSidelining));
    }

    /**
     * A non-String type goes through the mapper on the way in, which the String path skips
     * entirely.
     */
    @Test
    void testANonStringMessageIsDeserialisedBeforeReachingTheHandler() {
        final Magazine<String> selfSidelining = mock(Magazine.class);
        when(selfSidelining.load(any(), any())).thenReturn(true);
        when(selfSidelining.fire())
                .thenReturn(data("1"), data("1"), data("0"), data(null), null);

        final MessageHandler<Integer> positiveOnly = new MessageHandler<>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                return Set.of();
            }

            @Override
            public boolean handle(final Integer message) {
                return message > 0;
            }

            @Override
            public boolean handle(final List<Integer> messages) {
                return messages.stream().allMatch(this::handle);
            }
        };

        selfSidelinedTask(selfSidelining, positiveOnly, Integer.class).run();

        verify(selfSidelining, times(5)).fire();
        verify(selfSidelining, times(1)).load(any(), any());
        assertEquals(4, messagesRetired(selfSidelining));
    }

    /**
     * Seven messages at a batch size of three: two full batches and a remainder held until the
     * batching deadline.
     * <p>
     * The consumer no longer reads magazine depth to decide it is ready - the messages themselves
     * are the signal - so the exact number of {@code fire()} calls is now a function of the poll
     * interval and not something worth pinning. What the messages did is.
     */
    @Test
    void testABatchedDrainSidelinesOnlyTheRejectedBatch() {
        final Magazine<String> selfSidelining = mock(Magazine.class);
        when(selfSidelining.load(any(), any())).thenReturn(true);
        when(selfSidelining.fire()).thenReturn(stringData("true"), stringData("false"), stringData("true"),
                stringData("true"), stringData("true"), stringData("true"), data(null), null);

        new MagazineConsumerTask<>(selfSidelining, new FailedMessageRouter(selfSidelining, null, 0), new TestMessageHandler(),
                new ObjectMapper(), String.class,
                BatchingConfig.builder().maxBatchSize(3).maxWaitTimeInSecs(1).build(),
                Constants.CONSUMER_RUN_BUDGET_IN_MS, handlerExecutor, HANDLER_TIMEOUT_IN_MS,
                meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false).run();

        // The rejected batch is sidelined message by message; both accepted batches are deleted.
        verify(selfSidelining, times(3)).load(any(), any());
        assertEquals(7, messagesRetired(selfSidelining));
        // Depth is never consulted: that read was one per consumer per wait, with nothing to do.
        verify(selfSidelining, never()).getMetaData();
    }

    /**
     * Anything other than NOTHING_TO_FIRE means the magazine could not answer, so the drain stops
     * and the next scheduled run retries rather than spinning on a failing backend.
     */
    @Test
    void testAFiringFailureStopsTheDrain() {
        when(magazine.fire())
                .thenThrow(new MagazineException(ErrorCode.INTERNAL_ERROR, "some error", null))
                .thenReturn(null);

        task(handler(true)).run();

        verify(magazine, times(1)).fire();
    }

    /**
     * The same stop, for a failure that is not a MagazineException at all.
     */
    @Test
    void testAnUnexpectedFiringFailureAlsoStopsTheDrain() {
        when(magazine.fire())
                .thenThrow(new RuntimeException("generic error"))
                .thenReturn(null);

        task(handler(true)).run();

        verify(magazine, times(1)).fire();
    }

    /**
     * RETRIES_EXHAUSTED means the claim itself may not have completed, so there is no message
     * in hand to retire - deleting anything here would destroy a record nobody has seen.
     */
    @Test
    void testRetriesExhaustedStopsTheDrainWithoutDeletingData() {
        when(magazine.fire()).thenThrow(new MagazineException(ErrorCode.RETRIES_EXHAUSTED,
                "data may remain", null));

        task(handler(true)).run();

        verify(magazine).fire();
        verify(magazine, never()).delete(any());
    }

    /**
     * The accepting counterpart of testThrowingHandlerDoesNotDeleteWhenSidelineRefuses.
     */
    @Test
    void testThrowingHandlerDeletesOnceTheSidelineHasAccepted() {
        firesThen("msg1");
        when(sidelineMagazine.load(eq(stored("msg1")), any())).thenReturn(true);

        task(throwingHandler(Collections.emptySet())).run();

        verify(sidelineMagazine, times(1)).load(any(), any());
        verify(magazine, times(1)).delete(any());
    }

    /**
     * A payload that will not deserialise is handled per message, before the batch reaches the
     * handler. The handler declares JsonProcessingException ignorable, so the message is deleted
     * there and then left out of the batch. Nothing survives for the handler to take, so the turn
     * ends there rather than handing it an empty list and retiring the same record a second time.
     */
    @Test
    void testAnUndeserialisableMessageIsDroppedBeforeTheHandlerSeesIt() {
        final Magazine<String> selfSidelining = mock(Magazine.class);
        when(selfSidelining.fire()).thenReturn(data("not-valid-json{{{"), (MagazineData<String>) null);

        final MessageHandler<Integer> handler = new MessageHandler<>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                return Set.of(JsonProcessingException.class);
            }

            @Override
            public boolean handle(final Integer message) {
                return true;
            }

            @Override
            public boolean handle(final List<Integer> messages) {
                return true;
            }
        };

        selfSidelinedTask(selfSidelining, handler, Integer.class).run();

        verify(selfSidelining, times(1)).delete(any());
        verify(selfSidelining, never()).load(any(), any());
    }

    /**
     * A message dealt with during deserialisation has already been disposed of, so the batch's own
     * outcome must not reach it again. Rejecting the rest of the batch used to sideline the poison
     * payload a second time, leaving two copies of it in the sideline for one delivery.
     */
    @Test
    void testAPoisonMessageIsNotSidelinedTwiceWhenTheRestOfTheBatchIsRejected() {
        when(magazine.fire())
                .thenReturn(data("not-valid-json{{{"), data("5"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(sidelineMagazine.load(any(), any())).thenReturn(true);

        integerBatchTask(rejectingIntegerHandler()).run();

        verify(sidelineMagazine, times(1)).load(eq("not-valid-json{{{"), any());
        verify(sidelineMagazine, times(1)).load(eq("5"), any());
    }

    /**
     * The single-message path has nothing left to hand over once its only message has been dealt
     * with, so the handler is not called at all. It previously received an empty list, which a
     * handler written against {@code handle(M)} cannot even see.
     */
    @Test
    void testAnUnreadableSingleMessageNeverReachesTheHandler() {
        when(magazine.fire())
                .thenReturn(data("not-valid-json{{{"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(sidelineMagazine.load(any(), any())).thenReturn(true);
        final IntegerDispatchRecordingHandler handler = new IntegerDispatchRecordingHandler();

        new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler, new ObjectMapper(),
                Integer.class, null, Constants.CONSUMER_RUN_BUDGET_IN_MS, handlerExecutor,
                HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false).run();

        assertTrue(handler.single.isEmpty(), "there is no message to hand to handle(M)");
        assertTrue(handler.batched.isEmpty(), "and no batch to hand to handle(List) either");
    }

    /**
     * The transfer-then-delete rule, on the path that used to bypass it. A record the sideline
     * would not take is left in the main magazine for the sweeper - and the rest of the batch
     * succeeding must not delete it, because that record is the only copy of the payload left
     * anywhere.
     */
    @Test
    void testASidelineRefusalSurvivesTheRestOfTheBatchSucceeding() {
        when(magazine.fire())
                .thenReturn(data("not-valid-json{{{"), data("5"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(sidelineMagazine.load(any(), any())).thenReturn(false);

        integerBatchTask(acceptingIntegerHandler()).run();

        assertEquals(1, messagesRetired(magazine));
    }

    @Test
    void testAQueueWithoutBatchingCallsTheSingleMessageOverload() {
        firesThen("msg1");
        final DispatchRecordingHandler handler = new DispatchRecordingHandler();

        task(handler).run();

        assertEquals(List.of("msg1"), handler.single,
                "a non-batching queue must hand the message to handle(M)");
        assertTrue(handler.batched.isEmpty(),
                "a non-batching queue must not wrap a single message in a list");
    }

    /**
     * The converse: configuring batching must not start routing through the single overload.
     */
    @Test
    void testABatchingQueueCallsTheListOverload() {
        when(magazine.fire())
                .thenReturn(stringData("msg1"), stringData("msg2"))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final DispatchRecordingHandler handler = new DispatchRecordingHandler();

        batchTask(handler, 2, 1).run();

        assertEquals(List.of(List.of("msg1", "msg2")), handler.batched);
        assertTrue(handler.single.isEmpty());
    }

    @Test
    void testKeyBusyPausesTheQueueForEveryConsumer() {
        when(magazine.fire()).thenThrow(MagazineException.propagate(new AerospikeException(ResultCode.KEY_BUSY)));
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD);

        consumer(backoff).run();
        consumer(backoff).run();

        assertTrue(backoff.paused(OptionalInt.empty()));
        verify(magazine, times(1)).fire();
    }

    @Test
    void testNonTransientFailureDoesNotPause() {
        when(magazine.fire()).thenThrow(new MagazineException(ErrorCode.INTERNAL_ERROR, "boom", null));
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD);

        consumer(backoff).run();
        consumer(backoff).run();

        assertFalse(backoff.paused(OptionalInt.empty()));
        verify(magazine, times(2)).fire();
    }

    @Test
    void testAnIdleQueuePausesUntilWoken() {
        when(magazine.fire()).thenReturn(null);
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD);

        consumer(backoff).run();
        consumer(backoff).run();
        verify(magazine, times(1)).fire();

        backoff.wake();
        consumer(backoff).run();
        verify(magazine, times(2)).fire();
    }

    @Test
    void testActiveShardsEndTheIdlePause() {
        when(magazine.fire()).thenReturn(null);
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD);
        consumer(backoff).run();

        when(magazine.activeFireShardCount()).thenReturn(OptionalInt.of(0));
        consumer(backoff).run();
        verify(magazine, times(1)).fire();

        when(magazine.activeFireShardCount()).thenReturn(OptionalInt.of(2));
        consumer(backoff).run();
        verify(magazine, times(2)).fire();
    }

    @Test
    void testADeliveryDoesNotLeaveTheQueueIdle() {
        when(magazine.fire()).thenReturn(MagazineData.<String>builder().data("\"m\"").build(), (MagazineData<String>) null);
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD);

        consumer(backoff).run();

        assertFalse(backoff.paused(OptionalInt.empty()));
    }

    @Test
    void testAFailedRunIsNotIdle() {
        when(magazine.fire()).thenThrow(new MagazineException(ErrorCode.INTERNAL_ERROR, "boom", null));
        final PollBackoff backoff = new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD);

        consumer(backoff).run();

        assertFalse(backoff.paused(OptionalInt.empty()));
    }

    @SuppressWarnings("unchecked")
    @Test
    void handlerSeesTheEnvelope() {
        when(magazine.fire())
                .thenReturn(new MagazineData<>(stored("msg1"), 1, 0, "TEST_QUEUE",
                        EnvelopeAttributes.forPublish("order-1", Map.of("tenant", "t1"))))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final List<Envelope<String>> seen = new ArrayList<>();

        task(new TestMessageHandler() {
            @Override
            public boolean handleEnvelope(final Envelope<String> envelope) {
                seen.add(envelope);
                return true;
            }
        }).run();

        assertEquals(1, seen.size());
        assertEquals("order-1", seen.get(0).getId());
        assertEquals(Map.of("tenant", "t1"), seen.get(0).getHeaders());
        assertEquals("msg1", seen.get(0).getPayload());
    }

    @Test
    void sidelinedMessageCarriesAttemptAndReason() {
        when(magazine.fire())
                .thenReturn(new MagazineData<>(stored("msg1"), 1, 0, "TEST_QUEUE",
                        EnvelopeAttributes.forPublish("order-1", null)))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        final ArgumentCaptor<MagazineAttributes> sidelined = ArgumentCaptor.forClass(MagazineAttributes.class);
        when(sidelineMagazine.load(eq(stored("msg1")), sidelined.capture())).thenReturn(true);

        task(handler(false)).run();

        final Envelope<String> envelope = EnvelopeAttributes.toEnvelope(sidelined.getValue(), "msg1");
        assertEquals("order-1", envelope.getId());
        assertEquals(1, envelope.getAttempt());
        assertEquals(IgnisMetrics.REASON_REJECTED, envelope.getLastError());
        assertTrue(Objects.nonNull(envelope.getSidelinedAt()));
    }

    @Test
    void sidelinedLegacyMessageCountsItsAttemptAndKeepsTheExceptionReason() {
        firesThen("msg1");
        final ArgumentCaptor<MagazineAttributes> sidelined = ArgumentCaptor.forClass(MagazineAttributes.class);
        when(sidelineMagazine.load(eq(stored("msg1")), sidelined.capture())).thenReturn(true);

        task(throwingHandler(Collections.emptySet())).run();

        final Envelope<String> envelope = EnvelopeAttributes.toEnvelope(sidelined.getValue(), "msg1");
        assertEquals(1, envelope.getAttempt());
        assertTrue(envelope.getLastError().startsWith(IgnisMetrics.REASON_EXCEPTION + ": "),
                envelope.getLastError());
    }

    @Test
    void stoppingConsumerClaimsNothing() {
        stoppingTask(handler(true), () -> true).run();
        verify(magazine, never()).fire();
    }

    @Test
    void handlerInterruptedByShutdownIsRequeuedUnchangedNotSidelined() {
        final MagazineAttributes attributes = EnvelopeAttributes.forPublish("order-1", null);
        when(magazine.fire())
                .thenReturn(new MagazineData<>(stored("msg1"), 1, 0, "TEST_QUEUE", attributes))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
        when(magazine.reload(eq(stored("msg1")), same(attributes))).thenReturn(true);
        final boolean[] stopping = {false};

        stoppingTask(new TestMessageHandler() {
            @Override
            public boolean handleEnvelope(final Envelope<String> envelope) throws InterruptedException {
                stopping[0] = true;
                throw new InterruptedException("shutdown");
            }
        }, () -> stopping[0]).run();

        verify(magazine, times(1)).reload(eq(stored("msg1")), same(attributes));
        verify(magazine, times(1)).delete(any());
        verify(sidelineMagazine, never()).load(any(), any());
        assertTrue(Thread.interrupted(), "interrupt status is restored");
    }

    @Test
    void messageAtItsAttemptLimitGoesToTheDeadStoreNotTheSideline() {
        firesThen("msg1");
        final Magazine<String> dead = mock(Magazine.class);
        when(dead.load(eq(stored("msg1")), any())).thenReturn(true);

        new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, dead, 1), handler(false),
                new ObjectMapper(), String.class, null, Constants.CONSUMER_RUN_BUDGET_IN_MS, handlerExecutor,
                HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false).run();

        verify(dead, times(1)).load(eq(stored("msg1")), any());
        verify(sidelineMagazine, never()).load(any(), any());
        verify(magazine, times(1)).delete(any());
    }

    private MagazineConsumerTask<String> stoppingTask(final MessageHandler<String> handler,
                                                     final java.util.function.BooleanSupplier stopping) {
        return new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler, new ObjectMapper(),
                String.class, null, Constants.CONSUMER_RUN_BUDGET_IN_MS,
                handlerExecutor, HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD),
                stopping);
    }

    private static int messagesRetired(final Magazine<String> magazine) {
        final ArgumentCaptor<Collection<MagazineData<String>>> batches =
                ArgumentCaptor.forClass(Collection.class);
        verify(magazine, atLeast(0)).deleteAll(batches.capture());
        final ArgumentCaptor<MagazineData<String>> singles = ArgumentCaptor.forClass(MagazineData.class);
        verify(magazine, atLeast(0)).delete(singles.capture());
        return batches.getAllValues().stream().mapToInt(Collection::size).sum()
                + singles.getAllValues().size();
    }

    private MagazineConsumerTask<String> batchTask(final MessageHandler<String> handler,
                                                   final int maxBatchSize, final int maxWaitSeconds) {
        return new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler, new ObjectMapper(),
                String.class, BatchingConfig.builder()
                .maxBatchSize(maxBatchSize).maxWaitTimeInSecs(maxWaitSeconds).build(),
                Constants.CONSUMER_RUN_BUDGET_IN_MS, handlerExecutor, HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false);
    }

    private MagazineConsumerTask<String> batchTask(final MessageHandler<String> handler,
                                                   final int maxBatchSize, final int maxWaitSeconds,
                                                   final long runBudgetMillis) {
        return new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler, new ObjectMapper(),
                String.class, BatchingConfig.builder()
                .maxBatchSize(maxBatchSize).maxWaitTimeInSecs(maxWaitSeconds).build(), runBudgetMillis,
                handlerExecutor, HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false);
    }

    private MagazineConsumerTask<Integer> integerBatchTask(final MessageHandler<Integer> handler) {
        return new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler, new ObjectMapper(),
                Integer.class, BatchingConfig.builder().maxBatchSize(2).maxWaitTimeInSecs(1).build(),
                Constants.CONSUMER_RUN_BUDGET_IN_MS, handlerExecutor, HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false);
    }

    private static MessageHandler<Integer> rejectingIntegerHandler() {
        return integerHandler(false);
    }

    private static MessageHandler<Integer> acceptingIntegerHandler() {
        return integerHandler(true);
    }

    private static MessageHandler<Integer> integerHandler(final boolean outcome) {
        return new MessageHandler<>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                return Set.of();
            }

            @Override
            public boolean handle(final Integer message) {
                return outcome;
            }

            @Override
            public boolean handle(final List<Integer> messages) {
                return outcome;
            }
        };
    }

    private <T> MagazineConsumerTask<T> selfSidelinedTask(final Magazine<String> selfSidelining,
                                                          final MessageHandler<T> handler,
                                                          final Class<T> clazz) {
        return new MagazineConsumerTask<>(selfSidelining, new FailedMessageRouter(selfSidelining, null, 0), handler, new ObjectMapper(),
                clazz, null, Constants.CONSUMER_RUN_BUDGET_IN_MS, handlerExecutor,
                HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false);
    }

    private void firesThen(final String message) {
        when(magazine.fire())
                .thenReturn(stringData(message))
                .thenThrow(new MagazineException(ErrorCode.NOTHING_TO_FIRE, "nothing", null));
    }

    private MagazineConsumerTask<String> consumer(final PollBackoff backoff) {
        return new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler(true), new ObjectMapper(),
                String.class, null, Constants.CONSUMER_RUN_BUDGET_IN_MS,
                handlerExecutor, HANDLER_TIMEOUT_IN_MS, meters, backoff, () -> false);
    }

    private MagazineConsumerTask<String> task(final MessageHandler<String> handler) {
        return new MagazineConsumerTask<>(magazine, new FailedMessageRouter(sidelineMagazine, null, 0), handler, new ObjectMapper(),
                String.class, null, Constants.CONSUMER_RUN_BUDGET_IN_MS,
                handlerExecutor, HANDLER_TIMEOUT_IN_MS, meters, new PollBackoff(ConsumerConfig.builder().build(), DeliveryProfile.STANDARD), () -> false);
    }

    /**
     * A record holding exactly the text given, with no encoding applied.
     * <p>
     * This is the raw storage form. Use it for payloads that are already in their stored shape -
     * a JSON number for an {@code Integer} queue, or deliberately corrupt text - and
     * {@link #stringData} for a String queue, whose stored form is quoted.
     */
    private static MagazineData<String> data(final String message) {
        return MagazineData.<String>builder()
                .magazineIdentifier("TEST_QUEUE")
                .shard(1)
                .data(message)
                .firePointer(1)
                .build();
    }

    /**
     * A record for a String queue in the form {@code publish()} would actually have stored it.
     * <p>
     * {@code MagazineQueue.publish} JSON-encodes every payload, so a String queue holds
     * {@code "msg1"} with its quotes - never the bare {@code msg1}. Staging the bare text would
     * stage a record ignisMQ could not have written, and now that the consumer decodes every
     * payload rather than handing String through untouched, such a record is indistinguishable
     * from genuine corruption and is sidelined as unreadable. Which is the correct treatment of
     * it, and the reason the fixture has to be faithful.
     */
    private static MagazineData<String> stringData(final String message) {
        return data(stored(message));
    }

    /**
     * The stored text for a String payload. This is what the sideline and the shovel move around,
     * so it is also what a {@code sidelineMagazine.load(...)} assertion has to name.
     */
    private static String stored(final String message) {
        try {
            return new ObjectMapper().writeValueAsString(message);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("could not stage " + message, e);
        }
    }

    private static MessageHandler<String> handler(final boolean outcome) {
        return new MessageHandler<>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                return Collections.emptySet();
            }

            @Override
            public boolean handle(final String message) {
                return outcome;
            }

            @Override
            public boolean handle(final List<String> messages) {
                return outcome;
            }
        };
    }

    private static MessageHandler<String> throwingHandler(final Set<Class<?>> ignorable) {
        return new MessageHandler<>() {
            @Override
            public Set<Class<?>> getIgnorableExceptions() {
                return ignorable;
            }

            @Override
            public boolean handle(final String message) {
                throw new IllegalStateException("boom");
            }

            @Override
            public boolean handle(final List<String> messages) {
                throw new IllegalStateException("boom");
            }
        };
    }

    /**
     * {@link DispatchRecordingHandler} for a type that has to go through the mapper.
     */
    private static final class IntegerDispatchRecordingHandler implements MessageHandler<Integer> {
        private final List<Integer> single = Collections.synchronizedList(new ArrayList<>());
        private final List<List<Integer>> batched = Collections.synchronizedList(new ArrayList<>());

        @Override
        public Set<Class<?>> getIgnorableExceptions() {
            return Set.of();
        }

        @Override
        public boolean handle(final Integer message) {
            single.add(message);
            return true;
        }

        @Override
        public boolean handle(final List<Integer> messages) {
            batched.add(List.copyOf(messages));
            return true;
        }
    }

    /**
     * Records the shape of every batch the consumer hands over.
     */
    private static final class CapturingHandler implements MessageHandler<String> {
        private final List<Integer> batchSizes = Collections.synchronizedList(new ArrayList<>());
        private final boolean outcome;

        private CapturingHandler(final boolean outcome) {
            this.outcome = outcome;
        }

        @Override
        public Set<Class<?>> getIgnorableExceptions() {
            return Set.of();
        }

        @Override
        public boolean handle(final String message) {
            return outcome;
        }

        @Override
        public boolean handle(final List<String> messages) {
            batchSizes.add(messages.size());
            return outcome;
        }
    }

    /**
     * Keeps the contents of every batch, which {@code CapturingHandler} reduces to a size.
     */
    private static final class RetainingHandler implements MessageHandler<String> {
        private final List<List<String>> batches = Collections.synchronizedList(new ArrayList<>());

        @Override
        public Set<Class<?>> getIgnorableExceptions() {
            return Set.of();
        }

        @Override
        public boolean handle(final String message) {
            return handle(List.of(message));
        }

        @Override
        public boolean handle(final List<String> messages) {
            batches.add(messages);
            return true;
        }
    }

    /**
     * Records which overload was called, and delegates neither way.
     */
    private static final class DispatchRecordingHandler implements MessageHandler<String> {
        private final List<String> single = Collections.synchronizedList(new ArrayList<>());
        private final List<List<String>> batched = Collections.synchronizedList(new ArrayList<>());

        @Override
        public Set<Class<?>> getIgnorableExceptions() {
            return Set.of();
        }

        @Override
        public boolean handle(final String message) {
            single.add(message);
            return true;
        }

        @Override
        public boolean handle(final List<String> messages) {
            batched.add(List.copyOf(messages));
            return true;
        }
    }
}
