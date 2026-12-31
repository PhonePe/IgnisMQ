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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.phonepe.ignis.common.Envelope;
import com.phonepe.ignis.common.MessageHandler;
import com.phonepe.ignis.config.BatchingConfig;
import com.phonepe.ignis.metric.IgnisMetrics;
import com.phonepe.ignis.metric.QueueMeters;
import com.phonepe.ignis.scheduler.HandlerExecutor;
import com.phonepe.ignis.scheduler.HandlerSaturatedException;
import com.phonepe.ignis.storage.EnvelopeAttributes;
import com.phonepe.ignis.storage.StorageFailures;
import com.phonepe.ignis.utils.Constants;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineException;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * @author shantanu.tiwari
 */
@Slf4j
public final class MagazineConsumerTask<M> implements Runnable {

    private static final long POLL_INTERVAL_IN_MS = 200L;
    private static final String LAST_ERROR_FORMAT = "%s: %s: %s";
    private final Magazine<String> magazine;
    private final Magazine<String> sidelineMagazine;
    private final MessageHandler<M> messageHandler;
    private final ObjectReader reader;
    private final BatchingConfig batchingConfig;
    private final long runBudgetMillis;
    private final HandlerExecutor handlerExecutor;
    private final long handlerTimeoutMillis;
    private final QueueMeters meters;
    private final PollBackoff backoff;
    private final BooleanSupplier stopping;
    // Per run: messages fired, and whether the last poll was answered "nothing to fire".
    private int fired;
    private boolean drained;

    public MagazineConsumerTask(final Magazine<String> magazine,
                                final Magazine<String> sidelineMagazine,
                                final MessageHandler<M> messageHandler,
                                final ObjectMapper mapper,
                                final Class<M> clazz,
                                final BatchingConfig batchingConfig,
                                final long runBudgetMillis,
                                final HandlerExecutor handlerExecutor,
                                final long handlerTimeoutMillis,
                                final QueueMeters meters,
                                final PollBackoff backoff,
                                final BooleanSupplier stopping) {
        this.stopping = Objects.requireNonNull(stopping, "stopping");
        this.backoff = Objects.requireNonNull(backoff, "backoff");
        this.handlerExecutor = Objects.requireNonNull(handlerExecutor, "handlerExecutor");
        this.meters = Objects.requireNonNull(meters, "meters");
        this.handlerTimeoutMillis = handlerTimeoutMillis;
        this.runBudgetMillis = runBudgetMillis;
        this.magazine = magazine;
        this.sidelineMagazine = sidelineMagazine;
        this.messageHandler = messageHandler;
        // Every payload is decoded, whatever M is. publish() JSON-encodes unconditionally, so the
        // read side has to decode unconditionally to match it - including for String and the
        // primitives, which used to be handed back as the stored text and so arrived quoted and
        // escaped.
        // Resolved once: readValue(String, Class) looks the deserialiser up on every call, and this
        // one runs per message.
        this.reader = mapper.readerFor(clazz);
        this.batchingConfig = batchingConfig;
    }

    @Override
    public void run() {
        if (backoff.paused(magazine.activeFireShardCount())) {
            return;
        }
        fired = 0;
        drained = false;
        try {
            log.debug("Started consumer for queue {}", magazine.getMagazineIdentifier());
            final long startTime = System.currentTimeMillis();
            if (Objects.nonNull(batchingConfig)) {
                batchConsume(startTime);
            } else {
                consumeSingleMessage(startTime + runBudgetMillis);
            }
            log.debug("Completed consumption for queue {}", magazine.getMagazineIdentifier());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Fatal!!! Consumer task interrupted for queue {}", magazine.getMagazineIdentifier(), e);
        } catch (Exception e) {
            log.error("Fatal!!! Error running consumer task...", e);
        }
        if (fired == 0 && drained) {
            backoff.idle();
        }
    }

    /**
     * Consumes one message at a time until the magazine is empty or the run budget expires.
     *
     * @param deadline when this invocation must hand its thread back.
     */
    private void consumeSingleMessage(final long deadline) {
        // One list for the whole run, refilled per message. consume() never hands it to user code -
        // the handler is given the decoded messages, which are freshly allocated each time.
        final List<MagazineData<String>> batch = new ArrayList<>(1);
        while (!Thread.currentThread().isInterrupted() && !stopping.getAsBoolean()) {
            final MagazineData<String> magazineData = fireFromMagazine();
            if (Objects.isNull(magazineData)) {
                return;
            }
            // Consume first, check the budget second. A message is claimed the moment fire()
            // returns it, so abandoning it here would leave it below the fire pointer with no
            // consumer coming - recoverable only by the sweeper, one sweepDuration later. The
            // budget bounds the turn; it must never cost a delivery.
            batch.clear();
            batch.add(magazineData);
            consume(batch);
            if (budgetExhausted(deadline)) {
                return;
            }
        }
    }

    /**
     * Fills batches from the magazine, flushing on whichever comes first: a full batch, or the
     * configured wait elapsing.
     */
    private void batchConsume(final long startTime) throws InterruptedException {
        final long lingerMillis = batchingConfig.getMaxWaitTimeInSecs() * 1000L;
        final long lingerDeadline = startTime + lingerMillis;
        final long runDeadline = startTime + Math.max(lingerMillis, runBudgetMillis);
        final int maxBatchSize = batchingConfig.getMaxBatchSize();
        List<MagazineData<String>> batch = new ArrayList<>(maxBatchSize);

        boolean filling = true;
        while (filling && !Thread.currentThread().isInterrupted() && !stopping.getAsBoolean()) {
            final MagazineData<String> magazineData = fireFromMagazine();
            if (Objects.nonNull(magazineData)) {
                batch.add(magazineData);
                // A full batch goes now. The old code compared depth with <=, so it slept for five
                // more seconds at exactly the moment a complete batch had become available.
                if (batch.size() >= maxBatchSize) {
                    consume(batch);
                    batch = new ArrayList<>(maxBatchSize);
                    // Checked here and not on every fire: a batch already in hand is finished
                    // rather than abandoned, so the budget bounds the turn without splitting a
                    // batch the caller asked for. The batch was just flushed, so stopping here
                    // leaves nothing behind for the trailing flush to pick up.
                    filling = !budgetExhausted(runDeadline);
                }
            } else {
                try {
                    filling = linger(batch.isEmpty(), lingerDeadline);
                } catch (InterruptedException e) {
                    batch.forEach(this::requeue);
                    throw e;
                }
            }
        }

        if (!batch.isEmpty()) {
            consume(batch);
        }
    }

    /**
     * Waits a little for a partial batch to fill.
     * <p>
     * Nothing pending means nothing to wait for. Lingering on an empty batch would hold the thread
     * for the whole configured wait on an idle queue, which is the opposite of what the setting is
     * for: it bounds how long a <em>partial</em> batch may be held open, not how long an empty
     * consumer should block.
     *
     * @return true when the caller should keep filling, false when this turn is over.
     */
    private boolean linger(final boolean batchEmpty, final long lingerDeadline) throws InterruptedException {
        final long remaining = lingerDeadline - System.currentTimeMillis();
        if (batchEmpty || remaining <= 0 || stopping.getAsBoolean()) {
            return false;
        }
        // Never sleep past the deadline. A fixed five-second sleep could overshoot the caller's
        // stated wait by almost its whole length.
        Thread.sleep(Math.min(POLL_INTERVAL_IN_MS, remaining));
        return true;
    }

    private boolean budgetExhausted(final long deadline) {
        if (System.currentTimeMillis() < deadline) {
            return false;
        }
        meters.budgetExhausted();
        log.debug("Consumer for queue {} reached its run budget; yielding its thread and resuming " +
                "on the next scheduled run", magazine.getMagazineIdentifier());
        return true;
    }

    /** @return the next message, or null when there is none or the fire failed. */
    private MagazineData<String> fireFromMagazine() {
        drained = false;
        try {
            final MagazineData<String> magazineData = magazine.fire();
            if (Objects.isNull(magazineData)) {
                return nothingToFire();
            }
            meters.polled(true);
            fired++;
            backoff.wake();
            return magazineData;
        } catch (MagazineException e) {
            if (e.getErrorCode().equals(ErrorCode.NOTHING_TO_FIRE)) {
                return nothingToFire();
            }
            logExceptionInFiring(e);
        } catch (Exception e) {
            logExceptionInFiring(e);
        }
        return null;
    }

    private MagazineData<String> nothingToFire() {
        meters.polled(false);
        drained = true;
        return null;
    }

    private void consume(final List<MagazineData<String>> batch) {
        meters.recordConsume(() -> {
            log.debug("Consuming messages {}", batch);
            final List<Envelope<M>> messages = decodeAndDropUnreadable(batch);
            if (messages.isEmpty()) {
                // Nothing the handler could be given. What is left carries no payload at all, so
                // there is nothing to preserve and it is simply retired.
                magazine.deleteAll(batch);
                return;
            }
            try {
                if (Boolean.TRUE.equals(handle(messages))) {
                    magazine.deleteAll(batch);
                    meters.acked(batch.size());
                } else {
                    batch.forEach(data -> sidelineThenDelete(data, IgnisMetrics.REASON_REJECTED,
                            IgnisMetrics.REASON_REJECTED));
                }
            } catch (Exception e) {
                if (interruptedByShutdown(e)) {
                    batch.forEach(this::requeue);
                    Thread.currentThread().interrupt();
                } else {
                    batch.forEach(data -> dispose(data, e, handlerFailureReason(e)));
                }
            }
        });
    }

    /**
     * Decodes the batch, and <b>removes from it</b> any message this method had to deal with itself.
     * <p>
     * A payload that cannot be read is sidelined and deleted here and now, so its fate is already
     * settled. Leaving it in the batch would let the handler's answer settle it a second time -
     * storing a second copy of it in the sideline, or deleting the copy the sideline refused. So the
     * batch is left holding exactly the records the handler's answer still decides.
     * <p>
     * A record with no payload at all stays in the batch: there is nothing to hand to a handler, but
     * the record is still ours to retire.
     *
     * @return one message per record still in the batch that had a payload.
     */
    private List<Envelope<M>> decodeAndDropUnreadable(final List<MagazineData<String>> batch) {
        final List<Envelope<M>> messages = new ArrayList<>(batch.size());
        final Iterator<MagazineData<String>> records = batch.iterator();
        while (records.hasNext()) {
            final MagazineData<String> item = records.next();
            final String payload = item.getData();
            if (Objects.isNull(payload)) {
                continue;
            }
            try {
                messages.add(EnvelopeAttributes.toEnvelope(item.getAttributes(), reader.readValue(payload)));
            } catch (JsonProcessingException e) {
                records.remove();
                dispose(item, e, IgnisMetrics.REASON_UNREADABLE);
            }
        }
        return messages;
    }

    /**
     * Retires a message that failed, under the reason the <b>caller</b> chose.
     * <p>
     * The reason is a property of where the failure happened, not of the exception's type: a handler
     * is free to throw a Jackson exception of its own, and that is still a handler failing rather
     * than a payload ignisMQ could not read.
     */
    private void dispose(final MagazineData<String> magazineData,
                         final Exception e,
                         final String reason) {
        log.error("Message from queue {} retired as {}: {}", magazine.getMagazineIdentifier(), reason,
                magazineData.getData(), e);
        if (isExceptionIgnorable(e)) {
            meters.ignored();
            magazine.delete(magazineData);
            return;
        }
        sidelineThenDelete(magazineData, reason, lastError(reason, e));
    }

    /**
     * Removes the message from the main magazine only once the sideline magazine has accepted it.
     * <p>
     * If the transfer fails the record is deliberately left in place. It sits below the fire pointer,
     * so no consumer will see it again, but that is precisely the range the sweeper scans once the
     * delivery-time watermark has moved past it, and it will retry the same transfer. Deleting it
     * here instead would remove the only remaining copy.
     */
    private void sidelineThenDelete(final MagazineData<String> magazineData, final String reason,
                                    final String error) {
        if (transferToSideline(magazineData, error)) {
            meters.sidelined(reason);
            magazine.delete(magazineData);
        } else {
            meters.sidelineRefused(IgnisMetrics.REASON_SIDELINE_REFUSED);
            log.error("Could not sideline message from queue {}; leaving it in the main magazine for " +
                    "the sweeper rather than deleting it", magazine.getMagazineIdentifier());
        }
    }

    /**
     * @return true when the payload is safely in the sideline magazine, or when there is no payload
     * to preserve in the first place.
     */
    private boolean transferToSideline(final MagazineData<String> magazineData, final String error) {
        final String message = magazineData.getData();
        if (Objects.isNull(message) || message.isEmpty()) {
            return true;
        }
        try {
            log.warn("Sidelining the messages '{}' to sideline magazine...", message);
            return sidelineMagazine.load(message, EnvelopeAttributes.failed(magazineData.getAttributes(), error));
        } catch (Exception e) {
            log.error("Exception sidelining message '{}'", message, e);
            return false;
        }
    }

    private void logExceptionInFiring(Exception e) {
        if (StorageFailures.isTransient(e)) {
            // Contention, not a fault: pause this queue's polls, no stack per event.
            backoff.pause();
            meters.pollBusy();
            final int suppressed = backoff.warnable();
            if (suppressed >= 0) {
                log.warn("Transient storage failure firing from queue {}, pausing its polls ({} more " +
                        "suppressed in the last minute): {}", magazine.getMagazineIdentifier(), suppressed,
                        rootMessage(e));
            }
            return;
        }
        log.error("Magazine exception in consumer task of queue {}. Gracefully ignoring..." +
                " New task will be created once this is completed", magazine.getMagazineIdentifier(), e);
    }

    private static String rootMessage(final Throwable e) {
        Throwable root = e;
        for (int depth = 1; depth < Constants.MAX_CAUSE_DEPTH && Objects.nonNull(root.getCause()); depth++) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }

    private Boolean handle(final List<Envelope<M>> messages) throws Exception {
        // Only for a batching consumer. A single-message consumer hands over exactly one every
        // time, so the summary would be a constant 1 - and an operator reading it would fairly
        // conclude that batching was configured and permanently underfilling.
        if (Objects.nonNull(batchingConfig)) {
            meters.handlerBatch(messages.size());
        }
        final long startNanos = System.nanoTime();
        String outcome = IgnisMetrics.SUCCESS;
        try {
            return callHandler(messages);
        } catch (HandlerTimeoutException e) {
            outcome = IgnisMetrics.REASON_TIMEOUT;
            throw e;
        } catch (HandlerSaturatedException e) {
            outcome = IgnisMetrics.REASON_SATURATED;
            throw e;
        } catch (Exception e) {
            outcome = IgnisMetrics.FAILURE;
            throw e;
        } finally {
            meters.recordHandler(System.nanoTime() - startNanos, outcome);
        }
    }

    private Boolean callHandler(final List<Envelope<M>> messages) throws Exception {
        try {
            return handlerExecutor.call(() -> singleMessageMode(messages)
                    ? messageHandler.handleEnvelope(messages.get(0))
                    : messageHandler.handleEnvelopes(messages), handlerTimeoutMillis);
        } catch (TimeoutException e) {
            meters.handlerTimedOut();
            throw new HandlerTimeoutException(magazine.getMagazineIdentifier(), messages.size(),
                    handlerTimeoutMillis, e);
        }
    }

    private boolean singleMessageMode(final List<Envelope<M>> messages) {
        return Objects.isNull(batchingConfig) && messages.size() == 1;
    }

    /** Not the message's fault, so not an attempt: it goes back to the main queue unchanged. */
    private void requeue(final MagazineData<String> magazineData) {
        try {
            if (magazine.reload(magazineData.getData(), magazineData.getAttributes())) {
                magazine.delete(magazineData);
                meters.requeued();
                return;
            }
        } catch (Exception e) {
            log.error("Could not requeue message on shutdown for queue {}", magazine.getMagazineIdentifier(), e);
        }
        log.error("Leaving message for the sweeper; requeue on shutdown failed for queue {}",
                magazine.getMagazineIdentifier());
    }

    private boolean interruptedByShutdown(final Exception e) {
        if (!stopping.getAsBoolean()) {
            return false;
        }
        Throwable cause = e;
        for (int depth = 0; depth < Constants.MAX_CAUSE_DEPTH && Objects.nonNull(cause); depth++) {
            if (cause instanceof InterruptedException) {
                return true;
            }
            cause = cause.getCause();
        }
        return Thread.currentThread().isInterrupted();
    }

    private static String lastError(final String reason, final Exception e) {
        return String.format(LAST_ERROR_FORMAT, reason, e.getClass().getName(), e.getMessage());
    }

    /**
     * Why the <b>handler</b> failed. Deserialisation failures never reach here; they name themselves.
     */
    private static String handlerFailureReason(final Exception e) {
        if (e instanceof HandlerTimeoutException) {
            return IgnisMetrics.REASON_TIMEOUT;
        }
        return e instanceof HandlerSaturatedException ? IgnisMetrics.REASON_SATURATED : IgnisMetrics.REASON_EXCEPTION;
    }

    private boolean isExceptionIgnorable(final Throwable t) {
        // Never ignorable: "ignorable" means delete without sidelining. A timeout says nothing about
        // whether the work was done, and saturation means the handler never ran at all.
        if (t instanceof HandlerTimeoutException || t instanceof HandlerSaturatedException) {
            return false;
        }
        if (Objects.nonNull(messageHandler.getIgnorableExceptions())) {
            return messageHandler.getIgnorableExceptions()
                    .stream()
                    .anyMatch(exceptionType -> exceptionType.isAssignableFrom(t.getClass()));
        }
        return false;
    }
}
