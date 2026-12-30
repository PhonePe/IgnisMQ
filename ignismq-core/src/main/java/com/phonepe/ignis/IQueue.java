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

package com.phonepe.ignis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.phonepe.ignis.common.Envelope;
import com.phonepe.ignis.common.Message;
import com.phonepe.ignis.common.QueueMetaData;
import com.phonepe.ignis.common.ShardDepth;

import java.util.List;

/**
 * @author shantanu.tiwari
 */
public sealed interface IQueue<M> permits MagazineQueue {

    /**
     * @param message to be published in queue.
     * @return true if successfully published in the queue.
     */
    boolean publish(final M message) throws JsonProcessingException;

    /** Publishes with an optional caller-supplied {@code id} and {@code headers}. */
    boolean publish(final Message<M> message) throws JsonProcessingException;

    /** Messages published and not yet consumed: published - consumed. */
    long getPendingMessageCount();

    /** Published, consumed, sidelined, shovelled and dead counts. Lag is not read here (null). */
    QueueMetaData getMetaData();

    /**
     * The published and consumed counts split by shard, ordered by shard index. Publishing picks a
     * shard at random, so a shard far from the others is one whose consumers are behind.
     */
    List<ShardDepth> getShardDepths();

    /** Up to {@code limit} messages waiting in the queue, without claiming or removing them. */
    List<Envelope<M>> peekMessages(int limit) throws JsonProcessingException;

    /** Messages waiting in the sideline to be shovelled back. */
    long getSidelinedMessageCount();

    /**
     * Moves sidelined messages back to the queue once, with {@code concurrency} parallel tasks on
     * this instance; stops when the sideline is empty. Attempt counts are kept.
     */
    void shovelSidelinedMessages(final int concurrency);

    /** Up to {@code limit} sidelined messages, without removing them. */
    List<Envelope<M>> peekSidelinedMessages(int limit) throws JsonProcessingException;

    /** Deletes every sidelined message. */
    int purgeSidelinedMessages();

    /** Messages that reached the queue's attempt limit; 0 when the queue has none. */
    long getDeadMessageCount();

    /** Up to {@code limit} dead messages, without removing them. */
    List<Envelope<M>> peekDeadMessages(int limit) throws JsonProcessingException;

    /** Moves up to {@code count} dead messages back to the queue with a fresh attempt count. */
    int replayDeadMessages(int count);

    /** Deletes every dead message. */
    int purgeDeadMessages();
}
