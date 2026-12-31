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

package com.phonepe.ignis.guage;

import com.phonepe.ignis.IQueue;
import com.phonepe.ignis.MagazineQueue;
import com.phonepe.ignis.common.Backpressure;
import com.phonepe.ignis.common.QueueLag;
import com.phonepe.ignis.common.QueueMetaData;
import com.phonepe.ignis.entity.QueueEntity;
import com.phonepe.ignis.metric.QueueStat;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * @author shantanu.tiwari
 */
@Slf4j
public class QueueStatGuage implements Supplier<List<QueueStat>> {
    private final Supplier<Map<String, IQueue<?>>> localQueues;
    private final Supplier<Map<String, QueueEntity>> registry;

    /**
     * @param localQueues the queues this process holds; reporting needs a live magazine handle, and
     *                    the watcher already drops a queue deactivated elsewhere
     * @param registry    active queues as stored, read once per snapshot so a changed backpressure
     *                    limit reaches every instance with the next snapshot
     */
    public QueueStatGuage(final Supplier<Map<String, IQueue<?>>> localQueues,
                          final Supplier<Map<String, QueueEntity>> registry) {
        this.localQueues = localQueues;
        this.registry = registry;
    }

    /**
     * A queue whose metadata cannot be read is left out (absent, never reported as 0).
     *
     * @throws IllegalStateException when queues are held but none could be read, so the caller
     *                               keeps its previous snapshot instead of publishing an empty one.
     */
    @Override
    public List<QueueStat> get() {
        final Map<String, IQueue<?>> queues = localQueues.get();
        final Map<String, QueueEntity> stored = registry.get();
        final List<QueueStat> stats = new ArrayList<>(queues.size());
        queues.forEach((name, queue) -> {
            try {
                final QueueEntity entity = stored.get(name);
                stats.add(toStat(name, queue, Objects.isNull(entity) ? null : entity.getBackpressure()));
            } catch (Exception e) {
                log.warn("Could not read depth of queue {}; leaving it out of this snapshot", name, e);
            }
        });
        if (stats.isEmpty() && !queues.isEmpty()) {
            throw new IllegalStateException("Could not read the depth of any of " + queues.size() + " queues");
        }
        return stats;
    }

    private static QueueStat toStat(final String name, final IQueue<?> queue, final Backpressure backpressure) {
        final QueueMetaData metaData = queue instanceof MagazineQueue<?> magazineQueue
                ? magazineQueue.getMetaDataWithLag() : queue.getMetaData();
        final QueueLag lag = Objects.requireNonNullElse(metaData.getLag(), new QueueLag(null, null, null, null));
        return QueueStat.builder()
                .dead(metaData.getDead())
                .lag(lag.pending())
                .sidelinedLag(lag.sidelined())
                .deadLag(lag.dead())
                .expiryHeadroom(lag.expiryHeadroom())
                .name(name)
                .active(true)
                .published(metaData.getPublished())
                .consumed(metaData.getConsumed())
                .unConsumed(Math.max(metaData.getPublished() - metaData.getConsumed(), 0L))
                .sidelined(metaData.getSidelined())
                .shovelled(metaData.getShovelled())
                .backpressure(backpressure)
                .build();
    }
}
