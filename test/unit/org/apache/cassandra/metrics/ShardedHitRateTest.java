/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.metrics;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class ShardedHitRateTest
{
    /** a read refreshes from the shards (taking each shard's lock) at most once per refresh interval */
    @Test
    public void readsAreThrottledTest()
    {
        AtomicInteger locked = new AtomicInteger();
        ReentrantLock lock = new ReentrantLock()
        {
            @Override
            public void lock()
            {
                locked.incrementAndGet();
                super.lock();
            }
        };
        ShardedHitRate hitRate = new ShardedHitRate();
        ShardedHitRate.HitRateShard shard = hitRate.newShard(lock);
        lock.lock();
        try { shard.markHitExclusive(); }
        finally { lock.unlock(); }
        locked.set(0);

        assertEquals(1, hitRate.totalHits());
        assertEquals(1, locked.get());
        // within the refresh interval, every read is served from the snapshot
        assertEquals(1, hitRate.totalRequests());
        assertEquals(0, hitRate.totalMisses());
        assertEquals(1d, hitRate.hitRateAllTime(), 0d);
        assertEquals(1, locked.get());
    }
}
