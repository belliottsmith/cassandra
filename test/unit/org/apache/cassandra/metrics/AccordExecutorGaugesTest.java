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

import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import accord.impl.TestAgent;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.service.accord.execution.AccordExecutor;
import org.apache.cassandra.service.accord.execution.AccordExecutorSignalLoop;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITHOUT_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** each executor contributes to the executor gauges (PreparingToRun, WaitingToRun, Running) until it shuts down */
public class AccordExecutorGaugesTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void executorIsCountedUntilShutdownTest() throws InterruptedException
    {
        ShardedLongGauges<AccordExecutor> gauges = AccordExecutorMetrics.INSTANCE.gauges;
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 1, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, new TestAgent());
        Condition running = Condition.newOneTimeCondition(), release = Condition.newOneTimeCondition();
        try
        {
            assertTrue("the executor did not register its gauge shard", isRegistered(gauges, executor));
            executor.execute(() -> {
                running.signal();
                release.awaitUninterruptibly(10, TimeUnit.SECONDS);
            });
            assertTrue("the task never ran", running.await(10, TimeUnit.SECONDS));
            gauges.refresh();
            assertEquals(executor.unsafeRunningCount(), (long) AccordExecutorMetrics.INSTANCE.running.getValue());
            assertTrue("a running task is not counted", AccordExecutorMetrics.INSTANCE.running.getValue() > 0);
        }
        finally
        {
            release.signal();
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
        assertFalse("the executor's gauge shard outlived it", isRegistered(gauges, executor));
    }

    private static boolean isRegistered(ShardedLongGauges<AccordExecutor> gauges, AccordExecutor executor)
    {
        synchronized (gauges)
        {
            return gauges.shards.stream().anyMatch(shard -> shard.shard == executor);
        }
    }
}
