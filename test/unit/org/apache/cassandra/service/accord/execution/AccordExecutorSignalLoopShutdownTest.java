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

package org.apache.cassandra.service.accord.execution;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import accord.impl.TestAgent;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITHOUT_LOCK;
import static org.junit.Assert.assertTrue;

/**
 * Shutdown wakes the loop threads then waiting; a thread that was busy running a task, or about to wait, must terminate
 * too.
 */
public class AccordExecutorSignalLoopShutdownTest
{
    private static final int TIMEOUT_SECONDS = 10;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void threadBusyAtShutdownTerminatesTest() throws InterruptedException
    {
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 1, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, new TestAgent());
        Condition running = Condition.newOneTimeCondition(), release = Condition.newOneTimeCondition();
        try
        {
            executor.execute(() -> {
                running.signal();
                release.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            });
            assertTrue("the task never ran", running.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            executor.shutdown();
            release.signal();
            assertTrue("the loop thread that was busy at shutdown never terminated", executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
        finally
        {
            release.signal();
        }
    }

    /**
     * A thread that checks the flag just before shutdown sets it, and registers as waiting only after shutdown has woken
     * the threads then waiting, must still terminate. The window is narrow, so we shut down many executors as their
     * threads start up and go to wait.
     */
    @Test
    public void threadGoingToWaitAtShutdownTerminatesTest() throws InterruptedException
    {
        for (int i = 0 ; i < 2000 ; ++i)
        {
            AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 2 + (i % 3), -1, -1, TimeUnit.MICROSECONDS, j -> "Loop" + j, new TestAgent());
            long until = System.nanoTime() + ThreadLocalRandom.current().nextLong(TimeUnit.MICROSECONDS.toNanos(200));
            while (System.nanoTime() < until) {}
            executor.shutdown();
            assertTrue("a loop thread never terminated (attempt " + i + ')', executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
    }
}
