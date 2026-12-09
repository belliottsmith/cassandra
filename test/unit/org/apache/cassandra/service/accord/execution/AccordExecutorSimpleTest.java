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

import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import accord.impl.TestAgent;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.junit.Assert.assertSame;

/**
 * AccordExecutorSimple may be run inline, on a thread that is not its own (as the simulations do): the thread must not
 * thereafter be treated as serving it.
 */
public class AccordExecutorSimpleTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void runInlineRestoresActiveExecutorTest() throws InterruptedException
    {
        AccordExecutorSimple executor = new AccordExecutorSimple(0, "Simple", new TestAgent());
        try
        {
            TaskRunner self = TaskRunner.get();
            AccordExecutor before = self.accordActiveExecutor();
            executor.run();
            assertSame(before, self.accordActiveExecutor());
        }
        finally
        {
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }
}
