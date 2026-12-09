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

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.junit.BeforeClass;
import org.junit.Test;

import accord.api.RoutingKey;
import accord.local.ExecutionContext;
import accord.local.ExecutionContext.ExecutionSequence;
import accord.local.FindKeys;
import accord.local.LoadKeys;
import accord.local.Node.Id;
import accord.local.SafeCommandStore;
import accord.primitives.RoutingKeys;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordFailedKeyTestHarness;
import org.apache.cassandra.service.accord.AccordFailedKeyTestHarness.RecordingAgent;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.utils.concurrent.Condition;

import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITHOUT_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * This test has been authored entirely by LLM.
 *
 * <p>A key marked unsafe to read by a (partially) failed ATOMIC update is retained, with its claim, by the task that
 * marked it (for a retry), so that no later task reads the state the update did not reach; every other task that
 * needs the key is failed with {@link InconsistentEntryException}. Those others must be failed cleanly: they release
 * every reference they took, whether or not they had placed a claim with it, and retain nothing.
 */
public class AccordPoisonedKeyTest
{
    private static final int TIMEOUT_SECONDS = 30;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        // one key per batch, so that a two key fan-out takes two rounds
        DatabaseDescriptor.getAccord().queue_nonsync_min_batch_size = 1;
        DatabaseDescriptor.getAccord().queue_nonsync_max_batch_size = 1;
    }

    static class InjectedBodyFailure extends RuntimeException
    {
        InjectedBodyFailure(Object key)
        {
            super("injected body failure while applying " + key);
        }
    }

    /**
     * A batched task queued (by priority, holding a claim) on a key when an ATOMIC round fails for it is failed as the
     * key is marked; it must release its claim and reference, not retain them as the failed round does: it never applied
     * anything, and it has completed, so its claim protects nothing and blocks nothing but itself ("FAILED but still
     * holds the ordered position").
     */
    @Test
    public void taskFailedByAnotherTasksMarkRetainsNothingTest() throws InterruptedException
    {
        Env env = new Env(1);
        env.hasRun.signal(); // no load fails here
        try
        {
            AtomicInteger rounds = new AtomicInteger();
            AtomicReference<RoutingKey> failingIn = new AtomicReference<>();
            Condition queuedBehind = Condition.newOneTimeCondition();
            Condition fanOutDone = Condition.newOneTimeCondition();
            env.store.execute(atomicFanOut(TxnId.fromValues(1, 1, 0, new Id(1)), env.keys[0], env.keys[1]),
                              (Consumer<? super SafeCommandStore>) safeStore -> {
                                  Unseekables<?> batch = safeStore.context().keys();
                                  if (batch.isEmpty() || rounds.incrementAndGet() != 2)
                                      return;
                                  RoutingKey k = (RoutingKey) batch.get(0);
                                  failingIn.set(k);
                                  queuedBehind.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                                  throw new InjectedBodyFailure(k);
                              },
                              (success, fail) -> fanOutDone.signal());
            assertTrue("the second round never ran", await(() -> failingIn.get() != null));
            RoutingKey marked = failingIn.get();

            // a batched task (so it has optional state) queued behind the round on the key it is about to fail for
            AtomicReference<Object> report = new AtomicReference<>();
            Condition waiterDone = Condition.newOneTimeCondition();
            env.store.execute(byPriority(ExecutionContext.contextFor(TxnId.fromValues(1, 2, 0, new Id(1)), null, RoutingKeys.of(marked),
                                                                     LoadKeys.ASYNC, FindKeys.CONFLICTS, "behind")),
                              (Consumer<? super SafeCommandStore>) ignore -> report.set("ran"),
                              (success, fail) -> { report.compareAndSet(null, fail == null ? "success" : fail); waiterDone.signal(); });
            assertTrue("the task behind the round never queued on " + marked, await(() -> env.references(marked) >= 2));

            queuedBehind.signal();
            assertTrue("the fan-out never completed", fanOutDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the task behind the round was never notified", waiterDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the task behind the round must be told the outstanding update, and was told " + report.get(),
                       report.get() instanceof InconsistentEntryException);
            // only the failed round retains the entry it marked
            assertTrue("the failed task still holds " + marked + ": " + env.describe(marked),
                       await(() -> env.references(marked) == 1));
            env.assertOnlyReported(InjectedBodyFailure.class, InconsistentEntryException.class);
        }
        finally
        {
            env.close();
        }
    }

    /**
     * An ATOMIC consequence is marked fifo at preSetup, taking references (here to its parent's txnId) on which it places
     * claims only as it is set up. If its setup then fails (here on a key another task has marked unsafe to read), it
     * must release those references without requiring the claims it never placed.
     */
    @Test
    public void atomicConsequenceWhoseSetupFailsTest() throws InterruptedException
    {
        Env env = new Env(2);
        try
        {
            RoutingKey marked = env.mark();

            TxnId parentTxnId = TxnId.fromValues(1, 3, 0, new Id(1));
            AtomicReference<Throwable> parentFailure = new AtomicReference<>(), childFailure = new AtomicReference<>();
            Condition parentDone = Condition.newOneTimeCondition(), childDone = Condition.newOneTimeCondition();
            // not a key subset of its parent, so an (alwaysReady) INCR task: an ATOMIC SYNC one would be refused
            ExecutionContext child = atomic(AccordExecutionTestUtils.idempotent(
                ExecutionContext.contextFor(parentTxnId, null, RoutingKeys.of(marked), LoadKeys.INCR, FindKeys.CONFLICTS, "child")));
            env.store.execute(ExecutionContext.contextFor(parentTxnId, null, RoutingKeys.of(env.keys[2]), LoadKeys.SYNC, FindKeys.CONFLICTS, "parent"),
                              (Consumer<? super SafeCommandStore>) safeStore ->
                                  env.store.execute(child, (Consumer<? super SafeCommandStore>) ignore -> {},
                                                    (success, fail) -> { childFailure.set(fail); childDone.signal(); }),
                              (success, fail) -> { parentFailure.set(fail); parentDone.signal(); });

            assertTrue("the parent never completed", parentDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the consequence was never notified", childDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(null, parentFailure.get());
            assertTrue("the consequence must be told the outstanding update, and was told " + childFailure.get(),
                       childFailure.get() instanceof InconsistentEntryException);
            env.assertOnlyReported(AccordFailedKeyTest.InjectedLoadFailure.class, InconsistentEntryException.class);
            // nothing is referenced but the marked key, by the task that marked it
            assertTrue("leaked: " + env.referenced(), await(() -> {
                List<AccordCacheEntry<?, ?, ?>> referenced = env.referenced();
                return referenced.size() == 1 && referenced.get(0).key().equals(marked) && referenced.get(0).references() == 1;
            }));
        }
        finally
        {
            env.close();
        }
    }

    private static ExecutionContext atomicFanOut(TxnId txnId, RoutingKey... keys)
    {
        return atomic(AccordExecutionTestUtils.idempotent(ExecutionContext.contextFor(txnId, null, RoutingKeys.of(keys), LoadKeys.INCR,
                                                                                      FindKeys.CONFLICTS, "fanout")));
    }

    private static ExecutionContext atomic(ExecutionContext wrap)
    {
        return new ExecutionContext.Wrapped()
        {
            @Override public ExecutionContext wrapped() { return wrap; }
            @Override public ExecutionSequence executionSequence() { return ExecutionSequence.ATOMIC; }
        };
    }

    private static ExecutionContext byPriority(ExecutionContext wrap)
    {
        return new ExecutionContext.Wrapped()
        {
            @Override public ExecutionContext wrapped() { return wrap; }
            @Override public ExecutionSequence executionSequence() { return ExecutionSequence.BY_PRIORITY; }
        };
    }

    /** poll {@code until} for up to {@link #TIMEOUT_SECONDS} */
    private static boolean await(BooleanSupplier until) throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (System.nanoTime() < deadline)
        {
            if (until.getAsBoolean())
                return true;
            Thread.sleep(1);
        }
        return false;
    }

    static class Env
    {
        final RecordingAgent agent = new RecordingAgent();
        final AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 4, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, agent);
        final RoutingKey[] keys = new RoutingKey[3];
        final AccordCommandStore store;
        /** the key whose load fails, once the fan-out of {@link #mark} has run a round */
        final Condition hasRun = Condition.newOneTimeCondition();

        Env(int tableIdSuffix)
        {
            TableId tableId = TableId.fromUUID(new java.util.UUID(0, tableIdSuffix));
            IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
            for (int i = 0 ; i < keys.length ; ++i)
                keys[i] = new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(i)));
            RoutingKey failing = keys[1];
            executor.cacheUnsafe().types().forEach(type -> {
                AccordFailedKeyTestHarness.setInMemoryFunctions(type);
                setLoadFunction(type, failing, hasRun);
            });
            store = AccordFailedKeyTestHarness.commandStore(tableId, partitioner, executor, agent);
            executor.executeDirectlyWithLock(() -> {
                executor.setCapacity(8 << 20);
                executor.setWorkingSetSize(4 << 20);
            });
        }

        /** keys[1] fails to load once {@code hasRun} is signalled, unless it already was as the load began */
        @SuppressWarnings({ "unchecked", "rawtypes" })
        private static void setLoadFunction(AccordCache.Type type, RoutingKey failing, Condition hasRun)
        {
            type.unsafeSetLoadFunction((java.util.function.BiFunction<AccordCommandStore, Object, Object>) (ignoreStore, k) -> {
                if (failing.equals(k) && !hasRun.isSignalled())
                {
                    hasRun.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    throw new AccordFailedKeyTest.InjectedLoadFailure(k);
                }
                return k instanceof RoutingKey ? new accord.local.cfk.CommandsForKey((RoutingKey) k) : null;
            });
        }

        /**
         * Mark keys[1] unsafe to read, as an ATOMIC fan-out over keys[0] and keys[1] does whose load of keys[1] fails once
         * it has run its first round (with keys[0]); return keys[1]
         */
        RoutingKey mark() throws InterruptedException
        {
            Condition done = Condition.newOneTimeCondition();
            store.execute(atomicFanOut(TxnId.fromValues(1, 1, 0, new Id(1)), keys[0], keys[1]),
                          (Consumer<? super SafeCommandStore>) safeStore -> {
                              if (!safeStore.context().keys().isEmpty())
                                  hasRun.signal();
                          }, (success, fail) -> done.signal());
            assertTrue("the fan-out never completed", done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the fan-out never marked " + keys[1] + ": " + describe(keys[1]),
                       await(() -> { AtomicReference<Boolean> marked = new AtomicReference<>(false);
                                     executor.executeDirectlyWithLock(() -> {
                                         AccordCacheEntry<?, ?, ?> entry = store.cachesUnsafe().commandsForKeys().getUnsafe(keys[1]);
                                         marked.set(entry != null && entry.isUnsafeToRead() && entry.references() == 1);
                                     });
                                     return marked.get(); }));
            return keys[1];
        }

        int references(RoutingKey key)
        {
            AtomicInteger references = new AtomicInteger();
            executor.executeDirectlyWithLock(() -> {
                AccordCacheEntry<?, ?, ?> entry = store.cachesUnsafe().commandsForKeys().getUnsafe(key);
                references.set(entry == null ? 0 : entry.references());
            });
            return references.get();
        }

        String describe(RoutingKey key)
        {
            AtomicReference<String> describe = new AtomicReference<>();
            executor.executeDirectlyWithLock(() -> {
                AccordCacheEntry<?, ?, ?> entry = store.cachesUnsafe().commandsForKeys().getUnsafe(key);
                describe.set(entry == null ? null : entry + " queued=" + entry.unsafeQueuedTasks());
            });
            return describe.get();
        }

        /** every entry still referenced */
        List<AccordCacheEntry<?, ?, ?>> referenced()
        {
            List<AccordCacheEntry<?, ?, ?>> referenced = new java.util.ArrayList<>();
            try (AccordCommandStore.ExclusiveCaches caches = store.lockCaches())
            {
                for (AccordCacheEntry<?, ?, ?> entry : caches.commands())
                    if (entry.references() != 0) referenced.add(entry);
                for (AccordCacheEntry<?, ?, ?> entry : caches.commandsForKeys())
                    if (entry.references() != 0) referenced.add(entry);
            }
            return referenced;
        }

        @SafeVarargs
        final void assertOnlyReported(Class<? extends Throwable>... expected)
        {
            for (Throwable t : agent.exceptions)
            {
                boolean ok = false;
                for (Throwable cur = t ; cur != null && !ok ; cur = cur.getCause())
                    for (Class<? extends Throwable> type : expected)
                        ok |= type.isInstance(cur);
                if (!ok)
                    throw new AssertionError("the agent was told " + t, t);
            }
        }

        void close() throws InterruptedException
        {
            hasRun.signal();
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }
}
