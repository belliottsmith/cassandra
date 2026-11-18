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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.api.RoutingKey;
import accord.local.ExecutionContext;
import accord.local.FindKeys;
import accord.local.LoadKeys;
import accord.local.Node.Id;
import accord.local.SafeCommandStore;
import accord.local.cfk.CommandsForKey;
import accord.primitives.RoutingKeys;
import accord.primitives.TxnId;
import accord.utils.Invariants;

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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end test of the cascade in {@link SafeTask#promoteOvertakenExclusive}: a task that takes a fifo claim promotes
 * a waiter it overtakes, and that waiter, now fifo on all of its keys, promotes a waiter it overtakes on a key the
 * first task does not share.
 *
 * <pre>
 *   W2: SYNC on [B]           registered first, so lowest position
 *   W1: SYNC on [A, B]        registered second
 *   P:  ASYNC on [A, B, C]    registered last; runs with C while A and B load, so before W1 and W2
 *   F:  ATOMIC INCR on [A]    P's continuation, so inherits P's position, and takes a fifo claim at setup
 * </pre>
 *
 * Once A and B load, W1 and W2 queue ahead of P by priority: W2 heads B, and W1 heads A but waits behind W2 on B. When P
 * completes, F takes its fifo claim on A ahead of W1, so promotes W1 to fifo; W1 then overtakes W2 on B, so promotes W2
 * behind it. Without the cascade W2 would run before W1, since it heads B; with it, W1 runs first.
 *
 * <p>{@code AccordExecutor} reads its config once, statically, so this class must run in its own JVM.
 */
public class AccordExecutorFifoPromotionTest
{
    private static final int TIMEOUT_SECONDS = 30;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        // so that P may run with the one key that is loaded
        DatabaseDescriptor.getAccord().queue_nonsync_min_batch_size = 1;
        DatabaseDescriptor.getAccord().queue_nonsync_max_batch_size = 1;
    }

    @Before
    public void requireConfigTookEffect()
    {
        Invariants.require(AccordExecutor.NONSYNC_MIN_BATCH_SIZE == 1, "expected a minimum batch of one, found %d: the config was read before setUp set it",
                           AccordExecutor.NONSYNC_MIN_BATCH_SIZE);
        Invariants.require(AccordExecutor.FIFO_PROMOTE_OVERTAKEN && AccordExecutor.CACHE_QUEUES_ENABLED);
    }

    @Test
    public void promotionCascadesThroughPromotedWaiter() throws Throwable
    {
        TableId tableId = TableId.fromUUID(new java.util.UUID(0, 1));
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        RoutingKey a = key(tableId, partitioner, 0), b = key(tableId, partitioner, 1), c = key(tableId, partitioner, 2);
        Condition loadsReleased = Condition.newOneTimeCondition();

        RecordingAgent agent = new RecordingAgent();
        // enough threads that the slow loads of A and B may each block one while another runs P
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 4, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, agent);
        executor.cacheUnsafe().types().forEach(type -> {
            AccordFailedKeyTestHarness.setInMemoryFunctions(type);
            setSlowLoadFunction(type, Set.of(a, b), loadsReleased);
        });
        AccordCommandStore store = AccordFailedKeyTestHarness.commandStore(tableId, partitioner, executor, agent);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });

        TxnId txnId = TxnId.fromValues(1, 1, 0, new Id(1));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<SafeTask<?>> w1 = new AtomicReference<>(), w2 = new AtomicReference<>();
        /** the order in which the waiters and the continuation run */
        List<String> ran = new CopyOnWriteArrayList<>();
        /** taken under the lock when the continuation runs, once every promotion has happened */
        AtomicReference<String> promoted = new AtomicReference<>();
        Condition parentDone = Condition.newOneTimeCondition(), childDone = Condition.newOneTimeCondition();
        Condition w1Done = Condition.newOneTimeCondition(), w2Done = Condition.newOneTimeCondition();
        try
        {
            AccordFailedKeyTestHarness.loadIntoCache(executor, store, c);

            // the waiters register before P, so have lower positions, but wait for A and B to load
            w2.set(submitWaiter(store, "w2", ran, failure, w2Done, b));
            awaitUnderLock(executor, () -> w2.get().compareTo(Task.State.LOADING_REQUIRED) >= 0, "w2 never registered");
            w1.set(submitWaiter(store, "w1", ran, failure, w1Done, a, b));
            awaitUnderLock(executor, () -> w1.get().compareTo(Task.State.LOADING_REQUIRED) >= 0, "w1 never registered");
            Invariants.require(w2.get().position < w1.get().position);

            ExecutionContext parentContext = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(a, b, c), LoadKeys.ASYNC, FindKeys.CONFLICTS, "parent");
            store.execute(parentContext,
                          (Consumer<? super SafeCommandStore>) safeStore -> {
                              SafeTask<?> parent = ((SaferCommandStore) safeStore).task;
                              Invariants.require(!parent.isCacheQueuedFifo());
                              Invariants.require(parent.nonSync().active.equals(RoutingKeys.of(c)), "expected the parent to run with only C, found %s", parent.nonSync().active);
                              Invariants.require(w1.get().position < parent.position);

                              // let A and B load, so that the waiters queue on them ahead of us by priority
                              loadsReleased.signal();
                              awaitUnderLock(executor, () -> w1.get().is(Task.State.WAITING_ON_KEY) && w2.get().is(Task.State.WAITING_TO_RUN),
                                             "the waiters never queued on their loaded keys");

                              submitChild(store, txnId, a, executor, w1, w2, b, ran, promoted, failure, childDone);
                          },
                          (success, fail) -> { fail(failure, fail); parentDone.signal(); });

            assertTrue("the parent never completed", parentDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("the continuation never completed", childDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("w1 never completed", w1Done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue("w2 never completed", w2Done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
        finally
        {
            loadsReleased.signal();
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }

        assertNull("unexpected failure", failure.get());
        assertNull("unexpected internal error: " + agent.exceptions, agent.exceptions.stream().findFirst().orElse(null));
        // F promotes W1 directly; W2 is promoted only by W1, as F does not hold B
        assertEquals("w1 fifo=true, w2 fifo=true, B=[w1, w2]", promoted.get());
        assertEquals(List.of("child", "w1", "w2"), ran);
    }

    /** a key task: SYNC, declaring no txnId */
    private static SafeTask<?> submitWaiter(AccordCommandStore store, String name, List<String> ran, AtomicReference<Throwable> failure, Condition done, RoutingKey... keys)
    {
        ExecutionContext context = ExecutionContext.contextFor(null, null, RoutingKeys.of(keys), LoadKeys.SYNC, FindKeys.CONFLICTS, name);
        return (SafeTask<?>) store.execute(context, (Consumer<? super SafeCommandStore>) ignore -> ran.add(name),
                                           (success, fail) -> { fail(failure, fail); done.signal(); });
    }

    /** the shape of a DepsCalculator: INCR, ATOMIC wrt its submitter, abandoning partial success, on its txnId */
    private static void submitChild(AccordCommandStore store, TxnId txnId, RoutingKey a, AccordExecutor executor,
                                    AtomicReference<SafeTask<?>> w1, AtomicReference<SafeTask<?>> w2, RoutingKey b,
                                    List<String> ran, AtomicReference<String> promoted, AtomicReference<Throwable> failure, Condition done)
    {
        ExecutionContext wrapped = ExecutionContext.contextFor(txnId, null, RoutingKeys.of(a), LoadKeys.INCR, FindKeys.CONFLICTS, "child");
        ExecutionContext context = new ExecutionContext.Wrapped()
        {
            @Override public ExecutionContext wrapped() { return wrapped; }
            @Override public ExecutionSequence executionSequence() { return ExecutionSequence.ATOMIC; }
            @Override public boolean abandonPartialSuccess() { return true; }
        };
        store.executeContinuation(context,
                                  (Consumer<? super SafeCommandStore>) safeStore -> {
                                      Invariants.require(((SaferCommandStore) safeStore).task.isCacheQueuedFifo());
                                      ran.add("child");
                                      join(start(() -> executor.executeDirectlyWithLock(() -> {
                                          List<String> queue = new ArrayList<>();
                                          for (SafeTask<?> task : store.cachesUnsafe().commandsForKeys().getUnsafe(b).unsafeQueuedTasks())
                                              queue.add(task == w1.get() ? "w1" : task == w2.get() ? "w2" : task.toBriefString());
                                          promoted.set("w1 fifo=" + w1.get().isCacheQueuedFifo() + ", w2 fifo=" + w2.get().isCacheQueuedFifo() + ", B=" + queue);
                                      })));
                                  },
                                  (success, fail) -> { fail(failure, fail); done.signal(); });
    }

    private static RoutingKey key(TableId tableId, IPartitioner partitioner, int i)
    {
        return new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(i)));
    }

    private static void fail(AtomicReference<Throwable> failure, Throwable fail)
    {
        if (fail != null)
            failure.compareAndSet(null, fail);
    }

    /** as {@link AccordFailedKeyTestHarness#setInMemoryFunctions}, but loading any of {@code slow} waits for {@code released} */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static void setSlowLoadFunction(AccordCache.Type type, Set<RoutingKey> slow, Condition released)
    {
        type.unsafeSetLoadFunction((BiFunction<AccordCommandStore, Object, Object>) (ignoreStore, k) -> {
            if (slow.contains(k))
                released.awaitUninterruptibly(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return k instanceof RoutingKey ? new CommandsForKey((RoutingKey) k) : null;
        });
    }

    /** poll from another thread under the executor lock, which is where task state is published */
    private static void awaitUnderLock(AccordExecutor executor, BooleanSupplier until, String failure)
    {
        AtomicReference<Boolean> result = new AtomicReference<>(false);
        join(start(() -> {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!result.get() && System.nanoTime() < deadline)
            {
                executor.executeDirectlyWithLock(() -> result.set(until.getAsBoolean()));
                if (!result.get())
                    Thread.yield();
            }
        }));
        if (!result.get())
            throw new AssertionError(failure);
    }

    private static Thread start(Runnable run)
    {
        Thread thread = new Thread(run);
        thread.start();
        return thread;
    }

    private static void join(Thread thread)
    {
        try { thread.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)); }
        catch (InterruptedException e) { throw new AssertionError(e); }
        if (thread.isAlive())
            throw new AssertionError(thread + " did not finish");
    }
}
