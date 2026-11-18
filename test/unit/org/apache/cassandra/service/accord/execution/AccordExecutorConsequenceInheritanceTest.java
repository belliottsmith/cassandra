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
import java.util.NavigableMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.api.AsyncExecutor;
import accord.api.ExclusiveAsyncExecutor;
import accord.api.ProgressLog;
import accord.api.Result;
import accord.api.Scheduler;
import accord.coordinate.Coordinations;
import accord.impl.DefaultLocalListeners;
import accord.impl.DefaultLocalListeners.NotifySink;
import accord.impl.DefaultRemoteListeners;
import accord.impl.TestAgent;
import accord.impl.basic.InMemoryJournal;
import accord.local.Command;
import accord.local.CommandStores.RangesForEpoch;
import accord.local.CommandSummaries;
import accord.local.CommandSummaries.Summary;
import accord.local.DurableBefore;
import accord.local.ExecutionContext;
import accord.local.ExecutionContext.ExecutionSequence;
import accord.local.FindKeys;
import accord.local.LoadKeys;
import accord.local.Node.Id;
import accord.local.NodeCommandStoreService;
import accord.local.SafeCommandStore;
import accord.local.TimeService;
import accord.local.durability.DurabilityService;
import accord.primitives.Ballot;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Route;
import accord.primitives.RoutingKeys;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;
import accord.primitives.Unseekables;
import accord.primitives.Writes;
import accord.topology.TopologyManager;
import accord.utils.DefaultRandom;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.ControllableRangeIndex;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.utils.concurrent.Condition;

import static accord.local.ExecutionContext.ExecutionSequence.ATOMIC;
import static accord.local.ExecutionContext.ExecutionSequence.BY_PRIORITY;
import static org.apache.cassandra.service.accord.execution.AccordExecutor.Mode.RUN_WITHOUT_LOCK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A task submitted from within another task on the same command store becomes its consequence, and may inherit that
 * task's state ({@link SafeTask#preSetup}): its references, including its keys and range scan.
 * <ul>
 * <li>A consequence for a transaction its parent neither declares nor has adopted is not a continuation of its parent's work
 *     (e.g. an exclusive sync point's local Accept may complete its coordination, and start the next), so inherits
 *     none of its parent's state, and sets up once its parent completes.</li>
 * <li>The range summaries a scan loads are filtered for its primary transaction, execution time and {@link FindKeys},
 *     so a consequence may adopt its parent's summaries only if they are a superset of those it would load itself.
 *     Otherwise it would have to scan for range transactions while holding its parent's keys, so it again sets up
 *     only once its parent completes.</li>
 * </ul>
 * An ATOMIC consequence cannot do this, so we refuse to submit it.
 */
public class AccordExecutorConsequenceInheritanceTest
{
    private static final int TIMEOUT_SECONDS = 30;
    private static final TxnId PARENT = TxnId.fromValues(1, 10, 0, new Id(1));
    private static final TxnId OTHER = TxnId.fromValues(1, 20, 0, new Id(1));
    private static final TxnId ADDITIONAL = TxnId.fromValues(1, 5, 0, new Id(1));

    private static TableId tableId;
    private static IPartitioner partitioner;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        tableId = TableId.fromUUID(new java.util.UUID(0, 1));
        partitioner = DatabaseDescriptor.getPartitioner();
        ranges = Ranges.of(TokenRange.fullRange(tableId, partitioner));
        keys = RoutingKeys.of(new TokenKey(tableId, partitioner.getToken(Int32Type.instance.decompose(0))));
    }

    @After
    public void clearRangeIndex()
    {
        AccordCommandStore.unsafeOverrideRangeIndexFactory = null;
    }

    @Test
    public void sameRangeContextInherits() throws InterruptedException
    {
        test(range(PARENT, null, FindKeys.CONFLICTS, PARENT), range(PARENT, null, FindKeys.CONFLICTS, PARENT, BY_PRIORITY), Expect.INHERIT);
    }

    @Test
    public void earlierExecuteAtAndFewerKindsInherits() throws InterruptedException
    {
        test(range(PARENT, null, FindKeys.SUPERSEDING, OTHER), range(PARENT, null, FindKeys.CONFLICTS, PARENT, BY_PRIORITY), Expect.INHERIT);
    }

    @Test
    public void otherPrimaryTxnIdOverRangesRunsAfterParent() throws InterruptedException
    {
        test(range(PARENT, null, FindKeys.CONFLICTS, PARENT), range(OTHER, null, FindKeys.CONFLICTS, OTHER, BY_PRIORITY), Expect.SCAN_AFTER_PARENT);
    }

    @Test
    public void supersedingRunsAfterParent() throws InterruptedException
    {
        test(range(PARENT, null, FindKeys.CONFLICTS, PARENT), range(PARENT, null, FindKeys.SUPERSEDING, PARENT, BY_PRIORITY), Expect.SCAN_AFTER_PARENT);
    }

    @Test
    public void laterExecuteAtRunsAfterParent() throws InterruptedException
    {
        test(range(PARENT, null, FindKeys.CONFLICTS, PARENT), range(PARENT, null, FindKeys.CONFLICTS, OTHER, BY_PRIORITY), Expect.SCAN_AFTER_PARENT);
    }

    @Test
    public void atomicOtherPrimaryTxnIdOverRangesRefused() throws InterruptedException
    {
        test(range(PARENT, null, FindKeys.CONFLICTS, PARENT), range(OTHER, null, FindKeys.CONFLICTS, OTHER, ATOMIC), Expect.REFUSE);
    }

    /** a key-domain consequence needs no range summaries, so this is decided only by the transactions it declares */
    @Test
    public void samePrimaryTxnIdOverKeysInherits() throws InterruptedException
    {
        test(key(PARENT, null), key(PARENT, null), Expect.INHERIT);
    }

    @Test
    public void declaredAdditionalTxnIdOverKeysInherits() throws InterruptedException
    {
        test(key(PARENT, ADDITIONAL), key(ADDITIONAL, null), Expect.INHERIT);
    }

    @Test
    public void otherPrimaryTxnIdOverKeysInheritsNothing() throws InterruptedException
    {
        test(key(PARENT, null), key(OTHER, null), Expect.RUN_AFTER_PARENT);
    }

    /** as the progress log does, a parent may adopt a command already in memory, which a consequence may then inherit */
    @Test
    public void adoptedPrimaryTxnIdOverKeysInherits() throws InterruptedException
    {
        test(key(OTHER, null), key(PARENT, null), safeStore -> {
            safeStore.ifLoadedAndInitialised(OTHER);
            assertTrue("the parent must adopt " + OTHER, ((SaferCommandStore) safeStore).task.refs.containsKey(OTHER));
        }, key(OTHER, null), Expect.INHERIT);
    }

    /** range summaries are loaded for the primary transaction a parent declares, so may not be inherited for one it has adopted */
    @Test
    public void adoptedPrimaryTxnIdOverRangesRunsAfterParent() throws InterruptedException
    {
        test(key(OTHER, null), range(PARENT, null, FindKeys.CONFLICTS, PARENT), safeStore -> {
            safeStore.ifLoadedAndInitialised(OTHER);
            assertTrue("the parent must adopt " + OTHER, ((SaferCommandStore) safeStore).task.refs.containsKey(OTHER));
        }, range(OTHER, null, FindKeys.CONFLICTS, OTHER, BY_PRIORITY), Expect.SCAN_AFTER_PARENT);
    }

    enum Expect { INHERIT, RUN_AFTER_PARENT, SCAN_AFTER_PARENT, REFUSE }

    private static Ranges ranges;
    private static RoutingKeys keys;

    private static ExecutionContext range(TxnId primaryTxnId, TxnId additionalTxnId, FindKeys findKeys, Timestamp executeAt)
    {
        return range(primaryTxnId, additionalTxnId, findKeys, executeAt, BY_PRIORITY);
    }

    private static ExecutionContext range(TxnId primaryTxnId, TxnId additionalTxnId, FindKeys findKeys, Timestamp executeAt, ExecutionSequence sequence)
    {
        return context(primaryTxnId, additionalTxnId, ranges, findKeys, executeAt, sequence);
    }

    private static ExecutionContext key(TxnId primaryTxnId, TxnId additionalTxnId)
    {
        return context(primaryTxnId, additionalTxnId, keys, FindKeys.CONFLICTS, primaryTxnId, BY_PRIORITY);
    }

    private static ExecutionContext context(TxnId primaryTxnId, TxnId additionalTxnId, Unseekables<?> keysOrRanges, FindKeys findKeys, Timestamp executeAt, ExecutionSequence sequence)
    {
        return new ExecutionContext()
        {
            @Override public TxnId primaryTxnId() { return primaryTxnId; }
            @Override public TxnId additionalTxnId() { return additionalTxnId; }
            @Override public Unseekables<?> keys() { return keysOrRanges; }
            @Override public LoadKeys loadKeys() { return LoadKeys.SYNC; }
            @Override public FindKeys findKeys() { return findKeys; }
            @Override public Timestamp executeAt() { return executeAt; }
            @Override public ExecutionSequence executionSequence() { return sequence; }
            @Override public String reason() { return "test"; }
        };
    }

    /**
     * Run {@code parent}, which submits {@code child}, and check whether the child was set up from its parent's state;
     * and for range-domain tasks, whose scans each report a summary for their own primary transaction, whose summaries
     * the child saw. Or, check that the child was refused.
     */
    private void test(ExecutionContext parent, ExecutionContext child, Expect expect) throws InterruptedException
    {
        test(null, parent, safeStore -> {}, child, expect);
    }

    /**
     * As {@link #test(ExecutionContext, ExecutionContext, Expect)}, but first running {@code before} to completion, and
     * running {@code parentBody} in the parent before it submits the child.
     */
    private void test(ExecutionContext before, ExecutionContext parent, Consumer<SafeCommandStore> parentBody, ExecutionContext child, Expect expect) throws InterruptedException
    {
        List<TxnId> scans = new CopyOnWriteArrayList<>();
        AccordExecutor executor = new AccordExecutorSignalLoop(0, RUN_WITHOUT_LOCK, 2, -1, -1, TimeUnit.MICROSECONDS, i -> "Loop" + i, new TestAgent());
        AccordCommandStore.unsafeOverrideRangeIndexFactory = cs -> new ControllableRangeIndex(cs, primaryTxnId -> {
            scans.add(primaryTxnId);
            return ControllableRangeIndex.Outcome.SUMMARIES;
        });
        // every command we load is uninitialised but present, so that it may remain in the cache once released
        executor.cacheUnsafe().types().forEach(type -> ((AccordCache.Type<Object, Object, ?>) type).unsafeSetLoadFunction((ignoreStore, k) -> k instanceof TxnId ? Command.NotDefined.uninitialised((TxnId) k) : null));
        AccordCommandStore store = commandStore(executor);
        executor.executeDirectlyWithLock(() -> {
            executor.setCapacity(8 << 20);
            executor.setWorkingSetSize(4 << 20);
        });

        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<Throwable> refused = new AtomicReference<>();
        AtomicReference<NavigableMap<Timestamp, Summary>> childSummaries = new AtomicReference<>();
        AtomicBoolean childPreSetup = new AtomicBoolean();
        Condition childDone = Condition.newOneTimeCondition();
        Condition parentDone = Condition.newOneTimeCondition();
        try
        {
            if (before != null)
            {
                Condition beforeDone = Condition.newOneTimeCondition();
                store.execute(before, (Consumer<? super SafeCommandStore>) safeStore -> {}, (success, fail) -> {
                    if (fail != null)
                        failure.set(fail);
                    beforeDone.signal();
                });
                assertTrue("the first task never completed", beforeDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                scans.clear();
            }

            store.execute(parent, (Consumer<? super SafeCommandStore>) safeStore -> {
                parentBody.accept(safeStore);
                try
                {
                    store.execute(child, (Consumer<? super SafeCommandStore>) childStore -> {
                        SafeTask<?> task = ((SaferCommandStore) childStore).task;
                        childPreSetup.set(task.hasPreSetup());
                        CommandSummaries summaries = task.commandsForRanges();
                        childSummaries.set(summaries == null ? null : ((CommandSummaries.ByTxnIdSnapshot) summaries).byTxnId());
                    }, (success, fail) -> {
                        failure.set(fail);
                        childDone.signal();
                    });
                }
                catch (UnsupportedOperationException e)
                {
                    refused.set(e);
                }
            }, (success, fail) -> {
                if (fail != null)
                    failure.set(fail);
                parentDone.signal();
            });

            assertTrue("the parent never completed", parentDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertNull("the parent failed", failure.get());
            boolean isRange = child.keys().domain() == Domain.Range;
            if (expect == Expect.REFUSE)
            {
                assertNotNull("the child should have been refused", refused.get());
            }
            else
            {
                assertTrue("the child never completed", childDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                assertNull("the child was refused", refused.get());
                assertEquals("whether the child was set up from its parent's state", expect == Expect.INHERIT, childPreSetup.get());
                if (isRange)
                {
                    assertNotNull("the child had no range summaries", childSummaries.get());
                    TxnId expectSummary = expect == Expect.INHERIT ? parent.primaryTxnId() : child.primaryTxnId();
                    assertEquals(List.of(expectSummary), List.copyOf(childSummaries.get().keySet()));
                }
            }
            List<TxnId> expectScans = !isRange ? List.of() : expect == Expect.SCAN_AFTER_PARENT ? List.of(parent.primaryTxnId(), child.primaryTxnId()) : List.of(parent.primaryTxnId());
            assertEquals("the range scans performed", expectScans, scans);
            assertNull("a task failed", failure.get());
        }
        finally
        {
            executor.shutdown();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    /**
     * An in-memory journal and no persistence, as {@link AccordExecutorRangeScanTest}.
     */
    private static AccordCommandStore commandStore(AccordExecutor executor)
    {
        AtomicLong clock = new AtomicLong();
        LongSupplier now = clock::incrementAndGet;
        Id nodeId = new Id(1);
        NodeCommandStoreService node = new NodeCommandStoreService()
        {
            private final ToLongFunction<TimeUnit> elapsed = TimeService.elapsedWrapperFromNonMonotonicSource(TimeUnit.MICROSECONDS, this::now);
            private long stamp = 0;

            @Override public AsyncExecutor someExecutor() { return null; }
            @Override public ExclusiveAsyncExecutor someExclusiveExecutor() { return null; }
            @Override public accord.api.Timeouts timeouts() { return null; }
            @Override public DurableBefore durableBefore() { return DurableBefore.EMPTY; }
            @Override public DurabilityService durability() { return null; }
            @Override public Id id() { return nodeId; }
            @Override public long epoch() { return 1; }
            @Override public long now() { return now.getAsLong(); }
            @Override public long uniqueNow(long atLeast) { return now.getAsLong(); }
            @Override public long elapsed(TimeUnit units) { return elapsed.applyAsLong(units); }
            @Override public TopologyManager topology() { throw new UnsupportedOperationException(); }
            @Override public Coordinations coordinations() { return new Coordinations(); }
            @Override public Scheduler scheduler() { return null; }
            @Override public long currentStamp() { return stamp; }
            @Override public void updateStamp() { ++stamp; }
            @Override public boolean isReplaying() { return false; }
            @Override public void reportLocalExecution(TxnId txnId, Route<?> route, Ballot ballot, Timestamp applyAt, Writes writes, Result result) {}
        };

        return new AccordCommandStore(0, node, new TestAgent(), null,
                                      cs -> new ProgressLog.NoOpProgressLog(),
                                      cs -> new DefaultLocalListeners(null, new DefaultRemoteListeners.NoOpRemoteListeners(), new NotifySink.NoOpNotifySink()),
                                      new RangesForEpoch(1, Ranges.of(TokenRange.fullRange(tableId, partitioner))),
                                      new InMemoryJournal(nodeId, new DefaultRandom(1)),
                                      executor);
    }
}
