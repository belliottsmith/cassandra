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

package org.apache.cassandra.service.accord.journal;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.local.FindKeys;
import accord.local.Node;
import accord.local.RedundantBefore;
import accord.primitives.Ranges;
import accord.primitives.Routable.Domain;
import accord.primitives.Txn.Kind;
import accord.primitives.TxnId;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.api.TokenKey;

/**
 * {@link JournalRangeIndex.Loader} filters the range transactions it finds in the cache by their interval alone, before
 * it has their status, durability or execution time.
 */
public class JournalRangeIndexLoaderTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.clientInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Test
    public void isMaybeRelevantWithOnlyAnInterval()
    {
        TableId table = TableId.fromLong(1);
        TokenRange range = TokenRange.create(new TokenKey(table, new Murmur3Partitioner.LongToken(0)), new TokenKey(table, new Murmur3Partitioner.LongToken(100)));
        Node.Id node = new Node.Id(1);
        TxnId primary = new TxnId(1, 100, Kind.Write, Domain.Range, node);
        TxnId earlier = new TxnId(1, 50, Kind.Write, Domain.Range, node);
        JournalRangeIndex.Loader loader = new JournalRangeIndex.Loader(null, RedundantBefore.EMPTY, null, primary, Ranges.of(range),
                                                                       primary.witnesses(), TxnId.NONE, primary, FindKeys.CONFLICTS);
        Assert.assertTrue(loader.isMaybeRelevant(new JournalRangeIndex.TxnIdInterval(range, earlier)));
    }
}
