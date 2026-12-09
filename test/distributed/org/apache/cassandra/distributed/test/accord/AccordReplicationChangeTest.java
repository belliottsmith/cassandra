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

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.Assertions;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.topology.EpochReady;

import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.AssertionUtils;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * A replication change to a keyspace with Accord tables must retain at least half the replicas of each range gaining
 * replicas, else the new replicas can never bootstrap. Moving a keyspace between datacenters must therefore add the
 * new datacenter before removing the old one.
 */
public class AccordReplicationChangeTest extends AccordTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AccordReplicationChangeTest.class);

    private static final String DC1 = "{'class': 'NetworkTopologyStrategy', 'datacenter1': 2}";
    private static final String DC2 = "{'class': 'NetworkTopologyStrategy', 'datacenter2': 2}";
    private static final String BOTH = "{'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 2}";

    @Override
    protected Logger logger()
    {
        return logger;
    }

    @BeforeClass
    public static void setupClass() throws IOException
    {
        // nodes 1 and 2 in datacenter1, 3 and 4 in datacenter2; bootstrap streams, so requires NETWORK
        AccordTestBase.setupCluster(builder -> builder.withDCs(2).appendConfig(c -> c.with(Feature.NETWORK)), 4);
    }

    @Test
    public void moveBetweenDatacenters()
    {
        String ks = "accord_move_dc";
        SHARED_CLUSTER.schemaChange("CREATE KEYSPACE " + ks + " WITH replication = " + DC1);
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + ks + ".tbl (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
        write(ks, 1);

        Assertions.assertThatThrownBy(() -> SHARED_CLUSTER.schemaChange("ALTER KEYSPACE " + ks + " WITH replication = " + DC2))
                  .has(AssertionUtils.isThrowableInstanceof(InvalidRequestException.class))
                  .hasMessageContaining("Accord tables require at least half the replicas of each range gaining replicas to be retained");

        SHARED_CLUSTER.schemaChange("ALTER KEYSPACE " + ks + " WITH replication = " + BOTH);
        write(ks, 2);
        // the guard cannot see whether replicas added by an earlier change have bootstrapped, so we must wait
        awaitReadable(SHARED_CLUSTER.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch()), 3, 4);
        // removing replicas is not constrained
        SHARED_CLUSTER.schemaChange("ALTER KEYSPACE " + ks + " WITH replication = " + DC2);
        write(ks, 3);

        for (int node = 1 ; node <= 4 ; ++node)
        {
            for (int k = 1 ; k <= 3 ; ++k)
                assertRows(SHARED_CLUSTER.coordinator(node).execute("SELECT k, v FROM " + ks + ".tbl WHERE k = ?", ConsistencyLevel.QUORUM, k), row(k, k));
        }
    }

    @Test
    public void nonAccordKeyspaceIsNotConstrained()
    {
        String ks = "non_accord_move_dc";
        SHARED_CLUSTER.schemaChange("CREATE KEYSPACE " + ks + " WITH replication = " + DC1);
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + ks + ".tbl (k int PRIMARY KEY, v int)");
        SHARED_CLUSTER.schemaChange("ALTER KEYSPACE " + ks + " WITH replication = " + DC2);
    }

    private static void awaitReadable(long epoch, int... nodes)
    {
        for (int node : nodes)
        {
            SHARED_CLUSTER.get(node).runOnInstance(() -> {
                try
                {
                    AccordService.instance().epochReady(Epoch.create(epoch), EpochReady::reads).get(2, TimeUnit.MINUTES);
                }
                catch (Throwable t)
                {
                    throw new AssertionError(t);
                }
            });
        }
    }

    private static void write(String ks, int k)
    {
        SHARED_CLUSTER.coordinator(1).execute("INSERT INTO " + ks + ".tbl (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);
    }
}
