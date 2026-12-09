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

package org.apache.cassandra.cql3.statements.schema;

import org.junit.Test;

import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;

import static org.apache.cassandra.tcm.membership.MembershipUtils.endpoint;
import static org.apache.cassandra.tcm.ownership.OwnershipUtils.token;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A replication change for a keyspace with Accord tables must retain at least half the replicas of each range that
 * gains replicas, as otherwise the new replicas can never bootstrap.
 */
public class AlterKeyspaceAccordReplicaChangeTest
{
    private static final Token MIN = token(Long.MIN_VALUE);
    private static final Range<Token> LOW = new Range<>(MIN, token(0));
    private static final Range<Token> HIGH = new Range<>(token(0), MIN);

    @Test
    public void permitted()
    {
        // replace one of three
        validate(groups(LOW, 1, 2, 3), groups(LOW, 2, 3, 4));
        // add a datacenter, retaining half
        validate(groups(LOW, 1, 2, 3), groups(LOW, 1, 2, 3, 4, 5, 6));
        validate(groups(LOW, 1, 2), groups(LOW, 1, 2, 3, 4));
        // remove a datacenter, as no replicas are gained
        validate(groups(LOW, 1, 2, 3, 4, 5, 6), groups(LOW, 4, 5, 6));
        validate(groups(LOW, 1, 2, 3), groups(LOW, 1, 2, 3));
    }

    @Test
    public void rejected()
    {
        // replace two of three
        assertRejected(groups(LOW, 1, 2, 3), groups(LOW, 3, 4, 5));
        // move to another datacenter
        assertRejected(groups(LOW, 1, 2, 3), groups(LOW, 4, 5, 6));
        // grow without retaining half
        assertRejected(groups(LOW, 1, 2), groups(LOW, 1, 2, 3, 4, 5));
    }

    @Test
    public void everyRangeIsChecked()
    {
        ReplicaGroups before = ReplicaGroups.builder()
                                            .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(1), LOW))
                                            .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(2), LOW))
                                            .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(1), HIGH))
                                            .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(2), HIGH))
                                            .build();
        ReplicaGroups permitted = ReplicaGroups.builder()
                                               .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(1), LOW))
                                               .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(3), LOW))
                                               .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(1), HIGH))
                                               .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(2), HIGH))
                                               .build();
        validate(before, permitted);

        ReplicaGroups rejected = ReplicaGroups.builder()
                                              .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(1), LOW))
                                              .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(2), LOW))
                                              .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(3), HIGH))
                                              .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(4), HIGH))
                                              .build();
        assertRejected(before, rejected);
    }

    @Test
    public void rangesMayBeSplitDifferently()
    {
        Range<Token> lower = new Range<>(MIN, token(-50));
        Range<Token> upper = new Range<>(token(-50), token(0));
        ReplicaGroups split = ReplicaGroups.builder()
                                           .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(1), lower))
                                           .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(2), lower))
                                           .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(3), upper))
                                           .withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(4), upper))
                                           .build();
        assertRejected(groups(LOW, 1, 2), split);
        assertRejected(split, groups(LOW, 1, 2));
    }

    private static void validate(ReplicaGroups before, ReplicaGroups after)
    {
        AlterKeyspaceStatement.validateAccordReplicaChange("ks", before, after);
    }

    private static void assertRejected(ReplicaGroups before, ReplicaGroups after)
    {
        assertThatThrownBy(() -> validate(before, after))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Accord tables require at least half the replicas of each range gaining replicas to be retained");
    }

    private static ReplicaGroups groups(Range<Token> range, int... endpoints)
    {
        ReplicaGroups.Builder builder = ReplicaGroups.builder();
        for (int endpoint : endpoints)
            builder.withReplica(Epoch.FIRST, Replica.fullReplica(endpoint(endpoint), range));
        return builder.build();
    }
}
