/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.action.shard;

import org.apache.lucene.index.CorruptIndexException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RoutingNodesHelper;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardAllocationId;
import org.elasticsearch.cluster.routing.ShardIterator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.FailedShard;
import org.elasticsearch.cluster.routing.allocation.decider.ClusterRebalanceAllocationDecider;
import org.elasticsearch.cluster.service.ClusterStateTaskExecutorUtils;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.hamcrest.Matchers;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasItem;

public class ShardFailedTaskExecutorTests extends ESAllocationTestCase {

    private static final String INDEX = "INDEX";
    private AllocationService allocationService;
    private int numberOfReplicas;
    private Metadata metadata;
    private RoutingTable routingTable;
    private ClusterState clusterState;
    private ShardFailedTaskExecutor executor;

    @Before
    public void initClusterState() {
        allocationService = createAllocationService(
            Settings.builder()
                .put("cluster.routing.allocation.node_concurrent_recoveries", 8)
                .put(ClusterRebalanceAllocationDecider.CLUSTER_ROUTING_ALLOCATION_ALLOW_REBALANCE_SETTING.getKey(), "always")
                .build()
        );
        numberOfReplicas = randomIntBetween(2, 16);
        metadata = Metadata.builder()
            .put(
                IndexMetadata.builder(INDEX)
                    .settings(settings(IndexVersion.current()))
                    .numberOfShards(1)
                    .numberOfReplicas(numberOfReplicas)
                    .primaryTerm(0, randomIntBetween(2, 10))
            )
            .build();
        routingTable = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY)
            .addAsNew(metadata.getProject().index(INDEX))
            .build();
        clusterState = ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).routingTable(routingTable).build();
        executor = new ShardFailedTaskExecutor(allocationService, null);
    }

    public void testEmptyTaskListProducesSameClusterState() throws Exception {
        String reason = "test no-op";
        ClusterState currentState = createClusterStateWithStartedShards(reason);
        executeAndAssertSuccessful(currentState, List.of(), false);
    }

    public void testDuplicateFailuresAreOkay() throws Exception {
        String reason = "test duplicate failures are okay";
        ClusterState currentState = createClusterStateWithStartedShards(reason);
        List<ShardFailedTaskExecutor.Task> tasks = createExistingShards(currentState, reason);
        executeAndAssertOnlyRejectedByFailingPrimary(currentState, tasks);
    }

    public void testNonExistentShardsAreMarkedAsSuccessful() throws Exception {
        String reason = "test non existent shards are marked as successful";
        ClusterState currentState = createClusterStateWithStartedShards(reason);
        List<ShardFailedTaskExecutor.Task> tasks = createNonExistentShards(currentState, reason);
        executeAndAssertSuccessful(currentState, tasks, false);
    }

    public void testShardIdsBeyondNumberOfShardsAreMarkedAsSuccessful() throws Exception {
        ClusterState currentState = createClusterStateWithStartedShards("post-restore shrink");
        Index index = currentState.metadata().getProject().index(INDEX).getIndex();
        assertThat(currentState.metadata().getProject().index(INDEX).getNumberOfShards(), equalTo(1));

        ShardFailedTaskExecutor.Task task = new ShardFailedTaskExecutor.Task(
            new FailedShardEntry(
                new ShardId(index, randomIntBetween(1, 10)),
                UUIDs.randomBase64UUID(),
                randomLongBetween(0, 10),
                "failed recovery of removed split target after restore",
                new CorruptIndexException("simulated", index.getUUID()),
                true
            ),
            createTestListener()
        );
        executeAndAssertSuccessful(currentState, List.of(task), false);
    }

    public void testTriviallySuccessfulTasksBatchedWithFailingTasks() throws Exception {
        String reason = "test trivially successful tasks batched with failing tasks";
        ClusterState currentState = createClusterStateWithStartedShards(reason);
        List<ShardFailedTaskExecutor.Task> failingTasks = createExistingShards(currentState, reason);
        List<ShardFailedTaskExecutor.Task> nonExistentTasks = createNonExistentShards(currentState, reason);
        final Set<ShardFailedTaskExecutor.Task> rejectedByFailingPrimary = tasksRejectedByFailingPrimary(currentState, failingTasks);
        ShardFailedTaskExecutor failingExecutor = new ShardFailedTaskExecutor(allocationService, null) {
            @Override
            ClusterState applyFailedShards(ClusterState currentState, List<FailedShard> failedShards, List<ShardAllocationId> staleShards) {
                throw new RuntimeException("simulated applyFailedShards failure");
            }
        };
        List<ShardFailedTaskExecutor.Task> tasks = new ArrayList<>();
        tasks.addAll(failingTasks);
        tasks.addAll(nonExistentTasks);

        final var resultingState = ClusterStateTaskExecutorUtils.executeHandlingResults(
            currentState,
            failingExecutor,
            tasks,
            task -> assertThat(nonExistentTasks, hasItem(task)),
            (task, e) -> {
                assertThat(failingTasks, hasItem(task));
                if (rejectedByFailingPrimary.contains(task)) {
                    assertThat(e, Matchers.instanceOf(NoLongerPrimaryShardException.class));
                } else {
                    assertThat(e, Matchers.instanceOf(RuntimeException.class));
                    assertThat(e.getMessage(), equalTo("simulated applyFailedShards failure"));
                }
            }
        );
        assertSame(currentState, resultingState);
    }

    public void testIllegalShardFailureRequests() throws Exception {
        String reason = "test illegal shard failure requests";
        ClusterState currentState = createClusterStateWithStartedShards(reason);
        List<ShardFailedTaskExecutor.Task> failingTasks = createExistingShards(currentState, reason);
        List<ShardFailedTaskExecutor.Task> tasks = new ArrayList<>();
        for (ShardFailedTaskExecutor.Task failingTask : failingTasks) {
            FailedShardEntry entry = failingTask.entry();
            long primaryTerm = currentState.metadata()
                .getProject()
                .index(entry.getShardId().getIndex())
                .primaryTerm(entry.getShardId().id());
            tasks.add(
                new ShardFailedTaskExecutor.Task(
                    new FailedShardEntry(
                        entry.getShardId(),
                        entry.getAllocationId(),
                        randomIntBetween(1, (int) primaryTerm - 1),
                        entry.message,
                        entry.failure,
                        randomBoolean()
                    ),
                    createTestListener()
                )
            );
        }
        final var resultingState = ClusterStateTaskExecutorUtils.executeHandlingResults(
            currentState,
            executor,
            tasks,
            task -> fail("unexpectedly succeeded: " + task),
            (task, e) -> {
                if (e instanceof NoLongerPrimaryShardException noLongerPrimaryShardException) {
                    assertThat(noLongerPrimaryShardException.getShardId(), equalTo(task.entry().getShardId()));
                    assertThat(
                        noLongerPrimaryShardException.getMessage(),
                        equalTo(
                            "primary term ["
                                + task.entry().primaryTerm
                                + "] did not match current primary term ["
                                + currentState.metadata()
                                    .getProject()
                                    .index(task.entry().getShardId().getIndex())
                                    .primaryTerm(task.entry().getShardId().id())
                                + "]"
                        )
                    );
                } else {
                    assert false : e;
                }
            }
        );
        assertSame(currentState, resultingState);
    }

    public void testMarkAsStaleWhenFailingShard() throws Exception {
        final MockAllocationService allocation = createAllocationService();
        ClusterState clusterState = createClusterStateWithStartedShards("test markAsStale");
        clusterState = startInitializingShardsAndReroute(allocation, clusterState);
        IndexShardRoutingTable shardRoutingTable = clusterState.routingTable().index(INDEX).shard(0);
        long primaryTerm = clusterState.metadata().getProject().index(INDEX).primaryTerm(0);
        final Set<String> oldInSync = clusterState.metadata().getProject().index(INDEX).inSyncAllocationIds(0);
        {
            ShardFailedTaskExecutor.Task failShardOnly = new ShardFailedTaskExecutor.Task(
                new FailedShardEntry(shardRoutingTable.shardId(), randomFrom(oldInSync), primaryTerm, "dummy", null, false),
                createTestListener()
            );
            ClusterState appliedState = executeAndAssertSuccessful(clusterState, List.of(failShardOnly), true);
            Set<String> newInSync = appliedState.metadata().getProject().index(INDEX).inSyncAllocationIds(0);
            assertThat(newInSync, equalTo(oldInSync));
        }
        {
            final String failedAllocationId = randomFrom(oldInSync);
            ShardFailedTaskExecutor.Task failAndMarkAsStale = new ShardFailedTaskExecutor.Task(
                new FailedShardEntry(shardRoutingTable.shardId(), failedAllocationId, primaryTerm, "dummy", null, true),
                createTestListener()
            );
            ClusterState appliedState = executeAndAssertSuccessful(clusterState, List.of(failAndMarkAsStale), true);
            Set<String> newInSync = appliedState.metadata().getProject().index(INDEX).inSyncAllocationIds(0);
            assertThat(Sets.difference(oldInSync, newInSync), contains(failedAllocationId));
        }
    }

    /**
     * Assert a replica's stale-mark is rejected and the replica stays in-sync and is promoted when the primary's own failure is in the
     * same batch, whatever the order of the two tasks.
     */
    public void testStaleMarkIsRejectedWhenBatchedWithTheFailureOfThePrimary() throws Exception {
        final ClusterState startedState = startAllShards();
        final IndexShardRoutingTable shardRoutingTable = startedState.routingTable().index(INDEX).shard(0);
        final ShardRouting primary = shardRoutingTable.primaryShard();
        final ShardRouting replica = randomInSyncReplica(startedState);
        final long primaryTerm = startedState.metadata().getProject().index(INDEX).primaryTerm(0);
        final var staleMark = new ShardFailedTaskExecutor.Task(
            new FailedShardEntry(shardRoutingTable.shardId(), replica.allocationId().getId(), primaryTerm, "dummy", null, true),
            createTestListener()
        );
        final var primaryFailure = new ShardFailedTaskExecutor.Task(
            new FailedShardEntry(shardRoutingTable.shardId(), primary.allocationId().getId(), 0L, "dummy", null, true),
            createTestListener()
        );
        final List<ShardFailedTaskExecutor.Task> tasks = randomBoolean()
            ? List.of(staleMark, primaryFailure)
            : List.of(primaryFailure, staleMark);

        final List<ShardFailedTaskExecutor.Task> succeeded = new ArrayList<>();
        final List<Exception> staleMarkFailures = new ArrayList<>();
        final ClusterState resultingState = ClusterStateTaskExecutorUtils.executeHandlingResults(
            startedState,
            executor,
            tasks,
            succeeded::add,
            (task, e) -> {
                assertSame(staleMark, task);
                staleMarkFailures.add(e);
            }
        );

        assertThat(staleMarkFailures, contains(Matchers.instanceOf(NoLongerPrimaryShardException.class)));
        assertThat(succeeded, contains(primaryFailure));
        final Set<String> inSync = resultingState.metadata().getProject().index(INDEX).inSyncAllocationIds(0);
        assertThat(inSync, hasItem(replica.allocationId().getId()));
        final ShardRouting newPrimary = resultingState.routingTable().index(INDEX).shard(0).primaryShard();
        assertThat(newPrimary.allocationId().getId(), Matchers.not(equalTo(primary.allocationId().getId())));
        assertTrue("a started in-sync copy is promoted", newPrimary.assignedToNode());
        assertThat(inSync, hasItem(newPrimary.allocationId().getId()));
    }

    /**
     * Assert a replica's stale-mark still applies when the batched failure with a zero primary term is for another shard.
     */
    public void testStaleMarkStillAppliesWhenBatchedWithTheFailureOfAnotherShard() throws Exception {
        final ClusterState startedState = startAllShards();
        final IndexShardRoutingTable shardRoutingTable = startedState.routingTable().index(INDEX).shard(0);
        final String replicaAllocationId = randomInSyncReplica(startedState).allocationId().getId();
        final long primaryTerm = startedState.metadata().getProject().index(INDEX).primaryTerm(0);
        final var staleMark = new ShardFailedTaskExecutor.Task(
            new FailedShardEntry(shardRoutingTable.shardId(), replicaAllocationId, primaryTerm, "dummy", null, true),
            createTestListener()
        );
        final var otherShardFailure = new ShardFailedTaskExecutor.Task(
            new FailedShardEntry(
                new ShardId(randomIdentifier(), UUIDs.randomBase64UUID(), 0),
                UUIDs.randomBase64UUID(),
                0L,
                "dummy",
                null,
                true
            ),
            createTestListener()
        );
        final List<ShardFailedTaskExecutor.Task> tasks = randomBoolean()
            ? List.of(staleMark, otherShardFailure)
            : List.of(otherShardFailure, staleMark);

        final ClusterState resultingState = ClusterStateTaskExecutorUtils.executeAndAssertSuccessful(startedState, executor, tasks);

        final Set<String> inSync = resultingState.metadata().getProject().index(INDEX).inSyncAllocationIds(0);
        assertThat(inSync, Matchers.not(hasItem(replicaAllocationId)));
    }

    private ShardRouting randomInSyncReplica(ClusterState state) {
        final IndexShardRoutingTable shardRoutingTable = state.routingTable().index(INDEX).shard(0);
        final Set<String> inSync = state.metadata().getProject().index(INDEX).inSyncAllocationIds(0);
        final List<ShardRouting> inSyncReplicas = shardRoutingTable.replicaShards()
            .stream()
            .filter(shard -> shard.started() && inSync.contains(shard.allocationId().getId()))
            .toList();
        assertFalse("expected an in-sync replica", inSyncReplicas.isEmpty());
        return randomFrom(inSyncReplicas);
    }

    private ClusterState startAllShards() {
        return startInitializingShardsAndReroute(createAllocationService(), createClusterStateWithStartedShards("test batched stale mark"));
    }

    private ClusterState createClusterStateWithStartedShards(String reason) {
        int numberOfNodes = 1 + numberOfReplicas;
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder();
        IntStream.rangeClosed(1, numberOfNodes).mapToObj(node -> newNode("node" + node)).forEach(nodes::add);
        ClusterState stateAfterAddingNode = ClusterState.builder(clusterState).nodes(nodes).build();
        ClusterState stateWithInitializingPrimary = allocationService.reroute(stateAfterAddingNode, reason, ActionListener.noop());
        ClusterState stateWithStartedPrimary = startInitializingShardsAndReroute(allocationService, stateWithInitializingPrimary);
        final boolean secondReroute = randomBoolean();
        ClusterState resultingState = secondReroute
            ? startInitializingShardsAndReroute(allocationService, stateWithStartedPrimary)
            : stateWithStartedPrimary;
        final var indexShardRoutingTable = resultingState.routingTable().shardRoutingTable(INDEX, 0);
        assertTrue(indexShardRoutingTable.primaryShard().started());
        assertTrue(
            RoutingNodesHelper.asStream(indexShardRoutingTable)
                .anyMatch(sr -> sr.primary() == false && sr.unassigned() == false && (sr.started() || secondReroute == false))
        );
        return resultingState;
    }

    private List<ShardFailedTaskExecutor.Task> createExistingShards(ClusterState currentState, String reason) {
        List<ShardRouting> shards = new ArrayList<>();
        List<ShardIterator> shardGroups = currentState.routingTable().allAssignedShardsGrouped(new String[] { INDEX }, true);
        for (ShardIterator shardIt : shardGroups) {
            for (ShardRouting shard : shardIt) {
                shards.add(shard);
            }
        }
        List<ShardRouting> failures = randomSubsetOf(randomIntBetween(1, 1 + shards.size() / 4), shards.toArray(new ShardRouting[0]));
        String indexUUID = metadata.getProject().index(INDEX).getIndexUUID();
        int numberOfTasks = randomIntBetween(failures.size(), 2 * failures.size());
        List<ShardRouting> shardsToFail = new ArrayList<>(numberOfTasks);
        for (int i = 0; i < numberOfTasks; i++) {
            shardsToFail.add(randomFrom(failures));
        }
        return toTasks(currentState, shardsToFail, indexUUID, reason);
    }

    private List<ShardFailedTaskExecutor.Task> createNonExistentShards(ClusterState currentState, String reason) {
        // add shards from a non-existent index
        String nonExistentIndexUUID = "non-existent";
        Index index = new Index("non-existent", nonExistentIndexUUID);
        List<String> nodeIds = new ArrayList<>(currentState.nodes().getNodes().keySet());
        List<ShardRouting> nonExistentShards = new ArrayList<>();
        nonExistentShards.add(nonExistentShardRouting(index, nodeIds, true));
        for (int i = 0; i < numberOfReplicas; i++) {
            nonExistentShards.add(nonExistentShardRouting(index, nodeIds, false));
        }

        List<ShardFailedTaskExecutor.Task> existingShards = createExistingShards(currentState, reason);
        List<ShardFailedTaskExecutor.Task> shardsWithMismatchedAllocationIds = new ArrayList<>();
        for (ShardFailedTaskExecutor.Task existingShard : existingShards) {
            FailedShardEntry entry = existingShard.entry();
            shardsWithMismatchedAllocationIds.add(
                new ShardFailedTaskExecutor.Task(
                    new FailedShardEntry(entry.getShardId(), UUIDs.randomBase64UUID(), 0L, entry.message, entry.failure, randomBoolean()),
                    createTestListener()
                )
            );
        }

        List<ShardFailedTaskExecutor.Task> tasks = new ArrayList<>();
        nonExistentShards.forEach(
            shard -> tasks.add(
                new ShardFailedTaskExecutor.Task(
                    new FailedShardEntry(
                        shard.shardId(),
                        shard.allocationId().getId(),
                        0L,
                        reason,
                        new CorruptIndexException("simulated", nonExistentIndexUUID),
                        randomBoolean()
                    ),
                    createTestListener()
                )
            )
        );
        tasks.addAll(shardsWithMismatchedAllocationIds);
        return tasks;
    }

    private ShardRouting nonExistentShardRouting(Index index, List<String> nodeIds, boolean primary) {
        ShardRoutingState state = randomFrom(ShardRoutingState.INITIALIZING, ShardRoutingState.RELOCATING, ShardRoutingState.STARTED);
        return TestShardRouting.newShardRouting(
            new ShardId(index, 0),
            randomFrom(nodeIds),
            state == ShardRoutingState.RELOCATING ? randomFrom(nodeIds) : null,
            primary,
            state
        );
    }

    /**
     * The tasks that report a failed replication to a copy of the only shard while another task of the batch fails its primary. They are
     * rejected, because the primary is going away and the copy could still be promoted.
     */
    private static Set<ShardFailedTaskExecutor.Task> tasksRejectedByFailingPrimary(
        ClusterState state,
        List<ShardFailedTaskExecutor.Task> tasks
    ) {
        final String primaryAllocationId = state.routingTable().index(INDEX).shard(0).primaryShard().allocationId().getId();
        final boolean primaryFails = tasks.stream()
            .anyMatch(task -> task.entry().primaryTerm == 0L && task.entry().getAllocationId().equals(primaryAllocationId));
        final Set<ShardFailedTaskExecutor.Task> rejected = Collections.newSetFromMap(new IdentityHashMap<>());
        if (primaryFails) {
            tasks.stream().filter(task -> task.entry().primaryTerm > 0L).forEach(rejected::add);
        }
        return rejected;
    }

    /**
     * Executes the tasks and asserts that exactly the ones rejected because the primary fails in the same batch are rejected, that the
     * others succeed, and that no copy they failed is still assigned.
     */
    private void executeAndAssertOnlyRejectedByFailingPrimary(ClusterState clusterState, List<ShardFailedTaskExecutor.Task> tasks)
        throws Exception {
        final Set<ShardFailedTaskExecutor.Task> expectedRejected = tasksRejectedByFailingPrimary(clusterState, tasks);
        final Set<ShardFailedTaskExecutor.Task> rejected = Collections.newSetFromMap(new IdentityHashMap<>());
        final List<ShardFailedTaskExecutor.Task> succeeded = new ArrayList<>();
        final ClusterState resultingState = ClusterStateTaskExecutorUtils.executeHandlingResults(
            clusterState,
            executor,
            tasks,
            succeeded::add,
            (task, e) -> {
                assertThat(e, Matchers.instanceOf(NoLongerPrimaryShardException.class));
                rejected.add(task);
            }
        );

        assertThat(rejected, equalTo(expectedRejected));
        assertThat(succeeded.size() + rejected.size(), equalTo(tasks.size()));
        assertNotSame(clusterState, resultingState);
        for (ShardRouting shard : resultingState.getRoutingTable().allShardsIterator()) {
            if (shard.assignedToNode()) {
                for (final var task : succeeded) {
                    assertFalse(
                        "task " + task + ", shard routing " + shard,
                        task.entry().getShardId().equals(shard.shardId())
                            && task.entry().getAllocationId().equals(shard.allocationId().getId())
                    );
                }
            }
        }
    }

    private ClusterState executeAndAssertSuccessful(
        ClusterState clusterState,
        List<ShardFailedTaskExecutor.Task> tasks,
        boolean expectChange
    ) throws Exception {

        final var resultingState = ClusterStateTaskExecutorUtils.executeAndAssertSuccessful(clusterState, executor, tasks);
        if (expectChange) {
            assertNotSame(clusterState, resultingState);
        } else {
            assertSame(clusterState, resultingState);
        }

        for (ShardRouting shard : resultingState.getRoutingTable().allShardsIterator()) {
            if (shard.assignedToNode()) {
                for (final var task : tasks) {
                    assertFalse(
                        "task " + task + ", shard routing " + shard,
                        task.entry().getShardId().equals(shard.shardId())
                            && task.entry().getAllocationId().equals(shard.allocationId().getId())
                    );
                }
            }
        }

        return resultingState;
    }

    private static List<ShardFailedTaskExecutor.Task> toTasks(
        ClusterState currentState,
        List<ShardRouting> shards,
        String indexUUID,
        String message
    ) {
        return shards.stream()
            .map(
                shard -> new ShardFailedTaskExecutor.Task(
                    new FailedShardEntry(
                        shard.shardId(),
                        shard.allocationId().getId(),
                        randomBoolean() ? 0L : currentState.metadata().getProject().getIndexSafe(shard.index()).primaryTerm(shard.id()),
                        message,
                        new CorruptIndexException("simulated", indexUUID),
                        randomBoolean()
                    ),
                    createTestListener()
                )
            )
            .toList();
    }

    private static <T> ActionListener<T> createTestListener() {
        return ActionTestUtils.assertNoFailureListener(t -> {});
    }
}
