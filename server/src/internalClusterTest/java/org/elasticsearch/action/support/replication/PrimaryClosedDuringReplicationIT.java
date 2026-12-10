/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.support.replication;

import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.action.shard.FailedShardEntry;
import org.elasticsearch.cluster.action.shard.ShardStateAction;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.ESIntegTestCase.ClusterScope;
import org.elasticsearch.test.ESIntegTestCase.Scope;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * Checks that a primary which closes while a write to its replica is in flight leaves the replica in the in-sync set, so the replica
 * can be promoted and the write retried on it.
 */
@ClusterScope(scope = Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public class PrimaryClosedDuringReplicationIT extends ESIntegTestCase {

    private static final String INDEX = "test";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MockTransportService.TestPlugin.class);
    }

    /**
     * Assert the replica stays in-sync, is promoted and serves the retried write when the primary shard fails during a write to it.
     * The primary's own failure reaches the master after any report about the replica, so a replica wrongly reported as failed is
     * marked stale first and no in-sync copy is left to promote.
     */
    public void testReplicaStaysInSyncWhenPrimaryClosesDuringReplication() throws Exception {
        final String masterNode = internalCluster().startMasterOnlyNode();
        internalCluster().startDataOnlyNodes(2);
        createIndex(INDEX, indexSettings(1, 1).build());
        final ShardId shardId = new ShardId(resolveIndex(INDEX), 0);
        final int warmUpDocs = between(1, 5);
        for (int i = 0; i < warmUpDocs; i++) {
            prepareIndex(INDEX).setSource("field", randomAlphaOfLength(8)).get();
        }
        ensureGreen(INDEX);

        final ClusterService masterClusterService = internalCluster().getInstance(ClusterService.class, masterNode);
        final ClusterState initialState = masterClusterService.state();
        final ShardRouting primaryRouting = initialState.routingTable().shardRoutingTable(shardId).primaryShard();
        final ShardRouting replicaRouting = initialState.routingTable().shardRoutingTable(shardId).replicaShards().get(0);
        final String primaryAllocationId = primaryRouting.allocationId().getId();
        final String replicaAllocationId = replicaRouting.allocationId().getId();
        final String primaryNode = initialState.nodes().get(primaryRouting.currentNodeId()).getName();
        final String replicaNode = initialState.nodes().get(replicaRouting.currentNodeId()).getName();

        final int heldDocs = between(1, 5);
        // Seq nos start at 0, so the last document of the held write is the one after all the warm-up documents.
        final long heldSeqNo = warmUpDocs + heldDocs - 1;

        final Queue<CheckedRunnable<Exception>> heldReplicaRequests = new ConcurrentLinkedQueue<>();
        final CountDownLatch replicaRequestHeld = new CountDownLatch(1);
        final MockTransportService replicaTransport = MockTransportService.getInstance(replicaNode);
        replicaTransport.addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[r]", (handler, request, channel, task) -> {
            heldReplicaRequests.add(() -> handler.messageReceived(request, channel, task));
            replicaRequestHeld.countDown();
        });

        // The primary's own shard-failed request is parked so the master sees any report about the replica first.
        final Queue<CheckedRunnable<Exception>> parkedPrimaryFailures = new ConcurrentLinkedQueue<>();
        final boolean[] parking = { true };
        final MockTransportService masterTransport = MockTransportService.getInstance(masterNode);
        masterTransport.addRequestHandlingBehavior(ShardStateAction.SHARD_FAILED_ACTION_NAME, (handler, request, channel, task) -> {
            // Checking the flag and parking happen under the lock the release takes, so no request is parked after the release.
            final boolean park;
            synchronized (parkedPrimaryFailures) {
                park = parking[0] && request instanceof FailedShardEntry entry && entry.getAllocationId().equals(primaryAllocationId);
                if (park) {
                    parkedPrimaryFailures.add(() -> handler.messageReceived(request, channel, task));
                }
            }
            if (park == false) {
                handler.messageReceived(request, channel, task);
            }
        });
        final CheckedRunnable<Exception> releaseParkedPrimaryFailures = () -> {
            final List<CheckedRunnable<Exception>> toReplay;
            synchronized (parkedPrimaryFailures) {
                parking[0] = false;
                toReplay = List.copyOf(parkedPrimaryFailures);
                parkedPrimaryFailures.clear();
            }
            for (CheckedRunnable<Exception> parked : toReplay) {
                parked.run();
            }
        };

        final AtomicBoolean primaryWasUnassigned = new AtomicBoolean();
        final ClusterStateListener primaryUnassignedListener = (ClusterChangedEvent event) -> {
            if (event.state().routingTable().shardRoutingTable(shardId).primaryShard().unassigned()) {
                primaryWasUnassigned.set(true);
            }
        };
        masterClusterService.addListener(primaryUnassignedListener);

        try {
            final PlainActionFuture<BulkResponse> bulkFuture = new PlainActionFuture<>();
            final BulkRequest bulkRequest = new BulkRequest();
            for (int i = 0; i < heldDocs; i++) {
                bulkRequest.add(new IndexRequest(INDEX).source("field", randomAlphaOfLength(8)));
            }
            client().bulk(bulkRequest, bulkFuture);
            safeAwait(replicaRequestHeld);

            // Wait until the primary has persisted the write, so its own translog sync can't be the first thing to fail.
            final IndexShard primaryShard = internalCluster().getInstance(IndicesService.class, primaryNode).getShardOrNull(shardId);
            assertNotNull(primaryShard);
            assertBusy(() -> assertThat(primaryShard.getLocalCheckpoint(), greaterThanOrEqualTo(heldSeqNo)));
            primaryShard.failShard("test", new IOException("simulated"));

            final TransportService primaryTransportService = internalCluster().getInstance(TransportService.class, primaryNode);
            assertBusy(
                () -> assertFalse(
                    "primary phase of the write is still running",
                    primaryTransportService.getTaskManager()
                        .getTasks()
                        .values()
                        .stream()
                        .anyMatch(t -> t.getAction().equals(TransportShardBulkAction.ACTION_NAME + "[p]"))
                )
            );

            releaseParkedPrimaryFailures.run();

            final BulkResponse bulkResponse = safeGet(bulkFuture);
            assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            final ClusterState finalState = masterClusterService.state();
            assertThat(
                "the former replica should have been promoted",
                finalState.routingTable().shardRoutingTable(shardId).primaryShard().allocationId().getId(),
                equalTo(replicaAllocationId)
            );
            assertThat(
                "the replica should still be in-sync",
                finalState.metadata().getProject().index(INDEX).inSyncAllocationIds(0),
                hasItem(replicaAllocationId)
            );
            assertFalse("the primary was unassigned, so the replica must have been marked stale", primaryWasUnassigned.get());
        } finally {
            masterClusterService.removeListener(primaryUnassignedListener);
            releaseParkedPrimaryFailures.run();
            masterTransport.clearAllRules();
            replicaTransport.clearAllRules();
            for (CheckedRunnable<Exception> held : heldReplicaRequests) {
                try {
                    held.run();
                } catch (Exception e) {
                    logger.debug("replaying the held replica request failed", e);
                }
            }
        }
    }
}
