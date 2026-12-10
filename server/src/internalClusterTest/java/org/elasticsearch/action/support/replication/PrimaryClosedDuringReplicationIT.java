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
        final String replicaAllocationId = replicaRouting.allocationId().getId();
        final String primaryNode = initialState.nodes().get(primaryRouting.currentNodeId()).getName();
        final String replicaNode = initialState.nodes().get(replicaRouting.currentNodeId()).getName();

        final int heldDocs = between(1, 5);
        // Seq nos start at 0, so the last document of the held write is the one after all the warm-up documents.
        final long heldSeqNo = warmUpDocs + heldDocs - 1;

        final HeldReplicaRequests heldReplicaRequests = new HeldReplicaRequests(MockTransportService.getInstance(replicaNode));
        final ParkedPrimaryFailures parkedPrimaryFailures = new ParkedPrimaryFailures(
            MockTransportService.getInstance(masterNode),
            primaryRouting.allocationId().getId()
        );
        final AtomicBoolean primaryWasUnassigned = new AtomicBoolean();
        final ClusterStateListener primaryUnassignedListener = (ClusterChangedEvent event) -> {
            if (event.state().routingTable().shardRoutingTable(shardId).primaryShard().unassigned()) {
                primaryWasUnassigned.set(true);
            }
        };
        masterClusterService.addListener(primaryUnassignedListener);

        try {
            final PlainActionFuture<BulkResponse> bulkFuture = sendBulkOfSize(heldDocs);
            heldReplicaRequests.awaitHeld();

            final IndexShard primaryShard = awaitPrimaryHasPersisted(primaryNode, shardId, heldSeqNo);
            primaryShard.failShard("test", new IOException("simulated"));
            awaitPrimaryPhaseFinished(primaryNode);
            parkedPrimaryFailures.release();

            final BulkResponse bulkResponse = safeGet(bulkFuture);
            assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            assertReplicaPromotedAndInSync(masterClusterService.state(), shardId, replicaAllocationId);
            assertFalse("the primary was unassigned, so the replica must have been marked stale", primaryWasUnassigned.get());
        } finally {
            masterClusterService.removeListener(primaryUnassignedListener);
            parkedPrimaryFailures.release();
            parkedPrimaryFailures.clearRules();
            heldReplicaRequests.clearRulesAndReplay();
        }
    }

    private static PlainActionFuture<BulkResponse> sendBulkOfSize(int docs) {
        final PlainActionFuture<BulkResponse> bulkFuture = new PlainActionFuture<>();
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < docs; i++) {
            bulkRequest.add(new IndexRequest(INDEX).source("field", randomAlphaOfLength(8)));
        }
        client().bulk(bulkRequest, bulkFuture);
        return bulkFuture;
    }

    /** Waits until the primary has persisted the write, so its own translog sync can't be the first thing to fail. */
    private IndexShard awaitPrimaryHasPersisted(String primaryNode, ShardId shardId, long seqNo) throws Exception {
        final IndexShard primaryShard = internalCluster().getInstance(IndicesService.class, primaryNode).getShardOrNull(shardId);
        assertNotNull(primaryShard);
        assertBusy(() -> assertThat(primaryShard.getLocalCheckpoint(), greaterThanOrEqualTo(seqNo)));
        return primaryShard;
    }

    private void awaitPrimaryPhaseFinished(String primaryNode) throws Exception {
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
    }

    private static void assertReplicaPromotedAndInSync(ClusterState finalState, ShardId shardId, String replicaAllocationId) {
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
    }

    /** Stashes the replica's incoming write request instead of running it, so it can be replayed once the primary has closed. */
    private class HeldReplicaRequests {
        private final MockTransportService replicaTransport;
        private final Queue<CheckedRunnable<Exception>> requests = new ConcurrentLinkedQueue<>();
        private final CountDownLatch held = new CountDownLatch(1);

        HeldReplicaRequests(MockTransportService replicaTransport) {
            this.replicaTransport = replicaTransport;
            replicaTransport.addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[r]", (handler, request, channel, task) -> {
                requests.add(() -> handler.messageReceived(request, channel, task));
                held.countDown();
            });
        }

        void awaitHeld() {
            safeAwait(held);
        }

        void clearRulesAndReplay() {
            replicaTransport.clearAllRules();
            for (CheckedRunnable<Exception> request : requests) {
                try {
                    request.run();
                } catch (Exception e) {
                    logger.debug("replaying the held replica request failed", e);
                }
            }
        }
    }

    /** Parks the primary's own shard-failed request on the master so the master sees any report about the replica first. */
    private class ParkedPrimaryFailures {
        private final MockTransportService masterTransport;
        private final Queue<CheckedRunnable<Exception>> parked = new ConcurrentLinkedQueue<>();
        private boolean parking = true;

        ParkedPrimaryFailures(MockTransportService masterTransport, String primaryAllocationId) {
            this.masterTransport = masterTransport;
            masterTransport.addRequestHandlingBehavior(ShardStateAction.SHARD_FAILED_ACTION_NAME, (handler, request, channel, task) -> {
                // Checking the flag and parking happen under the lock the release takes, so no request is parked after the release.
                final boolean park;
                synchronized (parked) {
                    park = parking && request instanceof FailedShardEntry entry && entry.getAllocationId().equals(primaryAllocationId);
                    if (park) {
                        parked.add(() -> handler.messageReceived(request, channel, task));
                    }
                }
                if (park == false) {
                    handler.messageReceived(request, channel, task);
                }
            });
        }

        void release() throws Exception {
            final List<CheckedRunnable<Exception>> toReplay;
            synchronized (parked) {
                parking = false;
                toReplay = List.copyOf(parked);
                parked.clear();
            }
            for (CheckedRunnable<Exception> request : toReplay) {
                request.run();
            }
        }

        void clearRules() {
            masterTransport.clearAllRules();
        }
    }
}
