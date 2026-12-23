/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.transport.ssl;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.reindex.BulkByPaginatedSearchResponse;
import org.elasticsearch.index.reindex.ReindexRequestBuilder;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.reindex.ReindexPlugin;
import org.elasticsearch.reindex.ReindexSettings;
import org.elasticsearch.test.ESIntegTestCase.ClusterScope;
import org.elasticsearch.test.ESIntegTestCase.Scope;
import org.elasticsearch.test.SecurityIntegTestCase;
import org.elasticsearch.transport.TransportSettings;

import java.util.ArrayList;
import java.util.Collection;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.empty;

/**
 * Runs a reindex over a TLS transport between two real nodes, from a node with a limit on its REQUEST breaker, and checks that the
 * charge for the read buffers counts against that limit.
 */
@ClusterScope(scope = Scope.TEST, numDataNodes = 2, numClientNodes = 0, supportsDedicatedMasters = false)
public class HeldReindexPageRequestBreakerIT extends SecurityIntegTestCase {

    private int docs;
    private long sourceBytes;

    /**
     * Assert a reindex whose response is read over TLS is rejected by the request breaker when the setting is on and is not when it is
     * off, for a limit of 1.5 times the source bytes, and that it is not rejected when the setting is on and the limit is 3 times the
     * source bytes. With the setting on the response is counted when it arrives and again when it is read into charged buffers, which
     * is about 2 to 2.25 times its size, so the roomy limit is above that and the tight one below it. This shows the read charge adds
     * to what the breaker holds. It does not show the charge is the allocated size, because with assertions on the allocator is wrapped
     * and the charge is only the payload, nor that held hits are charged once.
     */
    public void testReadChargeTripsRequestBreakerOnlyWhenSettingIsOn() throws Exception {
        indexLargeDocs();
        updateClusterSettings(Settings.builder().put(ReindexSettings.REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING.getKey(), "1kb"));

        String tight = startCoordinatorWithLimit((long) (sourceBytes * 1.5));
        boolean onFirst = randomBoolean();
        assertEquals(onFirst, reindexTrips(tight, onFirst));
        assertEquals(onFirst == false, reindexTrips(tight, onFirst == false));

        String roomy = startCoordinatorWithLimit(sourceBytes * 3);
        assertFalse(reindexTrips(roomy, true));
    }

    @Override
    protected boolean transportSSLEnabled() {
        return true;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(ReindexPlugin.class);
        return plugins;
    }

    /**
     * The test cluster makes a node's request breaker a no-op on one random node in ten, which charges nothing for held hits.
     * Compression is off so the bytes that arrive are the size of the response whatever the test cluster would pick.
     */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(), "memory")
            .put(TransportSettings.TRANSPORT_COMPRESS.getKey(), "false")
            .build();
    }

    private void indexLargeDocs() {
        final String dataNode = internalCluster().getNodeNames()[0];
        for (String index : new String[] { "source", "dest" }) {
            assertAcked(
                prepareCreate(index).setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.routing.allocation.require._name", dataNode)
                )
            );
        }
        docs = between(5, 15);
        final int sourceChars = between(30_000, 60_000);
        sourceBytes = docs * (sourceChars + 8L);
        for (int i = 0; i < docs; i++) {
            prepareIndex("source").setId(Integer.toString(i)).setSource("f", randomAlphaOfLength(sourceChars)).get();
        }
        refresh("source");
        ensureGreen("source", "dest");
    }

    private String startCoordinatorWithLimit(long limit) {
        return internalCluster().startCoordinatingOnlyNode(
            Settings.builder().put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit + "b").build()
        );
    }

    /**
     * Sets the setting, waits for the coordinator to apply it, reindexes through it and returns whether the request
     * breaker rejected it, then checks the breaker there is back at zero.
     */
    private boolean reindexTrips(String coordinator, boolean chargeAllocated) throws Exception {
        updateClusterSettings(
            Settings.builder().put(HierarchyCircuitBreakerService.CHARGE_ALLOCATED_BUFFER_BYTES_SETTING.getKey(), chargeAllocated)
        );
        ClusterSettings clusterSettings = internalCluster().clusterService(coordinator).getClusterSettings();
        assertBusy(
            () -> assertEquals(chargeAllocated, clusterSettings.get(HierarchyCircuitBreakerService.CHARGE_ALLOCATED_BUFFER_BYTES_SETTING))
        );
        boolean tripped = trips(coordinator);
        CircuitBreaker breaker = internalCluster().getInstance(CircuitBreakerService.class, coordinator).getBreaker(CircuitBreaker.REQUEST);
        assertBusy(() -> assertEquals(0L, breaker.getUsed()));
        return tripped;
    }

    /**
     * Reindexes through the coordinator and returns whether the request breaker rejected it. Any other failure fails the test, and a
     * reindex that is not rejected must have copied every document.
     */
    private boolean trips(String coordinator) {
        BulkByPaginatedSearchResponse response;
        try {
            response = new ReindexRequestBuilder(client(coordinator)).source("source").destination("dest").get();
        } catch (Exception e) {
            if (ExceptionsHelper.unwrap(e, CircuitBreakingException.class) != null) {
                return true;
            }
            throw e;
        }
        boolean tripped = response.getSearchFailures()
            .stream()
            .anyMatch(f -> ExceptionsHelper.unwrap(f.getReason(), CircuitBreakingException.class) != null)
            || response.getBulkFailures()
                .stream()
                .anyMatch(f -> ExceptionsHelper.unwrap(f.getCause(), CircuitBreakingException.class) != null);
        if (tripped == false) {
            assertThat(response.getSearchFailures(), empty());
            assertThat(response.getBulkFailures(), empty());
            assertEquals(docs, response.getCreated() + response.getUpdated());
        }
        return tripped;
    }
}
