/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.CapturingTransport;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.contains;

/**
 * Checks that {@link TransportService} hands the value of {@code indices.breaker.request.charge_allocated_buffer_bytes} to the
 * transport, from the node settings when it is created and from every cluster settings update after that.
 */
public class TransportServiceChargeAllocatedBufferBytesTests extends ESTestCase {

    /**
     * Assert the transport is given the value from the node settings when the transport service is created.
     */
    public void testNodeSettingReachesTransportWhenServiceIsCreated() {
        boolean charge = randomBoolean();
        RecordingTransport transport = new RecordingTransport();
        newTransportService(chargeSettings(charge), transport);
        assertThat(transport.values, contains(charge));
    }

    /**
     * Assert the transport is given the new value whenever the setting is updated in the cluster settings.
     */
    public void testClusterSettingsUpdateReachesTransport() {
        boolean initial = randomBoolean();
        RecordingTransport transport = new RecordingTransport();
        ClusterSettings clusterSettings = newTransportService(chargeSettings(initial), transport);
        clusterSettings.applySettings(chargeSettings(initial == false));
        clusterSettings.applySettings(chargeSettings(initial));
        assertThat(transport.values, contains(initial, initial == false, initial));
    }

    /**
     * Assert the setting reaches the real transport behind a {@link MockTransportService}, from the node settings and from every
     * cluster settings update, so a test cluster that keeps the mock transport charges buffers when the setting is on.
     */
    public void testSettingReachesTransportBehindMockTransportService() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            ClusterSettings clusterSettings = new ClusterSettings(chargeSettings(true), ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
            try (
                MockTransportService service = MockTransportService.createNewService(
                    chargeSettings(true),
                    VersionInformation.CURRENT,
                    TransportVersion.current(),
                    threadPool,
                    clusterSettings
                )
            ) {
                TcpTransport transport = (TcpTransport) service.getOriginalTransport();
                TcpChannel clientChannel = new FakeTcpChannel(false);
                assertNotNull(transport.allocatedBufferBreaker(clientChannel));
                clusterSettings.applySettings(chargeSettings(false));
                assertNull(transport.allocatedBufferBreaker(clientChannel));
                clusterSettings.applySettings(chargeSettings(true));
                assertNotNull(transport.allocatedBufferBreaker(clientChannel));
            }
        } finally {
            terminate(threadPool);
        }
    }

    private static Settings chargeSettings(boolean charge) {
        return Settings.builder().put(HierarchyCircuitBreakerService.CHARGE_ALLOCATED_BUFFER_BYTES_SETTING.getKey(), charge).build();
    }

    private static ClusterSettings newTransportService(Settings settings, CapturingTransport transport) {
        DeterministicTaskQueue deterministicTaskQueue = new DeterministicTaskQueue();
        ThreadPool threadPool = deterministicTaskQueue.getThreadPool();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        DiscoveryNode localNode = DiscoveryNodeUtils.create("node0");
        new TransportService(
            settings,
            transport,
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            x -> localNode,
            clusterSettings,
            new ClusterConnectionManager(settings, transport, threadPool.getThreadContext()),
            new TaskManager(settings, threadPool, Set.of())
        );
        return clusterSettings;
    }

    /**
     * A transport that records the values it is given. Using a real transport would need a bound network stack, and the transport service
     * only calls this setter.
     */
    private static final class RecordingTransport extends CapturingTransport {
        private final List<Boolean> values = new ArrayList<>();

        @Override
        public void setChargeAllocatedBufferBytes(boolean chargeAllocatedBufferBytes) {
            values.add(chargeAllocatedBufferBytes);
        }
    }
}
