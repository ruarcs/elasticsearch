/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport.netty4;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks that {@link TransportService} passes the allocated-buffer charging setting on to the transport it wraps, both when it is
 * built and whenever the cluster setting changes.
 */
public class TransportServiceChargeAllocatedBufferBytesTests extends ESTestCase {

    private static final String SETTING = HierarchyCircuitBreakerService.CHARGE_ALLOCATED_BUFFER_BYTES_SETTING.getKey();

    private ThreadPool threadPool;

    @Before
    public void startThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    public void testTransportIsToldTheInitialSettingWhenTheServiceIsBuilt() {
        boolean enabled = randomBoolean();
        Settings settings = Settings.builder().put(SETTING, enabled).build();
        Netty4Transport transport = newTransport(settings);

        newService(settings, transport, new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS));

        assertThat(transport.chargesAllocatedBufferBytes(), equalTo(enabled));
    }

    public void testTransportFollowsDynamicUpdatesOfTheSetting() {
        Settings settings = Settings.EMPTY;
        Netty4Transport transport = newTransport(settings);
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        newService(settings, transport, clusterSettings);
        assertFalse(transport.chargesAllocatedBufferBytes());

        clusterSettings.applySettings(Settings.builder().put(SETTING, true).build());
        assertTrue(transport.chargesAllocatedBufferBytes());

        clusterSettings.applySettings(Settings.builder().put(SETTING, false).build());
        assertFalse(transport.chargesAllocatedBufferBytes());
    }

    private Netty4Transport newTransport(Settings settings) {
        return new Netty4Transport(
            settings,
            TransportVersion.current(),
            threadPool,
            new NetworkService(Collections.emptyList()),
            PageCacheRecycler.NON_RECYCLING_INSTANCE,
            new NamedWriteableRegistry(Collections.emptyList()),
            new NoneCircuitBreakerService(),
            new SharedGroupFactory(settings)
        );
    }

    private TransportService newService(Settings settings, Netty4Transport transport, ClusterSettings clusterSettings) {
        return new TransportService(
            settings,
            transport,
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            boundAddress -> DiscoveryNodeUtils.create(randomAlphaOfLength(8)),
            clusterSettings,
            Set.of()
        );
    }
}
