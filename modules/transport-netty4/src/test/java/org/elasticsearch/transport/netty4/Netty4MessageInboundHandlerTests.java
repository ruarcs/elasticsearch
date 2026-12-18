/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport.netty4;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.InboundPipeline;
import org.elasticsearch.transport.TcpChannel;
import org.elasticsearch.transport.Transports;
import org.junit.After;
import org.junit.Before;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class Netty4MessageInboundHandlerTests extends ESTestCase {

    private ThreadPool threadPool;

    @Before
    public void startThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    /**
     * Assert a buffer with spare capacity reaches the pipeline with an allocated size above its length when the transport charges
     * allocated bytes.
     */
    public void testBufferReachesThePipelineAtItsAllocatedSizeWhenTransportChargesAllocatedBytes() throws Exception {
        ReleasableBytesReference received = readOneBuffer(true);
        try {
            assertThat(ReleasableBytesReference.allocatedBytes(received), greaterThan((long) received.length()));
        } finally {
            received.decRef();
        }
    }

    public void testBufferReachesThePipelineAtItsLengthWhenTransportDoesNotChargeAllocatedBytes() throws Exception {
        ReleasableBytesReference received = readOneBuffer(false);
        try {
            assertThat(ReleasableBytesReference.allocatedBytes(received), equalTo((long) received.length()));
        } finally {
            received.decRef();
        }
    }

    /**
     * Pushes a pooled buffer with spare capacity through the real handler on a transport thread and returns what the pipeline got.
     */
    private ReleasableBytesReference readOneBuffer(boolean transportChargesAllocatedBytes) throws Exception {
        Settings settings = Settings.EMPTY;
        Netty4Transport transport = new Netty4Transport(
            settings,
            TransportVersion.current(),
            threadPool,
            new NetworkService(Collections.emptyList()),
            PageCacheRecycler.NON_RECYCLING_INSTANCE,
            new NamedWriteableRegistry(Collections.emptyList()),
            new NoneCircuitBreakerService(),
            new SharedGroupFactory(settings)
        );
        transport.setChargeAllocatedBufferBytes(transportChargesAllocatedBytes);
        AtomicReference<ReleasableBytesReference> received = new AtomicReference<>();
        int capacity = 20480;
        ByteBuf buffer = PooledByteBufAllocator.DEFAULT.heapBuffer(capacity);
        buffer.writeBytes(randomByteArrayOfLength(between(capacity / 2 + 1, capacity - 1)));

        // The handler asserts it runs on a transport thread, and its activity tracker must be created on the thread that uses it
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread transportThread = new Thread(() -> {
            try {
                EmbeddedChannel channel = new EmbeddedChannel(
                    new Netty4MessageInboundHandler(transport, new CapturingInboundPipeline(received), new ThreadWatchdog.ActivityTracker())
                );
                channel.writeInbound(buffer);
            } catch (Throwable t) {
                failure.set(t);
            }
        }, Transports.TEST_MOCK_TRANSPORT_THREAD_PREFIX + "_handler_test");
        transportThread.start();
        transportThread.join();
        assertNull(failure.get());
        assertNotNull(received.get());
        return received.get();
    }

    /**
     * An {@link InboundPipeline} that keeps the bytes it is handed. The real one needs a connected channel and a full decoder, which
     * the handler's choice of how to wrap the buffer doesn't depend on.
     */
    private static class CapturingInboundPipeline extends InboundPipeline {
        private final AtomicReference<ReleasableBytesReference> received;

        CapturingInboundPipeline(AtomicReference<ReleasableBytesReference> received) {
            super(null, null, null, null, null);
            this.received = received;
        }

        @Override
        public void handleBytes(TcpChannel channel, ReleasableBytesReference reference) {
            received.set(reference);
        }
    }
}
