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
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.ssl.PemUtils;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.InboundAggregator;
import org.elasticsearch.transport.InboundDecoder;
import org.elasticsearch.transport.InboundMessage;
import org.elasticsearch.transport.InboundPipeline;
import org.elasticsearch.transport.OutboundHandler;
import org.elasticsearch.transport.StatsTracker;
import org.elasticsearch.transport.TcpChannel;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.Transports;
import org.junit.After;
import org.junit.Before;

import java.nio.file.Path;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Reads real TLS and plain TCP traffic through {@link Netty4MessageInboundHandler} to check that the received message carries the
 * allocated to length ratio only when the transport charges allocated buffer bytes. The testnode.crt and testnode.pem resources are
 * copies of the ones in libs/ssl-config, and their certificate expired long ago, which is harmless because the client uses
 * {@link InsecureTrustManagerFactory}.
 */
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
     * Assert a slice held from a message that arrived over TLS is charged about a quarter more than its length when the transport
     * charges allocated bytes. Each 16 KB TLS record is decrypted into a pooled buffer that the pool rounds up to a 20 KB allocation.
     */
    public void testSliceOfMessageReadOverTlsIsChargedForTheBuffersItPinsWhenTransportChargesAllocatedBytes() throws Exception {
        HeldSlice held = readSliceOverTls(true);
        try {
            assertThat(held.decryptedBuffers.size(), greaterThan(1));
            for (ByteBuf buffer : held.decryptedBuffers) {
                assertThat("the slice keeps the decrypted buffers alive", buffer.refCnt(), greaterThan(0));
            }
            double ratio = ReleasableBytesReference.allocatedBytes(held.slice) / (double) held.slice.length();
            assertThat(ratio, closeTo(1.25, 0.05));
        } finally {
            held.release();
        }
    }

    /**
     * Assert a slice held from a message that arrived over TLS is charged exactly its length when the transport does not charge
     * allocated bytes.
     */
    public void testSliceOfMessageReadOverTlsIsChargedItsLengthWhenTransportDoesNotChargeAllocatedBytes() throws Exception {
        HeldSlice held = readSliceOverTls(false);
        try {
            assertThat(ReleasableBytesReference.allocatedBytes(held.slice), equalTo((long) held.slice.length()));
        } finally {
            held.release();
        }
    }

    private Netty4Transport newTransport(boolean chargeAllocatedBufferBytes) {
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
        transport.setChargeAllocatedBufferBytes(chargeAllocatedBufferBytes);
        return transport;
    }

    /**
     * Pushes a pooled buffer with spare capacity through the real handler on a transport thread and returns what the pipeline got.
     */
    private ReleasableBytesReference readOneBuffer(boolean transportChargesAllocatedBytes) throws Exception {
        Netty4Transport transport = newTransport(transportChargesAllocatedBytes);
        AtomicReference<ReleasableBytesReference> received = new AtomicReference<>();
        int capacity = 20480;
        ByteBuf buffer = PooledByteBufAllocator.DEFAULT.heapBuffer(capacity);
        buffer.writeBytes(randomByteArrayOfLength(between(capacity / 2 + 1, capacity - 1)));

        runOnTransportThread(() -> {
            EmbeddedChannel channel = new EmbeddedChannel(
                new Netty4MessageInboundHandler(transport, new CapturingInboundPipeline(received), new ThreadWatchdog.ActivityTracker())
            );
            channel.writeInbound(buffer);
        });
        assertNotNull(received.get());
        return received.get();
    }

    /**
     * The handler asserts it runs on a transport thread, and its activity tracker must be created on the thread that uses it, so
     * everything that touches the handler runs on a thread named like one.
     */
    private static void runOnTransportThread(CheckedRunnable<Exception> action) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread transportThread = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable t) {
                failure.set(t);
            }
        }, Transports.TEST_MOCK_TRANSPORT_THREAD_PREFIX + "_handler_test");
        transportThread.start();
        transportThread.join();
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
    }

    /**
     * Sends one response made of several 16 KB TLS records from a real client {@link SslHandler} to a server channel that has the real
     * {@link SslHandler}, byte buf sizer, {@link Netty4MessageInboundHandler}, decoder and aggregator. The server allocates from a pooled
     * heap allocator as the transport does. A retained slice of the aggregated body is returned as a hit's source would be held.
     */
    private HeldSlice readSliceOverTls(boolean transportChargesAllocatedBytes) throws Exception {
        Netty4Transport transport = newTransport(transportChargesAllocatedBytes);
        AtomicReference<HeldSlice> held = new AtomicReference<>();
        runOnTransportThread(() -> {
            Path certificatePath = getDataPath("testnode.crt");
            Path keyPath = getDataPath("testnode.pem");
            PrivateKey key = PemUtils.readPrivateKey(keyPath, () -> null);
            X509Certificate[] certificates = PemUtils.readCertificates(List.of(certificatePath)).toArray(new X509Certificate[0]);
            SslContext serverContext = SslContextBuilder.forServer(key, certificates).build();
            SslContext clientContext = SslContextBuilder.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE).build();

            List<ByteBuf> decryptedBuffers = new ArrayList<>();
            List<InboundMessage> messages = new ArrayList<>();
            BytesRefRecycler recycler = BytesRefRecycler.NON_RECYCLING_INSTANCE;
            InboundPipeline inboundPipeline = new InboundPipeline(
                new StatsTracker(),
                threadPool.relativeTimeInMillisSupplier(),
                new InboundDecoder(recycler),
                new InboundAggregator(
                    () -> NoopCircuitBreaker.INSTANCE,
                    action -> null,
                    requestId -> TransportResponseHandler.empty(TransportResponseHandler.TRANSPORT_WORKER, ActionListener.noop()),
                    true
                ),
                (channel, message) -> messages.add(message)
            );
            EmbeddedChannel server = new EmbeddedChannel();
            server.config().setAllocator(new PooledByteBufAllocator(false, 1, 0, 8192, 7));
            server.attr(Netty4Transport.CHANNEL_KEY).set(new Netty4TcpChannel(server, true, "default", false, server.newSucceededFuture()));
            server.pipeline().addLast(serverContext.newHandler(server.alloc()));
            server.pipeline().addLast(new DecryptedBufferRecorder(decryptedBuffers));
            server.pipeline().addLast(NettyByteBufSizer.INSTANCE);
            server.pipeline().addLast(new Netty4MessageInboundHandler(transport, inboundPipeline, new ThreadWatchdog.ActivityTracker()));
            EmbeddedChannel client = new EmbeddedChannel(clientContext.newHandler(ByteBufAllocator.DEFAULT));
            completeHandshake(client, server);

            byte[] source = randomByteArrayOfLength(between(4, 8) * 16 * 1024);
            try (RecyclerBytesStreamOutput output = new RecyclerBytesStreamOutput(recycler)) {
                BytesReference message = OutboundHandler.serialize(
                    OutboundHandler.MessageDirection.RESPONSE,
                    "test_action",
                    randomNonNegativeLong(),
                    false,
                    TransportVersion.current(),
                    null,
                    out -> out.writeBytesReference(new BytesArray(source)),
                    threadPool.getThreadContext(),
                    output,
                    recycler
                );
                client.writeOutbound(Unpooled.wrappedBuffer(BytesReference.toBytes(message)));
            }
            client.flushOutbound();
            deliver(client, server);

            assertThat(messages.size(), equalTo(1));
            InboundMessage message = messages.get(0);
            ReleasableBytesReference slice;
            try {
                slice = message.openOrGetStreamInput().readReleasableBytesReference();
            } finally {
                message.close();
            }
            held.set(new HeldSlice(slice, decryptedBuffers, inboundPipeline, client, server));
        });
        return held.get();
    }

    private static void completeHandshake(EmbeddedChannel client, EmbeddedChannel server) {
        SslHandler clientHandler = client.pipeline().get(SslHandler.class);
        SslHandler serverHandler = server.pipeline().get(SslHandler.class);
        for (int round = 0; round < 20
            && (clientHandler.handshakeFuture().isDone() && serverHandler.handshakeFuture().isDone()) == false; round++) {
            client.runPendingTasks();
            deliver(client, server);
            server.runPendingTasks();
            deliver(server, client);
        }
        assertTrue(clientHandler.handshakeFuture().isSuccess());
        assertTrue(serverHandler.handshakeFuture().isSuccess());
    }

    private static void deliver(EmbeddedChannel from, EmbeddedChannel to) {
        ByteBuf outbound;
        while ((outbound = from.readOutbound()) != null) {
            to.writeInbound(outbound);
        }
    }

    /**
     * A slice of an aggregated message, along with the decrypted buffers it was read from so a test can check they are all freed.
     */
    private record HeldSlice(
        ReleasableBytesReference slice,
        List<ByteBuf> decryptedBuffers,
        InboundPipeline inboundPipeline,
        EmbeddedChannel client,
        EmbeddedChannel server
    ) {
        void release() {
            slice.decRef();
            inboundPipeline.close();
            client.finishAndReleaseAll();
            server.finishAndReleaseAll();
            for (ByteBuf buffer : decryptedBuffers) {
                assertThat(buffer.refCnt(), equalTo(0));
            }
        }
    }

    /**
     * Remembers every buffer {@link SslHandler} decrypts and passes it on untouched, so a test can check afterwards that each was freed.
     */
    private static class DecryptedBufferRecorder extends ChannelInboundHandlerAdapter {
        private final List<ByteBuf> buffers;

        DecryptedBufferRecorder(List<ByteBuf> buffers) {
            this.buffers = buffers;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            buffers.add((ByteBuf) msg);
            ctx.fireChannelRead(msg);
        }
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
