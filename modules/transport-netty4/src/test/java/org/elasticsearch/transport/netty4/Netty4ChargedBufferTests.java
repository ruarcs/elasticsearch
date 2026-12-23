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
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.ssl.PemUtils;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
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
import org.elasticsearch.transport.TransportException;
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
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Checks how a read buffer is charged to the request breaker when the transport charges allocated buffer bytes, using the real handler,
 * decoder and aggregator on an embedded client channel, with and without TLS. The buffers come from a pooled heap allocator so they have
 * the slack a real read has.
 */
public class Netty4ChargedBufferTests extends ESTestCase {

    private ThreadPool threadPool;
    private ExecutorService transportThread;
    private HierarchyCircuitBreakerService breakerService;
    private CircuitBreaker breaker;
    private final PooledByteBufAllocator allocator = new PooledByteBufAllocator(false, 1, 0, 8192, 7);

    @Before
    public void startThreadPoolAndBreaker() {
        threadPool = new TestThreadPool(getTestName());
        transportThread = Executors.newSingleThreadExecutor(
            runnable -> new Thread(runnable, Transports.TEST_MOCK_TRANSPORT_THREAD_PREFIX + "_charged_buffer_test")
        );
        Settings settings = Settings.builder().put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false).build();
        breakerService = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
    }

    @After
    public void terminateThreadPool() {
        transportThread.shutdownNow();
        terminate(threadPool);
    }

    /**
     * Assert the breaker goes back to its starting value and the buffer is released once, only when the buffer's last reference is
     * released, whichever order the buffer, its slices and its retained slices are released in. A release after that changes nothing.
     */
    public void testChargeBalancesAfterEverySliceAndRetainedSliceIsReleased() {
        ByteBuf buffer = pooledBufferWithSlack();
        // An extra reference on the buffer, so a release by the charged wrapper shows as a count instead of freeing it.
        buffer.retain();
        long charge = allocatedSize(buffer);
        ReleasableBytesReference read = Netty4Utils.toReleasableBytesReference(buffer, breaker);
        assertThat(breaker.getUsed(), equalTo(charge));

        List<ReleasableBytesReference> holders = new ArrayList<>();
        holders.add(read);
        for (int i = between(2, 8); i > 0; i--) {
            ReleasableBytesReference parent = randomFrom(holders);
            ReleasableBytesReference holder = randomBoolean()
                ? parent.retain()
                : parent.retainedSlice(between(0, parent.length() / 2), between(0, parent.length() / 2));
            assertThat(holder.unchargedBytes(), equalTo(0L));
            holders.add(holder);
        }
        assertThat("retaining and slicing charges nothing more", breaker.getUsed(), equalTo(charge));

        Collections.shuffle(holders, random());
        for (int i = 0; i < holders.size() - 1; i++) {
            holders.get(i).decRef();
            assertThat(breaker.getUsed(), equalTo(charge));
            assertThat(buffer.refCnt(), greaterThan(0));
        }
        holders.get(holders.size() - 1).decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat("the buffer is released once", buffer.refCnt(), equalTo(1));
        expectThrows(AssertionError.class, read::decRef);
        assertThat("a stale release returns nothing more", breaker.getUsed(), equalTo(0L));
        assertThat(buffer.refCnt(), equalTo(1));
        buffer.release();
    }

    /**
     * Assert a buffer read on a client channel is charged at writerIndex plus maxFastWritableBytes, and the charge is returned when it
     * is released, when the setting is on.
     */
    public void testClientChannelReadIsChargedAtItsAllocatedSizeWhenSettingIsOn() throws Exception {
        OneRead read = readOneBuffer(false, true);
        assertThat(read.reference.unchargedBytes(), equalTo(0L));
        assertThat(read.allocatedSize, greaterThan((long) read.reference.length()));
        assertThat(breaker.getUsed(), equalTo(read.allocatedSize));
        read.reference.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a buffer read on a server channel is not charged when the setting is on.
     */
    public void testServerChannelReadIsNotCharged() throws Exception {
        OneRead read = readOneBuffer(true, true);
        assertThat(read.reference.unchargedBytes(), equalTo((long) read.reference.length()));
        assertThat(breaker.getUsed(), equalTo(0L));
        read.reference.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a buffer read on a client channel is not charged when the setting is off.
     */
    public void testClientChannelReadIsNotChargedWhenSettingIsOff() throws Exception {
        OneRead read = readOneBuffer(false, false);
        assertThat(read.reference.unchargedBytes(), equalTo((long) read.reference.length()));
        assertThat(breaker.getUsed(), equalTo(0L));
        read.reference.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert the breaker returns to zero once a response aggregated from several network reads is closed, with and without TLS, and that,
     * while the response is held, the breaker has the allocated size of every read buffer and nothing more, so the response is not
     * counted again for arriving in them. With the setting off it has what arrived.
     */
    public void testChargeBalancesAfterResponseAggregatedFromSeveralReadsIsClosed() throws Exception {
        boolean tls = randomBoolean();
        byte[] message = serializedResponse(randomByteArrayOfLength(between(100_000, 300_000)));
        List<Integer> chunks = chunkSizes(message.length);
        Held off = tls ? readTlsAndRelease(message, false) : readPlainAndRelease(message, chunks, false);
        Held on = tls ? readTlsAndRelease(message, true) : readPlainAndRelease(message, chunks, true);
        assertThat(on.samples.size(), greaterThan(1));
        assertThat(off.chargedBytes, equalTo(0L));
        assertThat(off.heldUsed, greaterThan(0L));
        assertThat(on.heldUsed, equalTo(on.chargedBytes));
        assertThat(Collections.max(on.samples), lessThanOrEqualTo(on.chargedBytes));
    }

    /**
     * Assert the breaker returns to zero when the channel closes with a response only partly read.
     */
    public void testChargeBalancesWhenChannelClosesMidMessage() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(100_000, 300_000)));
        Client client = newClient(false, true);
        client.feedPlain(message, 0, between(message.length / 10, message.length - 1), chunkSizes(message.length));
        assertThat("buffers read so far are charged", breaker.getUsed(), greaterThan(0L));
        assertThat(client.messages.size(), equalTo(0));
        client.close();
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
    }

    /**
     * Assert a response still held after its channel is closed keeps its buffers charged until it is released.
     */
    public void testHeldResponseStaysChargedAfterChannelCloses() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(50_000, 100_000)));
        Client client = newClient(false, true);
        client.feedPlain(message, 0, message.length, chunkSizes(message.length));
        assertThat(client.messages.size(), equalTo(1));
        long heldWithMessage = breaker.getUsed();
        client.closeChannelOnly();
        assertThat("channel closed, message not released", breaker.getUsed(), equalTo(heldWithMessage));
        assertThat(heldWithMessage, equalTo(client.chargedBytes));

        client.messages.forEach(InboundMessage::close);
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
    }

    /**
     * Assert a holder of a source charges exactly the bytes that lie in fragments read with the setting off, and the breaker returns to
     * zero after release, when the setting flips between the reads of one response.
     */
    public void testHolderChargesOnlyTheSourceBytesReadWhileTheSettingWasOffWhenSettingFlipsMidMessage() throws Exception {
        boolean tls = randomBoolean();
        boolean firstCharged = randomBoolean();
        byte[] message = serializedResponse(randomByteArrayOfLength(between(100_000, 300_000)));
        List<Integer> chunks = chunkSizes(message.length);
        // The first two reads take opposite values so the response is always mixed, the rest are random.
        IntPredicate chargeRead = read -> read == 0 ? firstCharged : read == 1 ? firstCharged == false : randomBoolean();

        Client client = newClient(tls, firstCharged);
        if (tls) {
            client.feedTls(message, chargeRead);
        } else {
            client.feedPlain(message, 0, message.length, chunks, chargeRead);
        }
        assertThat(client.messages.size(), equalTo(1));
        ReleasableBytesReference source = onTransportThread(
            () -> client.messages.get(0).openOrGetStreamInput().readReleasableBytesReference()
        );
        int sourceStart = message.length - source.length();
        // The headers are read before the handler is asked to reserve anything, so only what follows them is reserved
        int contentStart = message.length - client.messages.get(0).getContentLength();
        long expectedChargedReads = 0;
        long unchargedReadBytes = 0;
        long expectedUnchargedSource = 0;
        int fragmentStart = 0;
        for (int i = 0; i < client.fragmentLengths.size(); i++) {
            int fragmentEnd = fragmentStart + client.fragmentLengths.get(i);
            if (client.fragmentCharged.get(i)) {
                expectedChargedReads += client.allocatedPerRead.get(i);
            } else {
                unchargedReadBytes += Math.max(0, fragmentEnd - Math.max(fragmentStart, contentStart));
                expectedUnchargedSource += Math.max(0, fragmentEnd - Math.max(fragmentStart, sourceStart));
            }
            fragmentStart = fragmentEnd;
        }
        assertThat(fragmentStart, equalTo(message.length));
        assertThat(client.fragmentCharged, hasItem(true));
        assertThat(client.fragmentCharged, hasItem(false));

        // The response handler reserved only the fragments that were not read into charged buffers
        long readCharges = expectedChargedReads;
        assertThat(breaker.getUsed(), equalTo(expectedChargedReads + unchargedReadBytes));
        assertThat(source.unchargedBytes(), equalTo(expectedUnchargedSource));
        breaker.addEstimateBytesAndMaybeBreak(source.unchargedBytes(), "test holder");
        assertThat(breaker.getUsed(), equalTo(expectedChargedReads + unchargedReadBytes + expectedUnchargedSource));

        breaker.addWithoutBreaking(-source.unchargedBytes());
        client.close();
        assertThat("the held source keeps the reads charged", breaker.getUsed(), equalTo(readCharges));
        source.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
    }

    /**
     * Assert a source read from a response whose header arrived split across two network reads is charged to no holder, because every
     * buffer the response was read from is charged.
     */
    public void testSourceHasNoUnchargedBytesWhenHeaderArrivesSplitAcrossReads() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(40_000, 100_000)));
        Client client = newClient(false, true);
        List<Integer> chunks = new ArrayList<>();
        chunks.add(between(1, 5));
        chunks.addAll(chunkSizes(message.length));
        client.feedPlain(message, 0, message.length, chunks);
        assertThat(client.messages.size(), equalTo(1));
        ReleasableBytesReference source = onTransportThread(
            () -> client.messages.get(0).openOrGetStreamInput().readReleasableBytesReference()
        );
        try {
            assertThat(source.unchargedBytes(), equalTo(0L));
        } finally {
            source.decRef();
            client.close();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private ByteBuf pooledBufferWithSlack() {
        int capacity = 20480;
        ByteBuf buffer = allocator.heapBuffer(capacity);
        buffer.writeBytes(randomByteArrayOfLength(between(capacity / 2 + 1, capacity - 1)));
        return buffer;
    }

    private static long allocatedSize(ByteBuf buffer) {
        return (long) buffer.writerIndex() + buffer.maxFastWritableBytes();
    }

    /**
     * Splits a message of {@code length} bytes into the sizes of the network reads that carry it, with at least two reads.
     */
    private static List<Integer> chunkSizes(int length) {
        List<Integer> sizes = new ArrayList<>();
        int total = 0;
        while (total < length) {
            int size = between(1500, 30_000);
            sizes.add(size);
            total += size;
        }
        return sizes;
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
            breakerService,
            new SharedGroupFactory(settings)
        );
        transport.setChargeAllocatedBufferBytes(chargeAllocatedBufferBytes);
        return transport;
    }

    private <T> T onTransportThread(Callable<T> action) {
        return safeGet(transportThread.submit(action));
    }

    private void onTransportThread(CheckedRunnable<Exception> action) {
        safeGet(transportThread.submit(() -> {
            action.run();
            return null;
        }));
    }

    private record OneRead(ReleasableBytesReference reference, long allocatedSize) {}

    /**
     * Pushes one pooled buffer with spare capacity through the real handler, with a pipeline that only keeps what it is handed.
     */
    private OneRead readOneBuffer(boolean serverChannel, boolean charge) {
        Netty4Transport transport = newTransport(charge);
        AtomicReference<ReleasableBytesReference> received = new AtomicReference<>();
        ByteBuf buffer = pooledBufferWithSlack();
        long allocatedSize = allocatedSize(buffer);
        onTransportThread(() -> {
            EmbeddedChannel channel = new EmbeddedChannel(
                new Netty4MessageInboundHandler(transport, new CapturingInboundPipeline(received), new ThreadWatchdog.ActivityTracker())
            );
            channel.attr(Netty4Transport.CHANNEL_KEY)
                .set(new Netty4TcpChannel(channel, serverChannel, "default", false, channel.newSucceededFuture()));
            channel.writeInbound(buffer);
        });
        assertNotNull(received.get());
        return new OneRead(received.get(), allocatedSize);
    }

    private record Held(long heldUsed, long chargedBytes, List<Long> samples) {}

    /**
     * Reads the whole message over a plain channel in the given reads, records what the breaker holds once the response is held, and then
     * closes everything and checks the breaker is back at zero.
     */
    private Held readPlainAndRelease(byte[] message, List<Integer> chunks, boolean charge) throws Exception {
        Client client = newClient(false, charge);
        client.feedPlain(message, 0, message.length, chunks);
        return finishHeld(client);
    }

    private Held readTlsAndRelease(byte[] message, boolean charge) throws Exception {
        Client client = newClient(true, charge);
        client.feedTls(message);
        return finishHeld(client);
    }

    private Held finishHeld(Client client) {
        assertThat(client.messages.size(), equalTo(1));
        long heldUsed = breaker.getUsed();
        long charged = client.chargedBytes;
        List<Long> samples = new ArrayList<>(client.samples);
        client.close();
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
        return new Held(heldUsed, charged, samples);
    }

    private Client newClient(boolean tls, boolean charge) throws Exception {
        assumeFalse("the TLS client uses InsecureTrustManagerFactory, which is not FIPS compliant", tls && inFipsJvm());
        return onTransportThread(() -> new Client(tls, charge));
    }

    /**
     * A client channel with the same handlers as {@code Netty4Transport} after the TLS handler, over an embedded channel, and what it
     * has read so far. The response handler reserves each arriving fragment on the request breaker as the search handlers do.
     */
    private final class Client {
        private final Netty4Transport transport;
        private final EmbeddedChannel channel;
        private final EmbeddedChannel peer;
        private final List<InboundMessage> messages = new ArrayList<>();
        private final List<ByteBuf> buffersReadByHandler = new ArrayList<>();
        private final List<Long> samples = new ArrayList<>();
        private final List<Long> allocatedPerRead = new ArrayList<>();
        private final List<Integer> fragmentLengths = new ArrayList<>();
        private final List<Boolean> fragmentCharged = new ArrayList<>();
        private boolean charging;
        private long chargedBytes;

        Client(boolean tls, boolean charge) throws Exception {
            this.charging = charge;
            this.transport = newTransport(charge);
            BytesRefRecycler recycler = BytesRefRecycler.NON_RECYCLING_INSTANCE;
            InboundPipeline pipeline = new InboundPipeline(
                new StatsTracker(),
                threadPool.relativeTimeInMillisSupplier(),
                new InboundDecoder(recycler),
                new InboundAggregator(() -> breaker, action -> null, requestId -> new ReservingResponseHandler(), true),
                (tcpChannel, message) -> messages.add(message)
            );
            channel = new EmbeddedChannel();
            channel.config().setAllocator(allocator);
            channel.attr(Netty4Transport.CHANNEL_KEY)
                .set(new Netty4TcpChannel(channel, false, "default", false, channel.newSucceededFuture()));
            if (tls) {
                Path certificatePath = getDataPath("testnode.crt");
                Path keyPath = getDataPath("testnode.pem");
                PrivateKey key = PemUtils.readPrivateKey(keyPath, () -> null);
                X509Certificate[] certificates = PemUtils.readCertificates(List.of(certificatePath)).toArray(new X509Certificate[0]);
                SslContext serverContext = SslContextBuilder.forServer(key, certificates).build();
                SslContext clientContext = SslContextBuilder.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE).build();
                channel.pipeline().addLast(serverContext.newHandler(channel.alloc()));
                peer = new EmbeddedChannel(clientContext.newHandler(ByteBufAllocator.DEFAULT));
            } else {
                peer = null;
            }
            channel.pipeline().addLast(NettyByteBufSizer.INSTANCE);
            channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(ChannelHandlerContext ctx, Object msg) {
                    ByteBuf buffer = (ByteBuf) msg;
                    buffersReadByHandler.add(buffer);
                    allocatedPerRead.add(allocatedSize(buffer));
                    fragmentLengths.add(buffer.readableBytes());
                    fragmentCharged.add(charging);
                    if (charging) {
                        chargedBytes += allocatedSize(buffer);
                    }
                    ctx.fireChannelRead(msg);
                }
            });
            channel.pipeline().addLast(new Netty4MessageInboundHandler(transport, pipeline, new ThreadWatchdog.ActivityTracker()));
            if (tls) {
                completeHandshake();
            }
        }

        void feedPlain(byte[] bytes, int from, int to, List<Integer> chunks) {
            feedPlain(bytes, from, to, chunks, read -> charging);
        }

        /**
         * Feeds the bytes in the given reads, setting the transport's setting to {@code chargeRead} for each read before it arrives.
         */
        void feedPlain(byte[] bytes, int from, int to, List<Integer> chunks, IntPredicate chargeRead) {
            onTransportThread(() -> {
                int offset = from;
                int chunkIndex = 0;
                int read = 0;
                while (offset < to) {
                    setCharging(chargeRead.test(read++));
                    int size = Math.min(chunks.get(chunkIndex++ % chunks.size()), to - offset);
                    ByteBuf buffer = allocator.heapBuffer(Math.max(64 * 1024, size));
                    buffer.writeBytes(bytes, offset, size);
                    channel.writeInbound(buffer);
                    offset += size;
                    samples.add(breaker.getUsed());
                }
            });
        }

        void feedTls(byte[] bytes) {
            feedTls(bytes, read -> charging);
        }

        /**
         * Feeds the bytes as TLS records, setting the transport's setting to {@code chargeRead} for each record before it arrives.
         */
        void feedTls(byte[] bytes, IntPredicate chargeRead) {
            onTransportThread(() -> {
                peer.writeOutbound(Unpooled.wrappedBuffer(bytes));
                peer.flushOutbound();
                ByteBuf record;
                int read = 0;
                while ((record = peer.readOutbound()) != null) {
                    setCharging(chargeRead.test(read++));
                    channel.writeInbound(record);
                    samples.add(breaker.getUsed());
                }
            });
        }

        private void setCharging(boolean charge) {
            charging = charge;
            transport.setChargeAllocatedBufferBytes(charge);
        }

        void closeChannelOnly() {
            onTransportThread(() -> {
                channel.finishAndReleaseAll();
                if (peer != null) {
                    peer.finishAndReleaseAll();
                }
            });
        }

        void close() {
            onTransportThread(() -> messages.forEach(InboundMessage::close));
            closeChannelOnly();
        }

        void assertBuffersFreed() {
            for (ByteBuf buffer : buffersReadByHandler) {
                assertThat(buffer.refCnt(), equalTo(0));
            }
        }

        private void completeHandshake() {
            SslHandler peerHandler = peer.pipeline().get(SslHandler.class);
            SslHandler handler = channel.pipeline().get(SslHandler.class);
            for (int round = 0; round < 20
                && (peerHandler.handshakeFuture().isDone() && handler.handshakeFuture().isDone()) == false; round++) {
                peer.runPendingTasks();
                deliver(peer, channel);
                channel.runPendingTasks();
                deliver(channel, peer);
            }
            assertTrue(peerHandler.handshakeFuture().isSuccess());
            assertTrue(handler.handshakeFuture().isSuccess());
        }

        private void deliver(EmbeddedChannel from, EmbeddedChannel to) {
            ByteBuf outbound;
            while ((outbound = from.readOutbound()) != null) {
                to.writeInbound(outbound);
            }
        }
    }

    /**
     * Reserves the part of every arriving fragment that is not in a charged buffer on the request breaker, as the handlers of search
     * responses do.
     */
    private final class ReservingResponseHandler extends TransportResponseHandler.Empty {
        @Override
        public Releasable reserveResponseBytes(int bytes) {
            return reserveResponseBytes(bytes, bytes);
        }

        @Override
        public Releasable reserveResponseBytes(int arrivedBytes, int unchargedBytes) {
            breaker.addEstimateBytesAndMaybeBreak(unchargedBytes, "test");
            return () -> breaker.addWithoutBreaking(-unchargedBytes);
        }

        @Override
        public void handleResponse() {}

        @Override
        public Executor executor() {
            return TransportResponseHandler.TRANSPORT_WORKER;
        }

        @Override
        public void handleException(TransportException exp) {}
    }

    private byte[] serializedResponse(byte[] source) throws Exception {
        BytesRefRecycler recycler = BytesRefRecycler.NON_RECYCLING_INSTANCE;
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
            return BytesReference.toBytes(message);
        }
    }

    /**
     * An {@link InboundPipeline} that keeps the bytes it is handed. The real one needs a decoder, which the choice of how the handler
     * wraps the buffer doesn't depend on.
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
