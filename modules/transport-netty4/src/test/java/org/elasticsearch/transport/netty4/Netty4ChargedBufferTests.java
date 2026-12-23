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
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.BytesReferences;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Checks how a read buffer is charged to the request breaker when the transport charges allocated buffer bytes, using the real handler,
 * decoder and aggregator on an embedded client channel. The buffers come from a pooled heap allocator so they have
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
            assertThat(BytesReferences.unchargedBytes(holder), equalTo(0L));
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
        assertThat(BytesReferences.unchargedBytes(read.reference), equalTo(0L));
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
        assertThat(BytesReferences.unchargedBytes(read.reference), equalTo((long) read.reference.length()));
        assertThat(breaker.getUsed(), equalTo(0L));
        read.reference.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a buffer read on a client channel is not charged when the setting is off.
     */
    public void testClientChannelReadIsNotChargedWhenSettingIsOff() throws Exception {
        OneRead read = readOneBuffer(false, false);
        assertThat(BytesReferences.unchargedBytes(read.reference), equalTo((long) read.reference.length()));
        assertThat(breaker.getUsed(), equalTo(0L));
        read.reference.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert the breaker returns to zero when the channel closes with a response only partly read.
     */
    public void testChargeBalancesWhenChannelClosesMidMessage() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(100_000, 300_000)));
        Client client = newClient(true);
        client.feedPlain(message, 0, between(message.length / 10, message.length - 1), chunkSizes(message.length));
        assertThat("buffers read so far are charged", breaker.getUsed(), greaterThan(0L));
        assertThat(client.messages.size(), equalTo(0));
        client.close();
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
    }

    /**
     * Assert a response still held after its channel is closed keeps its buffers charged, on top of what arrived, until it is released.
     */
    public void testHeldResponseStaysChargedAfterChannelCloses() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(50_000, 100_000)));
        List<Integer> chunks = chunkSizes(message.length);
        long offHeld = readPlainAndRelease(message, chunks, false).heldUsed;
        Client client = newClient(true);
        client.feedPlain(message, 0, message.length, chunks);
        assertThat(client.messages.size(), equalTo(1));
        long heldWithMessage = breaker.getUsed();
        client.closeChannelOnly();
        assertThat("channel closed, message not released", breaker.getUsed(), equalTo(heldWithMessage));
        assertThat(heldWithMessage, equalTo(client.chargedBytes + offHeld));

        client.messages.forEach(InboundMessage::close);
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
    }

    /**
     * Assert a source read from a response whose header arrived split across two network reads is charged to no holder, because every
     * buffer the response was read from is charged.
     */
    public void testSourceHasNoUnchargedBytesWhenHeaderArrivesSplitAcrossReads() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(40_000, 100_000)));
        Client client = newClient(true);
        List<Integer> chunks = new ArrayList<>();
        chunks.add(between(1, 5));
        chunks.addAll(chunkSizes(message.length));
        client.feedPlain(message, 0, message.length, chunks);
        assertThat(client.messages.size(), equalTo(1));
        ReleasableBytesReference source = onTransportThread(
            () -> client.messages.get(0).openOrGetStreamInput().readReleasableBytesReference()
        );
        try {
            assertThat(BytesReferences.unchargedBytes(source), equalTo(0L));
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

    private record Held(long heldUsed) {}

    /**
     * Reads the whole message over a plain channel in the given reads, records what the breaker holds once the response is held, and then
     * closes everything and checks the breaker is back at zero.
     */
    private Held readPlainAndRelease(byte[] message, List<Integer> chunks, boolean charge) throws Exception {
        Client client = newClient(charge);
        client.feedPlain(message, 0, message.length, chunks);
        return finishHeld(client);
    }

    private Held finishHeld(Client client) {
        assertThat(client.messages.size(), equalTo(1));
        long heldUsed = breaker.getUsed();
        client.close();
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
        return new Held(heldUsed);
    }

    private Client newClient(boolean charge) {
        return onTransportThread(() -> new Client(charge));
    }

    /**
     * A client channel with the same handlers as {@code Netty4Transport} after the TLS handler, over an embedded channel, and what it
     * has read so far. The response handler reserves each arriving fragment on the request breaker as the search handlers do.
     */
    private final class Client {
        private final Netty4Transport transport;
        private final EmbeddedChannel channel;
        private final List<InboundMessage> messages = new ArrayList<>();
        private final List<ByteBuf> buffersReadByHandler = new ArrayList<>();
        private final boolean charging;
        private long chargedBytes;

        Client(boolean charge) {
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
            channel.pipeline().addLast(NettyByteBufSizer.INSTANCE);
            channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(ChannelHandlerContext ctx, Object msg) {
                    ByteBuf buffer = (ByteBuf) msg;
                    buffersReadByHandler.add(buffer);
                    if (charging) {
                        chargedBytes += allocatedSize(buffer);
                    }
                    ctx.fireChannelRead(msg);
                }
            });
            channel.pipeline().addLast(new Netty4MessageInboundHandler(transport, pipeline, new ThreadWatchdog.ActivityTracker()));
        }

        void feedPlain(byte[] bytes, int from, int to, List<Integer> chunks) {
            onTransportThread(() -> {
                int offset = from;
                int chunkIndex = 0;
                while (offset < to) {
                    int size = Math.min(chunks.get(chunkIndex++ % chunks.size()), to - offset);
                    ByteBuf buffer = allocator.heapBuffer(Math.max(64 * 1024, size));
                    buffer.writeBytes(bytes, offset, size);
                    channel.writeInbound(buffer);
                    offset += size;
                }
            });
        }

        void closeChannelOnly() {
            onTransportThread(() -> { channel.finishAndReleaseAll(); });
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
    }

    /**
     * Reserves every arriving fragment on the request breaker, as the handlers of search responses do.
     */
    private final class ReservingResponseHandler extends TransportResponseHandler.Empty {
        @Override
        public Releasable reserveResponseBytes(int bytes) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, "test");
            return () -> breaker.addWithoutBreaking(-bytes);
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
