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
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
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

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Checks how a read buffer is charged to the request breaker when the transport charges allocated buffer bytes, using the real handler,
 * decoder and aggregator on an embedded client channel, with and without TLS. The buffers come from a pooled heap allocator so they have
 * the slack a real read has.
 */
public class Netty4ChargedBufferTests extends ESTestCase {

    private static final Logger logger = LogManager.getLogger(Netty4ChargedBufferTests.class);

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
            assertTrue(ReleasableBytesReference.isBufferCharged(holder));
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
     * Assert the charge is returned exactly once when the last reference is released on a thread other than the one that read the buffer.
     */
    public void testChargeIsReturnedOnceWhenLastReferenceIsReleasedOnAnotherThread() throws Exception {
        ByteBuf buffer = pooledBufferWithSlack();
        long charge = allocatedSize(buffer);
        ReleasableBytesReference read = Netty4Utils.toReleasableBytesReference(buffer, breaker);
        ReleasableBytesReference first = read.retainedSlice(0, read.length() / 2);
        ReleasableBytesReference last = read.retainedSlice(read.length() / 2, read.length() / 2);
        read.decRef();
        first.decRef();
        assertThat(breaker.getUsed(), equalTo(charge));

        Thread releaser = new Thread(last::decRef);
        releaser.start();
        releaser.join();
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(buffer.refCnt(), equalTo(0));
    }

    /**
     * Assert a buffer read on a client channel is charged at writerIndex plus maxFastWritableBytes, and the charge is returned when it
     * is released, when the setting is on.
     */
    public void testClientChannelReadIsChargedAtItsAllocatedSizeWhenSettingIsOn() throws Exception {
        OneRead read = readOneBuffer(false, true);
        assertTrue(ReleasableBytesReference.isBufferCharged(read.reference));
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
        assertFalse(ReleasableBytesReference.isBufferCharged(read.reference));
        assertThat(breaker.getUsed(), equalTo(0L));
        read.reference.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert a buffer read on a client channel is not charged when the setting is off.
     */
    public void testClientChannelReadIsNotChargedWhenSettingIsOff() throws Exception {
        OneRead read = readOneBuffer(false, false);
        assertFalse(ReleasableBytesReference.isBufferCharged(read.reference));
        assertThat(breaker.getUsed(), equalTo(0L));
        read.reference.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert the breaker returns to zero once a response aggregated from several network reads is closed, and that what it held while
     * the message was held is the per-fragment reservation plus the allocated size of every read buffer.
     */
    public void testChargeBalancesAfterResponseAggregatedFromSeveralReadsIsClosed() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(100_000, 300_000)));
        List<Integer> chunks = chunkSizes(message.length);
        Held off = readPlainAndRelease(message, chunks, false);
        Held on = readPlainAndRelease(message, chunks, true);
        assertThat(chunks.size(), greaterThan(1));
        assertThat(off.chargedBytes, equalTo(0L));
        assertThat(on.heldUsed - off.heldUsed, equalTo(on.chargedBytes));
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
     * Assert the breaker is back at zero after a response is read with and without TLS and with and without the setting, and log what it
     * held on the way in lines starting with {@code B:}.
     */
    public void testMeasuresRequestBreakerWhileAResponseArrivesAndIsHeld() throws Exception {
        byte[] source = randomByteArrayOfLength(between(8, 12) * 16 * 1024);
        byte[] message = serializedResponse(source);
        List<Integer> chunks = chunkSizes(message.length);
        for (boolean tls : new boolean[] { false, true }) {
            Held off = tls ? readTlsAndRelease(message, false) : readPlainAndRelease(message, chunks, false);
            Held on = tls ? readTlsAndRelease(message, true) : readPlainAndRelease(message, chunks, true);
            logger.info(
                "B: tls=[{}] sourceBytes=[{}] wireBytes=[{}] reads=[{}] off.arrivingSamples={} off.held=[{}] "
                    + "on.arrivingSamples={} on.held=[{}] bufferCharge=[{}] held/wire=[{}] off.held/wire=[{}]",
                tls,
                source.length,
                message.length,
                on.samples.size(),
                off.samples,
                off.heldUsed,
                on.samples,
                on.heldUsed,
                on.chargedBytes,
                (double) on.heldUsed / message.length,
                (double) off.heldUsed / message.length
            );
        }
    }

    /**
     * Assert a buffer that is never released keeps its allocated size on the breaker after the channel is closed, until it is released.
     */
    public void testBufferThatIsNeverReleasedStaysCharged() throws Exception {
        ByteBuf droppedBuffer = pooledBufferWithSlack();
        long droppedCharge = allocatedSize(droppedBuffer);
        ReleasableBytesReference dropped = Netty4Utils.toReleasableBytesReference(droppedBuffer, breaker);
        assertThat(breaker.getUsed(), equalTo(droppedCharge));

        byte[] message = serializedResponse(randomByteArrayOfLength(between(50_000, 100_000)));
        Client client = newClient(false, true);
        client.feedPlain(message, 0, message.length, chunkSizes(message.length));
        assertThat(client.messages.size(), equalTo(1));
        long heldWithMessage = breaker.getUsed() - droppedCharge;
        client.closeChannelOnly();
        assertThat("channel closed, message not released", breaker.getUsed() - droppedCharge, equalTo(heldWithMessage));
        assertThat(heldWithMessage, greaterThan(client.chargedBytes));

        client.messages.forEach(InboundMessage::close);
        assertThat(breaker.getUsed(), equalTo(droppedCharge));
        dropped.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Assert every read of a response stays charged and the breaker returns to zero when the setting is turned off while the response is
     * being read.
     */
    public void testWholeResponseStaysChargedWhenSettingIsTurnedOffMidMessage() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(100_000, 300_000)));
        List<Integer> cuts = cutsOf(message.length);
        assertLatched(message, cuts, true, between(1, cuts.size() - 1), message.length);
    }

    /**
     * Assert no read of a response is charged and the breaker returns to zero when the setting is turned on while the response is being
     * read.
     */
    public void testWholeResponseStaysUnchargedWhenSettingIsTurnedOnMidMessage() throws Exception {
        byte[] message = serializedResponse(randomByteArrayOfLength(between(100_000, 300_000)));
        List<Integer> cuts = cutsOf(message.length);
        assertLatched(message, cuts, false, between(1, cuts.size() - 1), message.length);
    }

    /**
     * Assert a response read after the setting flipped, with the read boundary at the end of the previous response, takes the new value
     * while the earlier response keeps the old one.
     */
    public void testSettingFlipTakesEffectBetweenTwoMessages() throws Exception {
        byte[] first = serializedResponse(randomByteArrayOfLength(between(30_000, 60_000)));
        byte[] second = serializedResponse(randomByteArrayOfLength(between(30_000, 60_000)));
        byte[] stream = concat(first, second);
        List<Integer> cuts = cutsOf(first.length, stream.length);
        int flipBeforeRead = cuts.indexOf(first.length) + 1;
        assertLatched(stream, cuts, randomBoolean(), flipBeforeRead, first.length);
    }

    /**
     * Assert a response that starts inside a buffer read while the previous response was incomplete inherits that buffer's value, and
     * the response after it takes the new one, when the setting flips before that buffer.
     */
    public void testResponseStartingInsideABufferInheritsItsValue() throws Exception {
        byte[] first = serializedResponse(randomByteArrayOfLength(between(30_000, 60_000)));
        byte[] second = serializedResponse(randomByteArrayOfLength(between(30_000, 60_000)));
        byte[] third = serializedResponse(randomByteArrayOfLength(between(30_000, 60_000)));
        byte[] stream = concat(first, second, third);
        int secondEnd = first.length + second.length;
        List<Integer> cuts = List.of(between(1, first.length - 1), first.length + between(1, 1000), secondEnd, stream.length);
        int flipBeforeRead = 1;
        assertLatched(stream, cuts, randomBoolean(), flipBeforeRead, secondEnd);
    }

    /**
     * Assert a source read from a response whose header arrived split across two network reads is still marked as sitting in a charged
     * buffer, since every buffer the response was read from is charged.
     */
    public void testSourceIsBufferChargedWhenHeaderArrivesSplitAcrossReads() throws Exception {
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
            assertTrue(ReleasableBytesReference.isBufferCharged(source));
        } finally {
            source.decRef();
            client.close();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private static byte[] concat(byte[]... parts) {
        int length = 0;
        for (byte[] part : parts) {
            length += part.length;
        }
        byte[] all = new byte[length];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, all, offset, part.length);
            offset += part.length;
        }
        return all;
    }

    /**
     * Read boundaries, as the end offset of each read, that cut a stream of {@code length} bytes at random points.
     */
    private static List<Integer> cutsOf(int length) {
        List<Integer> cuts = new ArrayList<>();
        int total = 0;
        while (true) {
            total += between(1500, 30_000);
            if (total >= length) {
                break;
            }
            cuts.add(total);
        }
        cuts.add(length);
        return cuts;
    }

    /**
     * Read boundaries made of the given offsets, in order, with a few random ones between them.
     */
    private static List<Integer> cutsOf(Integer... offsets) {
        List<Integer> cuts = new ArrayList<>();
        int previous = 0;
        for (int offset : offsets) {
            for (int i = between(1, 3); i > 0 && offset - previous > 2; i--) {
                int cut = between(previous + 1, offset - 1);
                if (cuts.contains(cut) == false) {
                    cuts.add(cut);
                }
            }
            cuts.add(offset);
            previous = offset;
        }
        Collections.sort(cuts);
        return cuts;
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
     * Reads {@code stream} in the reads ending at {@code cuts}, with the setting at {@code initial} and flipped to the opposite just
     * before read {@code flipBeforeRead}, and asserts that what the breaker holds is what the same reads hold with the setting off, plus
     * the allocated size of the reads that began before {@code freshAt} if {@code initial} is true, or of those from it on if not.
     */
    private void assertLatched(byte[] stream, List<Integer> cuts, boolean initial, int flipBeforeRead, int freshAt) throws Exception {
        long offHeld = readCutsAndRelease(stream, cuts, false, -1).heldUsed;
        Latched latched = readCutsAndRelease(stream, cuts, initial, flipBeforeRead);
        long expectedCharge = 0;
        int start = 0;
        for (int i = 0; i < cuts.size(); i++) {
            boolean charged = start < freshAt ? initial : initial == false;
            if (charged) {
                expectedCharge += latched.allocated.get(i);
            }
            start = cuts.get(i);
        }
        assertThat(latched.heldUsed - offHeld, equalTo(expectedCharge));
    }

    private record Latched(long heldUsed, List<Long> allocated) {}

    private Latched readCutsAndRelease(byte[] stream, List<Integer> cuts, boolean initial, int flipBeforeRead) throws Exception {
        Client client = newClient(false, initial);
        int start = 0;
        for (int i = 0; i < cuts.size(); i++) {
            if (i == flipBeforeRead) {
                client.setCharging(initial == false);
            }
            client.feedPlain(stream, start, cuts.get(i), List.of(cuts.get(i) - start));
            start = cuts.get(i);
        }
        long heldUsed = breaker.getUsed();
        List<Long> allocated = new ArrayList<>(client.allocatedPerRead);
        client.close();
        assertThat(breaker.getUsed(), equalTo(0L));
        client.assertBuffersFreed();
        return new Latched(heldUsed, allocated);
    }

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

        void setCharging(boolean charge) {
            onTransportThread(() -> {
                charging = charge;
                transport.setChargeAllocatedBufferBytes(charge);
            });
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
                    samples.add(breaker.getUsed());
                }
            });
        }

        void feedTls(byte[] bytes) {
            onTransportThread(() -> {
                peer.writeOutbound(Unpooled.wrappedBuffer(bytes));
                peer.flushOutbound();
                ByteBuf record;
                while ((record = peer.readOutbound()) != null) {
                    channel.writeInbound(record);
                    samples.add(breaker.getUsed());
                }
            });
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

        @Override
        public boolean isMidMessage() {
            return false;
        }
    }
}
