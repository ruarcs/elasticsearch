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
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks which hit sources read from an aggregated message are left out of a holder's own charge, when the fragments the message was
 * aggregated from are charged to the breaker, or only some of them are.
 */
public class AggregatedHitSourceChargeTests extends ESTestCase {

    /**
     * Assert no source is charged by its holder when every fragment of the message sits in a charged buffer.
     */
    public void testNoSourceIsChargedByItsHolderWhenEveryFragmentIsCharged() throws IOException {
        byte[] first = randomByteArrayOfLength(between(1, 500));
        byte[] second = randomByteArrayOfLength(between(1, 500));
        long unchargedSourceBytes = unchargedSourceBytesAfterAggregating(first, true, second, true);
        assertThat(unchargedSourceBytes, equalTo(0L));
    }

    /**
     * Assert only the source that sits in an uncharged fragment is charged by its holder when the message is aggregated from one charged
     * and one uncharged fragment, which happens when the setting changes while a message is being read.
     */
    public void testOnlySourceInTheUnchargedFragmentIsChargedByItsHolderWhenFragmentsAreMixed() throws IOException {
        byte[] first = randomByteArrayOfLength(between(1, 500));
        byte[] second = randomByteArrayOfLength(between(1, 500));
        boolean firstCharged = randomBoolean();
        long unchargedSourceBytes = unchargedSourceBytesAfterAggregating(first, firstCharged, second, firstCharged == false);
        assertThat(unchargedSourceBytes, equalTo(firstCharged ? (long) second.length : (long) first.length));
    }

    /**
     * Assert a source that is spread over several fragments is not charged by its holder when every one of those fragments is charged.
     */
    public void testSourceSpreadOverChargedFragmentsIsNotChargedByItsHolder() throws IOException {
        int fragments = between(2, 5);
        boolean[] charged = new boolean[fragments];
        Arrays.fill(charged, true);
        assertThat(unchargedSourceBytesWhenSpreadOver(between(100, 5000), charged), equalTo(0L));
    }

    /**
     * Assert only the bytes of a source that sit in uncharged fragments are charged by its holder when the source is spread over charged
     * and uncharged fragments.
     */
    public void testSourceSpreadOverMixedFragmentsIsChargedOnlyForBytesInUnchargedFragments() throws IOException {
        int fragments = between(2, 5);
        boolean[] charged = new boolean[fragments];
        for (int i = 0; i < fragments; i++) {
            charged[i] = randomBoolean();
        }
        charged[0] = true;
        charged[1] = false;
        int sourceLength = between(100, 5000);
        int[] cuts = new int[fragments + 1];
        long[] expected = new long[1];
        long actual = unchargedSourceBytesWhenSpreadOver(sourceLength, charged, cuts, expected);
        assertThat(actual, equalTo(expected[0]));
    }

    private long unchargedSourceBytesWhenSpreadOver(int sourceLength, boolean[] charged) throws IOException {
        return unchargedSourceBytesWhenSpreadOver(sourceLength, charged, new int[charged.length + 1], new long[1]);
    }

    /**
     * Writes one source of {@code sourceLength} bytes and cuts what was written into one fragment per entry of {@code charged}. Puts in
     * {@code expected} how many of the source's bytes sit in the fragments that aren't charged.
     */
    private long unchargedSourceBytesWhenSpreadOver(int sourceLength, boolean[] charged, int[] cuts, long[] expected) throws IOException {
        BytesReference body;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeBytesReference(new BytesArray(randomByteArrayOfLength(sourceLength)));
            body = out.copyBytes();
        }
        int sourceStart = body.length() - sourceLength;
        cuts[0] = 0;
        cuts[charged.length] = body.length();
        for (int i = 1; i < charged.length; i++) {
            cuts[i] = cuts[i - 1] + between(1, (body.length() - cuts[i - 1]) - (charged.length - i));
        }
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        InboundAggregator aggregator = new InboundAggregator(() -> breaker, action -> true);
        Header header = new Header(randomInt(), randomNonNegativeLong(), TransportStatus.setRequest((byte) 0), TransportVersion.current());
        header.headers = new Tuple<>(Collections.emptyMap(), Collections.emptyMap());
        header.actionName = "action_name";
        aggregator.headerReceived(header);
        for (int i = 0; i < charged.length; i++) {
            BytesReference piece = body.slice(cuts[i], cuts[i + 1] - cuts[i]);
            ReleasableBytesReference fragment = new ReleasableBytesReference(piece, AbstractRefCounted.of(() -> {}), charged[i]);
            aggregator.aggregate(fragment);
            fragment.decRef();
            if (charged[i] == false) {
                expected[0] += Math.max(0, cuts[i + 1] - Math.max(cuts[i], sourceStart));
            }
        }
        InboundMessage message = aggregator.finishAggregation();
        SearchHit hit = new SearchHit(0).sourceRef(message.openOrGetStreamInput().readReleasableBytesReference());
        try {
            return hit.unchargedSourceLength();
        } finally {
            hit.decRef();
            message.close();
            aggregator.close();
        }
    }

    /**
     * Aggregates a message of two fragments, each holding one source, and returns the length of the sources whose holders would still
     * have to charge them.
     */
    private long unchargedSourceBytesAfterAggregating(byte[] first, boolean firstCharged, byte[] second, boolean secondCharged)
        throws IOException {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        InboundAggregator aggregator = new InboundAggregator(() -> breaker, action -> true);
        Header header = new Header(randomInt(), randomNonNegativeLong(), TransportStatus.setRequest((byte) 0), TransportVersion.current());
        header.headers = new Tuple<>(Collections.emptyMap(), Collections.emptyMap());
        header.actionName = "action_name";
        aggregator.headerReceived(header);
        aggregateFragment(aggregator, first, firstCharged);
        aggregateFragment(aggregator, second, secondCharged);
        InboundMessage message = aggregator.finishAggregation();
        SearchHit firstHit = new SearchHit(0).sourceRef(message.openOrGetStreamInput().readReleasableBytesReference());
        SearchHit secondHit = new SearchHit(1).sourceRef(message.openOrGetStreamInput().readReleasableBytesReference());
        try {
            return firstHit.unchargedSourceLength() + secondHit.unchargedSourceLength();
        } finally {
            firstHit.decRef();
            secondHit.decRef();
            message.close();
            aggregator.close();
        }
    }

    private static void aggregateFragment(InboundAggregator aggregator, byte[] source, boolean charged) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeBytesReference(new BytesArray(source));
            ReleasableBytesReference fragment = new ReleasableBytesReference(out.copyBytes(), AbstractRefCounted.of(() -> {}), charged);
            aggregator.aggregate(fragment);
            fragment.decRef();
        }
    }
}
