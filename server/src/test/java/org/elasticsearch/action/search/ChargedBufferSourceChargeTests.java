/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHitRamUsageEstimator;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks that hit sources read from a buffer that is charged until it is released aren't charged again by the hit estimator or by
 * {@link SearchResponse#chargeReadResponse}.
 */
public class ChargedBufferSourceChargeTests extends ESTestCase {

    /**
     * Assert the estimate of a hit leaves out exactly its source length when the source is a slice of a charged buffer.
     */
    public void testEstimateLeavesOutSourceInChargedBuffer() {
        BytesReference source = new BytesArray(randomByteArrayOfLength(between(1, 2000)));
        SearchHit plain = new SearchHit(0, "id").sourceRef(source);
        SearchHit charged = new SearchHit(0, "id").sourceRef(chargedBuffer(source));
        try {
            assertThat(
                SearchHitRamUsageEstimator.estimate(plain) - SearchHitRamUsageEstimator.estimate(charged),
                equalTo((long) source.length())
            );
        } finally {
            plain.decRef();
            charged.decRef();
        }
    }

    /**
     * Assert a response read from a charged buffer is charged its sources once less than the same response read from an uncharged
     * buffer, since the buffer's charge already covers them.
     */
    public void testChargeReadResponseLeavesOutSourcesInChargedBuffer() throws IOException {
        int hits = between(1, 5);
        BytesReference[] sources = new BytesReference[hits];
        long sourceBytes = 0;
        for (int i = 0; i < hits; i++) {
            sources[i] = new BytesArray(randomByteArrayOfLength(between(1, 2000)));
            sourceBytes += sources[i].length();
        }
        BytesReference serialized = serialize(sources);
        long serializedBytes = serialized.length();

        long uncharged = chargeOfReadResponse(serialized, false, serializedBytes);
        long charged = chargeOfReadResponse(serialized, true, serializedBytes);
        assertThat(uncharged - charged, equalTo(sourceBytes));
    }

    private static ReleasableBytesReference chargedBuffer(BytesReference bytes) {
        return new ReleasableBytesReference(bytes, AbstractRefCounted.of(() -> {}), true);
    }

    private long chargeOfReadResponse(BytesReference serialized, boolean bufferCharged, long serializedBytes) throws IOException {
        ReleasableBytesReference buffer = bufferCharged
            ? chargedBuffer(serialized)
            : new ReleasableBytesReference(serialized, AbstractRefCounted.of(() -> {}));
        SearchResponse read;
        try (StreamInput in = new NamedWriteableAwareStreamInput(buffer.streamInput(), new NamedWriteableRegistry(List.of()))) {
            read = new SearchResponse(in);
        } finally {
            buffer.decRef();
        }
        try {
            CircuitBreaker breaker = FetchSearchPhaseTests.requestBreaker("1gb");
            read.chargeReadResponse(breaker, serializedBytes, "<read_response>");
            return breaker.getUsed();
        } finally {
            read.decRef();
        }
    }

    private static BytesReference serialize(BytesReference[] sources) throws IOException {
        SearchHit[] hits = new SearchHit[sources.length];
        for (int i = 0; i < hits.length; i++) {
            hits[i] = new SearchHit(i, "id-" + i).sourceRef(sources[i]);
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1f);
        SearchResponse original = SearchResponseUtils.response(searchHits).build();
        searchHits.decRef();
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            original.writeTo(out);
            return out.copyBytes();
        } finally {
            original.decRef();
        }
    }
}
