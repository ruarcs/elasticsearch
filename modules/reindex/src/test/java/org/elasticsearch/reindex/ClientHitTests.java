/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class ClientHitTests extends ESTestCase {

    /** Verifies that all getters pass through values from the underlying SearchHit. */
    public void testGettersUseDelegateValues() {
        String indexName = randomAlphaOfLengthBetween(1, 20);
        String docId = randomAlphaOfLengthBetween(1, 20);
        int shardId = randomIntBetween(0, 10);
        long version = randomLongBetween(1, Long.MAX_VALUE);
        long seqNo = randomLongBetween(0, Long.MAX_VALUE);
        long primaryTerm = randomLongBetween(1, Long.MAX_VALUE);
        String fieldValue = randomAlphaOfLengthBetween(1, 20);
        BytesReference source = new BytesArray("{\"foo\":\"" + fieldValue + "\"}");
        String routingValue = randomAlphaOfLengthBetween(1, 20);
        long sortLong = randomLong();
        String sortString = randomAlphaOfLengthBetween(1, 20);
        Object[] sortValues = new Object[] { sortLong, sortString };

        SearchHit searchHit = new SearchHit(randomInt(), docId);
        searchHit.shard(
            new SearchShardTarget(randomAlphaOfLength(10), new ShardId(new Index(indexName, randomAlphaOfLength(10)), shardId), null)
        );
        searchHit.version(version);
        searchHit.setSeqNo(seqNo);
        searchHit.setPrimaryTerm(primaryTerm);
        searchHit.sourceRef(source);
        searchHit.addDocumentFields(
            Map.of(),
            Map.of(RoutingFieldMapper.NAME, new DocumentField(RoutingFieldMapper.NAME, List.of(routingValue)))
        );
        searchHit.sortValues(sortValues, new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW });

        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getIndex(), equalTo(indexName));
            assertThat(clientHit.getId(), equalTo(docId));
            assertThat(clientHit.getVersion(), equalTo(version));
            assertThat(clientHit.getSeqNo(), equalTo(seqNo));
            assertThat(clientHit.getPrimaryTerm(), equalTo(primaryTerm));
            assertThat(clientHit.getSource(), equalTo(source));
            assertThat(clientHit.getXContentType(), equalTo(XContentType.JSON));
            assertThat(clientHit.getRouting(), equalTo(routingValue));
            assertThat(clientHit.getSortValues(), arrayContaining(sortLong, sortString));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that source and XContentType are null when the SearchHit has no source. */
    public void testReturnsNullSourceWhenSearchHitHasNoSource() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertNull(clientHit.getSource());
            assertNull(clientHit.getXContentType());
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that a slice-enabled index, which exposes the slice as {@code _slice} and no {@code _routing}, routes by that slice. */
    public void testSliceFieldIsRoutingFromSlice() {
        String slice = randomAlphaOfLengthBetween(1, 20);
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        searchHit.addDocumentFields(
            Map.of(),
            Map.of(SliceIndexing.FIELD_NAME, new DocumentField(SliceIndexing.FIELD_NAME, List.of(slice)))
        );
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getRouting(), equalTo(slice));
            assertTrue(clientHit.isRoutingFromSlice());
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that plain routing, and no routing at all, are not a slice. */
    public void testPlainRoutingIsNotRoutingFromSlice() {
        SearchHit routed = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        routed.addDocumentFields(
            Map.of(),
            Map.of(RoutingFieldMapper.NAME, new DocumentField(RoutingFieldMapper.NAME, List.of(randomAlphaOfLengthBetween(1, 20))))
        );
        SearchHit unrouted = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit routedHit = new ClientHit(routed);
        ClientHit unroutedHit = new ClientHit(unrouted);
        try {
            assertFalse(routedHit.isRoutingFromSlice());
            assertFalse(unroutedHit.isRoutingFromSlice());
        } finally {
            routedHit.release();
            routed.decRef();
            unroutedHit.release();
            unrouted.decRef();
        }
    }

    /** Verifies that routing is null when the _routing field is not present. */
    public void testReturnsNullRoutingWhenNotPresent() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertNull(clientHit.getRouting());
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that the delegate SearchHit is correctly wrapped with ref-counting. */
    public void testDelegatesToSearchHit() {
        String indexName = randomAlphaOfLengthBetween(1, 20);
        String docId = randomAlphaOfLengthBetween(1, 20);
        BytesReference source = new BytesArray("{}");
        SearchHit searchHit = new SearchHit(randomInt(), docId);
        searchHit.sourceRef(source);
        searchHit.shard(
            new SearchShardTarget(
                randomAlphaOfLength(10),
                new ShardId(new Index(indexName, randomAlphaOfLength(10)), randomIntBetween(0, 10)),
                null
            )
        );

        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getIndex(), equalTo(indexName));
            assertThat(clientHit.getId(), equalTo(docId));
            assertThat(clientHit.getSource(), equalTo(source));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** Verifies that unassigned seq_no and primary_term are returned when not set. */
    public void testDefaultSeqNoAndPrimaryTermWhenUnset() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLengthBetween(1, 20));
        ClientHit clientHit = new ClientHit(searchHit);
        try {
            assertThat(clientHit.getSeqNo(), equalTo(SequenceNumbers.UNASSIGNED_SEQ_NO));
            assertThat(clientHit.getPrimaryTerm(), equalTo(SequenceNumbers.UNASSIGNED_PRIMARY_TERM));
        } finally {
            clientHit.release();
            searchHit.decRef();
        }
    }

    /** If the coordinator already charged the hits, the page takes that charge over instead of charging them again. */
    public void testReserveHeldPageTakesOverCoordinatorCharge() {
        SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLength(5)).sourceRef(new BytesArray("{\"f\":\"x\"}"));
        ClientHit hit = new ClientHit(searchHit);
        PaginatedHitSource.Response page = new PaginatedHitSource.Response(false, List.of(), 1, List.of(hit), null);
        // Trips on any charge, so the test fails if the hits were charged again
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(1));
        AtomicBoolean coordinatorChargeReleased = new AtomicBoolean();
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", 0, () -> () -> coordinatorChargeReleased.set(true), page);
            assertFalse(coordinatorChargeReleased.get());
            page.closeBodyReleasable();
            assertTrue(coordinatorChargeReleased.get());
        } finally {
            hit.release();
            searchHit.decRef();
        }
    }

    /**
     * Assert a held page is charged the allocated size of its sources and gives it all back when its body is released.
     */
    public void testReserveHeldPageChargesSourcesAtTheirAllocatedSize() {
        HeldPage held = heldPageWithRatio(randomFloatBetween(1.0f, 2.0f, true));
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", 0, () -> null, held.page);
            assertThat(breaker.getUsed(), equalTo(held.allocatedBytes));

            held.page.closeBodyReleasable();
            assertThat(breaker.getUsed(), equalTo(0L));
        } finally {
            held.releaseHits();
        }
    }

    /**
     * Assert a held page is charged when the allocated size of its sources reaches the memory accounting threshold, even though their
     * length alone is below it.
     */
    public void testReserveHeldPageComparesAllocatedSizeWithThreshold() {
        HeldPage held = heldPageWithRatio(randomFloatBetween(1.25f, 2.0f, true));
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        try {
            long thresholdBytes = held.lengthBytes + 1;
            assertThat(held.allocatedBytes, greaterThanOrEqualTo(thresholdBytes));

            PaginatedHitSource.reserveHeldPage(breaker, "test", thresholdBytes, () -> null, held.page);
            assertThat(breaker.getUsed(), equalTo(held.allocatedBytes));
        } finally {
            held.page.closeBodyReleasable();
            held.releaseHits();
        }
    }

    private record HeldPage(
        PaginatedHitSource.Response page,
        List<ClientHit> hits,
        List<SearchHit> searchHits,
        long lengthBytes,
        long allocatedBytes
    ) {
        void releaseHits() {
            hits.forEach(ClientHit::release);
            searchHits.forEach(SearchHit::decRef);
        }
    }

    private static HeldPage heldPageWithRatio(float ratio) {
        List<ClientHit> hits = new ArrayList<>();
        List<SearchHit> searchHits = new ArrayList<>();
        long lengthBytes = 0;
        long allocatedBytes = 0;
        for (int i = between(1, 4); i > 0; i--) {
            int length = between(8, 100);
            BytesReference source = new ReleasableBytesReference(
                new BytesArray("{\"f\":\"" + randomAlphaOfLength(length - 8) + "\"}"),
                RefCounted.ALWAYS_REFERENCED,
                ratio
            );
            SearchHit searchHit = new SearchHit(randomInt(), randomAlphaOfLength(5)).sourceRef(source);
            searchHits.add(searchHit);
            hits.add(new ClientHit(searchHit));
            lengthBytes += length;
            allocatedBytes += (long) Math.ceil(length * (double) ratio);
        }
        PaginatedHitSource.Response page = new PaginatedHitSource.Response(false, List.of(), hits.size(), List.copyOf(hits), null);
        return new HeldPage(page, hits, searchHits, lengthBytes, allocatedBytes);
    }
}
