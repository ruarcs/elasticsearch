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
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks which sources of a held page {@link PaginatedHitSource#reserveHeldPage} charges, given that a source in a charged buffer is
 * already covered by that buffer's charge.
 */
public class HeldPageChargedSourcesTests extends ESTestCase {

    /**
     * Assert a page whose sources all sit in a charged buffer is charged nothing, even on a breaker that trips on any charge.
     */
    public void testPageWithOnlySourcesInChargedBufferIsNotCharged() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(1));
        SearchHit[] searchHits = { hitWithSource(chargedSource(between(1, 500))), hitWithSource(chargedSource(between(1, 500))) };
        PaginatedHitSource.Response page = pageOf(searchHits);
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", 0, () -> null, page);
            assertThat(breaker.getUsed(), equalTo(0L));
        } finally {
            release(page, searchHits);
        }
    }

    /**
     * Assert a page that has sources in a charged buffer and sources that aren't is charged for the sources that aren't, until the page
     * is released.
     */
    public void testPageIsChargedOnlyForSourcesNotInChargedBuffer() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        int plainLength = between(1, 500);
        SearchHit[] searchHits = { hitWithSource(chargedSource(between(1, 500))), hitWithSource(jsonSource(plainLength)) };
        if (randomBoolean()) {
            SearchHit swap = searchHits[0];
            searchHits[0] = searchHits[1];
            searchHits[1] = swap;
        }
        PaginatedHitSource.Response page = pageOf(searchHits);
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", 0, () -> null, page);
            assertThat(breaker.getUsed(), equalTo((long) jsonSource(plainLength).length()));
            page.closeBodyReleasable();
            assertThat(breaker.getUsed(), equalTo(0L));
        } finally {
            release(page, searchHits);
        }
    }

    private static ReleasableBytesReference chargedSource(int length) {
        return new ReleasableBytesReference(jsonSource(length), AbstractRefCounted.of(() -> {}), true);
    }

    private static BytesReference jsonSource(int length) {
        return new BytesArray("{\"f\":\"" + randomAlphaOfLength(length) + "\"}");
    }

    private static SearchHit hitWithSource(BytesReference source) {
        return new SearchHit(randomInt(), randomAlphaOfLength(5)).sourceRef(source);
    }

    private static PaginatedHitSource.Response pageOf(SearchHit[] searchHits) {
        List<ClientHit> hits = Arrays.stream(searchHits).map(ClientHit::new).toList();
        return new PaginatedHitSource.Response(false, List.of(), hits.size(), hits, null);
    }

    private static void release(PaginatedHitSource.Response page, SearchHit[] searchHits) {
        page.getHits().forEach(PaginatedHitSource.Hit::release);
        for (SearchHit searchHit : searchHits) {
            searchHit.decRef();
        }
    }
}
