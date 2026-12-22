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
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks which sources of a held page {@link PaginatedHitSource#reserveHeldPage} charges, given that a source in a charged buffer is
 * already covered by that buffer's charge.
 */
public class HeldPageChargedSourcesTests extends ESTestCase {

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

    /**
     * Assert a page is charged only for the part of a source that lies outside a charged buffer, until the page is released, when the
     * source spans a charged fragment and an uncharged one.
     */
    public void testPageIsChargedOnlyForTheUnchargedPartOfASourceSpanningFragments() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        BytesReference chargedPart = chargedSource(between(1, 500));
        BytesReference unchargedPart = jsonSource(between(1, 500));
        BytesReference source = CompositeBytesReference.of(
            randomBoolean() ? new BytesReference[] { chargedPart, unchargedPart } : new BytesReference[] { unchargedPart, chargedPart }
        );
        SearchHit[] searchHits = { hitWithSource(source) };
        PaginatedHitSource.Response page = pageOf(searchHits);
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", 0, () -> null, page);
            assertThat(breaker.getUsed(), equalTo((long) unchargedPart.length()));
            page.closeBodyReleasable();
            assertThat(breaker.getUsed(), equalTo(0L));
        } finally {
            release(page, searchHits);
        }
    }

    /**
     * Assert a page whose sources are in a charged buffer takes over the coordinator's fetch charge and adds nothing on the breaker, so
     * the hits' overhead is held until the page is released.
     */
    public void testPageInChargedBufferTakesOverCoordinatorChargeWithoutAddingToBreaker() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(1));
        int plainLength = between(1, 500);
        boolean alsoPlainSource = randomBoolean();
        List<SearchHit> hits = new ArrayList<>();
        hits.add(hitWithSource(chargedSource(between(1, 500))));
        if (alsoPlainSource) {
            hits.add(hitWithSource(jsonSource(plainLength)));
        }
        SearchHit[] searchHits = hits.toArray(SearchHit[]::new);
        // A threshold above the plain source, so it adds nothing of its own either.
        long threshold = alsoPlainSource ? jsonSource(plainLength).length() + between(1, 1000) : between(0, 1000);
        AtomicBoolean coordinatorChargeReleased = new AtomicBoolean();
        PaginatedHitSource.Response page = pageOf(searchHits);
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", threshold, () -> () -> coordinatorChargeReleased.set(true), page);
            assertTrue(page.hasReservation());
            assertThat(breaker.getUsed(), equalTo(0L));
            assertFalse(coordinatorChargeReleased.get());
            page.closeBodyReleasable();
            assertTrue(coordinatorChargeReleased.get());
        } finally {
            release(page, searchHits);
        }
    }

    /**
     * Assert a page with a source partly in a charged buffer takes over the coordinator's fetch charge and adds nothing on the breaker,
     * when the source's uncharged part is below the threshold.
     */
    public void testPageWithPartlyChargedSourceBelowThresholdTakesOverCoordinatorCharge() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(1));
        BytesReference chargedPart = chargedSource(between(1, 500));
        BytesReference unchargedPart = jsonSource(between(1, 500));
        BytesReference source = CompositeBytesReference.of(
            randomBoolean() ? new BytesReference[] { chargedPart, unchargedPart } : new BytesReference[] { unchargedPart, chargedPart }
        );
        SearchHit[] searchHits = { hitWithSource(source) };
        long threshold = unchargedPart.length() + between(1, 1000);
        AtomicBoolean coordinatorChargeReleased = new AtomicBoolean();
        PaginatedHitSource.Response page = pageOf(searchHits);
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", threshold, () -> () -> coordinatorChargeReleased.set(true), page);
            assertTrue(page.hasReservation());
            assertThat(breaker.getUsed(), equalTo(0L));
            page.closeBodyReleasable();
            assertTrue(coordinatorChargeReleased.get());
        } finally {
            release(page, searchHits);
        }
    }

    /**
     * Assert a page whose sources are all in a charged buffer holds no reservation when there is no coordinator charge to take over.
     */
    public void testPageInChargedBufferHoldsNoReservationWithoutCoordinatorCharge() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(1));
        SearchHit[] searchHits = { hitWithSource(chargedSource(between(1, 500))), hitWithSource(chargedSource(between(1, 500))) };
        PaginatedHitSource.Response page = pageOf(searchHits);
        try {
            PaginatedHitSource.reserveHeldPage(breaker, "test", between(0, 1000), () -> null, page);
            assertFalse(page.hasReservation());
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
