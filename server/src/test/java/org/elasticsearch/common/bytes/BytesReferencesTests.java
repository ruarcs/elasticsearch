/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.bytes;

import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

public class BytesReferencesTests extends ESTestCase {

    /**
     * Assert a reference that has no charged buffer behind it has all its bytes uncharged.
     */
    public void testPlainBytesReferenceIsEntirelyUncharged() {
        int length = between(0, 500);
        assertThat(BytesReferences.unchargedBytes(new BytesArray(randomByteArrayOfLength(length))), equalTo((long) length));
    }

    /**
     * Assert a reference over a charged buffer has no uncharged bytes, in any slice of it, while an uncharged one reports its delegate's.
     */
    public void testUnchargedBytesIsZeroOnlyForChargedBuffer() {
        int length = between(2, 500);
        ReleasableBytesReference charged = chargedPart(length);
        ReleasableBytesReference plain = ReleasableBytesReference.wrap(new BytesArray(randomByteArrayOfLength(length)));
        int from = between(0, length - 1);
        int sliceLength = between(1, length - from);
        ReleasableBytesReference retainedSlice = charged.retainedSlice(from, sliceLength);
        try {
            assertThat(BytesReferences.unchargedBytes(charged), equalTo(0L));
            assertThat(BytesReferences.unchargedBytes(charged.slice(from, sliceLength)), equalTo(0L));
            assertThat(BytesReferences.unchargedBytes(retainedSlice), equalTo(0L));
            assertThat(BytesReferences.unchargedBytes(plain), equalTo((long) length));
            assertThat(BytesReferences.unchargedBytes(plain.slice(from, sliceLength)), equalTo((long) sliceLength));
        } finally {
            retainedSlice.decRef();
            charged.decRef();
            plain.decRef();
        }
    }

    /**
     * Assert an uncharged reference over a charged fragment followed by an uncharged one reports only the uncharged fragment's bytes in
     * any slice of it, whether the slice is retained or not.
     */
    public void testUnchargedBytesOfSliceCountsOnlyTheBytesOutsideTheChargedFragment() {
        int chargedLength = between(1, 200);
        int plainLength = between(1, 200);
        ReleasableBytesReference whole = ReleasableBytesReference.wrap(
            CompositeBytesReference.of(chargedPart(chargedLength), ReleasableBytesReference.wrap(randomBytes(plainLength)))
        );
        int from = between(0, chargedLength + plainLength - 1);
        int sliceLength = between(1, chargedLength + plainLength - from);
        long expected = Math.max(0, from + sliceLength - Math.max(from, chargedLength));
        ReleasableBytesReference retainedSlice = whole.retainedSlice(from, sliceLength);
        try {
            assertThat(BytesReferences.unchargedBytes(whole), equalTo((long) plainLength));
            assertThat(BytesReferences.unchargedBytes(whole.slice(from, sliceLength)), equalTo(expected));
            assertThat(BytesReferences.unchargedBytes(retainedSlice), equalTo(expected));
        } finally {
            retainedSlice.decRef();
            whole.decRef();
        }
    }

    /**
     * Assert the uncharged bytes of a composite are the sum of its parts', leaving out the parts in charged buffers.
     */
    public void testCompositeSumsTheUnchargedBytesOfItsParts() {
        List<BytesReference> parts = new ArrayList<>();
        long expected = randomParts(parts, between(2, 8));
        assertThat(BytesReferences.unchargedBytes(CompositeBytesReference.of(parts.toArray(BytesReference[]::new))), equalTo(expected));
        releaseAll(parts);
    }

    /**
     * Assert the uncharged bytes of a composite of composites are the sum over every part at every level, leaving out the parts in
     * charged buffers.
     */
    public void testCompositeOfCompositesSumsTheUnchargedBytesOfEveryLevel() {
        List<BytesReference> leaves = new ArrayList<>();
        List<BytesReference> inner = new ArrayList<>();
        long expected = 0;
        for (int i = between(2, 4); i > 0; i--) {
            List<BytesReference> parts = new ArrayList<>();
            expected += randomParts(parts, between(2, 4));
            leaves.addAll(parts);
            inner.add(CompositeBytesReference.of(parts.toArray(BytesReference[]::new)));
        }
        assertThat(BytesReferences.unchargedBytes(CompositeBytesReference.of(inner.toArray(BytesReference[]::new))), equalTo(expected));
        releaseAll(leaves);
    }

    /**
     * Assert asking for the uncharged bytes of a charged reference that has been released fails, because using it is a bug even though
     * a charged reference would answer zero.
     */
    public void testReleasedChargedReferenceIsRejected() {
        ReleasableBytesReference charged = chargedPart(between(1, 200));
        charged.decRef();
        expectThrows(AssertionError.class, () -> BytesReferences.unchargedBytes(charged));
    }

    /**
     * Assert asking for the uncharged bytes of a composite fails when one of its charged parts has been released.
     */
    public void testCompositeHoldingReleasedChargedPartIsRejected() {
        ReleasableBytesReference charged = chargedPart(between(1, 200));
        ReleasableBytesReference plain = ReleasableBytesReference.wrap(randomBytes(between(1, 200)));
        BytesReference composite = randomBoolean()
            ? CompositeBytesReference.of(charged, plain)
            : CompositeBytesReference.of(plain, charged);
        charged.decRef();
        try {
            expectThrows(AssertionError.class, () -> BytesReferences.unchargedBytes(composite));
        } finally {
            plain.decRef();
        }
    }

    /**
     * Adds {@code count} parts of random length to {@code parts}, each randomly a bare array, an uncharged releasable reference or a
     * charged one. Always includes a charged and an uncharged part so that the sum is mixed.
     *
     * @return how many bytes of the parts are not covered by a charged buffer
     */
    private static long randomParts(List<BytesReference> parts, int count) {
        long uncharged = 0;
        for (int i = 0; i < count; i++) {
            int length = between(1, 200);
            boolean charged = i == 0 || (i != 1 && randomBoolean());
            if (charged) {
                parts.add(chargedPart(length));
            } else {
                uncharged += length;
                parts.add(randomBoolean() ? randomBytes(length) : ReleasableBytesReference.wrap(randomBytes(length)));
            }
        }
        Collections.shuffle(parts, random());
        return uncharged;
    }

    private static BytesArray randomBytes(int length) {
        return new BytesArray(randomByteArrayOfLength(length));
    }

    private static ReleasableBytesReference chargedPart(int length) {
        return new ReleasableBytesReference(randomBytes(length), AbstractRefCounted.of(() -> {}), true);
    }

    private static void releaseAll(List<BytesReference> parts) {
        for (BytesReference part : parts) {
            if (part instanceof ReleasableBytesReference releasable) {
                releasable.decRef();
            }
        }
    }
}
