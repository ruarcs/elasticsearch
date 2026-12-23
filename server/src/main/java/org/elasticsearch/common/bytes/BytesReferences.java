/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.bytes;

/**
 * Static helpers for {@link BytesReference} that need to see through {@link ReleasableBytesReference} and
 * {@link CompositeBytesReference}.
 */
public final class BytesReferences {

    private BytesReferences() {}

    /**
     * The number of bytes of {@code reference} that no one else has accounted for. It is {@link BytesReference#length()} unless the bytes
     * lie in memory whose owner already charged it for as long as it is held, in which case a holder that keeps the reference alive
     * must not charge them again. Unlike {@link BytesReference#ramBytesUsed()}, it counts the bytes the reference covers rather than the
     * memory behind them. Using a released reference is a bug, so this asserts the reference is still live even when it is charged and
     * the delegate isn't read.
     */
    public static long unchargedBytes(BytesReference reference) {
        if (reference instanceof ReleasableBytesReference releasable) {
            assert releasable.hasReferences();
            return releasable.bufferCharged() ? 0 : unchargedBytes(releasable.delegate());
        }
        if (reference instanceof CompositeBytesReference composite) {
            long bytes = 0;
            for (BytesReference part : composite.parts()) {
                bytes += unchargedBytes(part);
            }
            return bytes;
        }
        return reference.length();
    }
}
