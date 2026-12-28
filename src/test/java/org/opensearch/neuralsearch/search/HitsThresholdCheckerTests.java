/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search;

import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import org.apache.lucene.search.ScoreMode;
import org.opensearch.neuralsearch.query.OpenSearchQueryTestCase;

public class HitsThresholdCheckerTests extends OpenSearchQueryTestCase {

    public void testThresholdReached_whenSlicesIncrementConcurrently_thenMatchesSequentialCounting() throws Exception {
        int slices = 4;
        int hitsPerSlice = 25_000;
        int totalHits = slices * hitsPerSlice;
        HitsThresholdChecker shared = new HitsThresholdChecker(totalHits);
        CyclicBarrier start = new CyclicBarrier(slices);
        Callable<Void> collect = () -> {
            start.await();
            for (int i = 0; i < hitsPerSlice; i++) {
                shared.incrementHitCount();
            }
            return null;
        };
        try (ExecutorService executor = Executors.newFixedThreadPool(slices)) {
            for (Future<Void> task : executor.invokeAll(Collections.nCopies(slices, collect), 60, TimeUnit.SECONDS)) {
                task.get();
            }
        }

        // Check both counts around the boundary without assuming whether equality trips the threshold.
        HitsThresholdChecker sequential = new HitsThresholdChecker(totalHits);
        for (int i = 0; i < totalHits; i++) {
            sequential.incrementHitCount();
        }
        assertEquals(sequential.isThresholdReached(), shared.isThresholdReached());
        shared.incrementHitCount();
        assertTrue(shared.isThresholdReached());
    }

    public void testThresholdReached_whenIncrementCount_thenThresholdReached() {
        HitsThresholdChecker hitsThresholdChecker = new HitsThresholdChecker(5);
        assertEquals(5, hitsThresholdChecker.getTotalHitsThreshold());
        assertEquals(ScoreMode.TOP_SCORES, hitsThresholdChecker.scoreMode());
        assertFalse(hitsThresholdChecker.isThresholdReached());
        hitsThresholdChecker.incrementHitCount();
        assertFalse(hitsThresholdChecker.isThresholdReached());
        IntStream.rangeClosed(1, 5).forEach((checker) -> hitsThresholdChecker.incrementHitCount());
        assertTrue(hitsThresholdChecker.isThresholdReached());
    }

    public void testThresholdReached_whenHitCountEqualsThreshold_thenNotReached() {
        HitsThresholdChecker hitsThresholdChecker = new HitsThresholdChecker(5);
        IntStream.rangeClosed(1, 5).forEach((checker) -> hitsThresholdChecker.incrementHitCount());
        // a count that lands exactly on the threshold is still exact
        assertFalse(hitsThresholdChecker.isThresholdReached());
        hitsThresholdChecker.incrementHitCount();
        // only a count above the threshold means more hits may exist than were counted
        assertTrue(hitsThresholdChecker.isThresholdReached());
    }

    public void testThresholdReached_whenThresholdZero_thenReachedAfterFirstHit() {
        HitsThresholdChecker hitsThresholdChecker = new HitsThresholdChecker(0);
        assertFalse(hitsThresholdChecker.isThresholdReached());
        hitsThresholdChecker.incrementHitCount();
        assertTrue(hitsThresholdChecker.isThresholdReached());
    }

    public void testThresholdLimit_whenThresholdNegative_thenFail() {
        expectThrows(IllegalArgumentException.class, () -> new HitsThresholdChecker(-1));
    }

    public void testIncrementHitCount_whenThresholdReached_thenCounterStops() {
        HitsThresholdChecker checker = new HitsThresholdChecker(5);
        for (int i = 0; i <= checker.getTotalHitsThreshold() && checker.isThresholdReached() == false; i++) {
            checker.incrementHitCount();
        }
        assertTrue(checker.isThresholdReached());
        long countAtThreshold = checker.getHitCount();

        IntStream.range(0, 100).forEach(i -> checker.incrementHitCount());
        assertEquals(countAtThreshold, checker.getHitCount());
    }

    public void testIncrementHitCount_whenTrackingAllHits_thenCounterStaysAtZero() {
        HitsThresholdChecker hitsThresholdChecker = new HitsThresholdChecker(Integer.MAX_VALUE);
        assertEquals(ScoreMode.TOP_SCORES, hitsThresholdChecker.scoreMode());
        assertFalse(hitsThresholdChecker.isThresholdReached());
        hitsThresholdChecker.incrementHitCount();
        assertFalse(hitsThresholdChecker.isThresholdReached());
        IntStream.rangeClosed(1, 5).forEach((checker) -> hitsThresholdChecker.incrementHitCount());
        assertFalse(hitsThresholdChecker.isThresholdReached());
        assertEquals(0L, hitsThresholdChecker.getHitCount());
    }
}
