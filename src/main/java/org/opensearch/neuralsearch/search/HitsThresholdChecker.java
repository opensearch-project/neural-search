/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.annotations.VisibleForTesting;
import org.apache.lucene.search.ScoreMode;

import lombok.Getter;

/**
 * Tracks the hit threshold shared by all slice collectors for a shard search.
 */
public class HitsThresholdChecker {
    private final AtomicLong hitCount = new AtomicLong();
    @Getter
    private final int totalHitsThreshold;

    public HitsThresholdChecker(int totalHitsThreshold) {
        if (totalHitsThreshold < 0) {
            throw new IllegalArgumentException(String.format(Locale.ROOT, "totalHitsThreshold must be >= 0, got %d", totalHitsThreshold));
        }
        this.totalHitsThreshold = totalHitsThreshold;
    }

    public void incrementHitCount() {
        // With track_total_hits: true, no shard can reach this threshold.
        if (getTotalHitsThreshold() == Integer.MAX_VALUE) {
            return;
        }
        // Once the threshold is reached, further increments cannot change the decision.
        if (isThresholdReached() == false) {
            hitCount.incrementAndGet();
        }
    }

    /**
     * Returns true once the hit count has exceeded the threshold, matching Lucene's
     * TopScoreDocCollector and TopFieldCollector. A count that lands exactly on the threshold is
     * still exact, so collectors keep counting and report the relation as GREATER_THAN_OR_EQUAL_TO
     * only when at least threshold + 1 hits match.
     */
    public boolean isThresholdReached() {
        return hitCount.get() > getTotalHitsThreshold();
    }

    public ScoreMode scoreMode() {
        return ScoreMode.TOP_SCORES;
    }

    @VisibleForTesting
    long getHitCount() {
        return hitCount.get();
    }
}
