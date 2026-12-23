/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.search.internal.SearchContext;

import static org.opensearch.neuralsearch.util.HybridQueryUtil.isHybridQuery;

/**
 * Sets the fetch window of a single-shard hybrid query after its query phase, including a query phase answered by the shard
 * request cache.
 *
 * <p>A search that targets one shard runs the fetch phase on that shard right after the query phase, and the fetch loads the
 * entries {@code [from, from + size)} of the shard's top docs. For a hybrid query those top docs are the compound result of all
 * sub-queries, with start, stop and delimiter markers, and the normalization processor needs a fetched hit for every entry.
 * When the query phase executes, {@link HybridCollectorManager} resets {@code from} to 0 and
 * {@link HybridAggregationProcessor#postProcess} sets {@code size} to the length of the compound result. When the shard request
 * cache answers the query phase, neither runs, the fetch keeps the request's {@code from} and {@code size}, and normalization
 * gets hits for only part of the compound result. Core calls {@link #onQueryPhase} in both cases, after the query result is
 * computed or loaded from the cache and before the fetch phase, so this listener applies the same window to both.
 */
public class HybridQueryFetchWindowListener implements SearchOperationListener {

    @Override
    public void onQueryPhase(final SearchContext searchContext, final long tookInNanos) {
        if (searchContext.numberOfShards() != 1 || isHybridQuery(searchContext.query(), searchContext) == false) {
            return;
        }
        searchContext.from(0);
        searchContext.size(searchContext.queryResult().topDocs().topDocs.scoreDocs.length);
    }
}
