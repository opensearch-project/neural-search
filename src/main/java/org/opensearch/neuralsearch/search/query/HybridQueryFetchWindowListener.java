/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import org.apache.lucene.search.ScoreDoc;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.query.QuerySearchResult;

import static org.opensearch.neuralsearch.search.util.HybridSearchResultFormatUtil.isHybridQueryStartStopElement;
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
 * computed or loaded from the cache and before the inline fetch. On a miss it runs after both writes above, so the fetch uses
 * the window this listener sets. It leaves an empty result alone: the fetch loads no hybrid entry from it whatever the window.
 *
 * <p>Core calls the listener after every query phase of every index, so it rejects other searches with field reads and one
 * float comparison: a search on more than one shard, then a result that does not start with the hybrid start marker. Only a
 * result that does start with it pays for {@code isHybridQuery}, which guards against a score equal to the marker by chance.
 */
public class HybridQueryFetchWindowListener implements SearchOperationListener {

    @Override
    public void onQueryPhase(final SearchContext searchContext, final long tookInNanos) {
        if (searchContext.numberOfShards() != 1) {
            return;
        }
        final QuerySearchResult queryResult = searchContext.queryResult();
        if (queryResult.hasConsumedTopDocs()) {
            return;
        }
        final ScoreDoc[] scoreDocs = queryResult.topDocs().topDocs.scoreDocs;
        if (scoreDocs.length == 0
            || isHybridQueryStartStopElement(scoreDocs[0]) == false
            || isHybridQuery(searchContext.query(), searchContext) == false) {
            return;
        }
        searchContext.from(0);
        searchContext.size(scoreDocs.length);
    }
}
