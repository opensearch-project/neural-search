/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.neuralsearch.query.HybridQuery;
import org.opensearch.neuralsearch.query.OpenSearchQueryTestCase;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.query.QuerySearchResult;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class HybridQueryFetchWindowListenerTests extends OpenSearchQueryTestCase {

    private final HybridQueryFetchWindowListener listener = new HybridQueryFetchWindowListener();

    public void testOnQueryPhase_whenHybridQueryOnSingleShard_thenFetchWindowCoversCompoundResult() {
        SearchContext searchContext = searchContext(1, mock(HybridQuery.class));

        listener.onQueryPhase(searchContext, 0L);

        verify(searchContext).from(0);
        verify(searchContext).size(4);
    }

    public void testOnQueryPhase_whenHybridQueryOnMultipleShards_thenFetchWindowUnchanged() {
        SearchContext searchContext = searchContext(2, mock(HybridQuery.class));

        listener.onQueryPhase(searchContext, 0L);

        verify(searchContext, never()).from(anyInt());
        verify(searchContext, never()).size(anyInt());
    }

    public void testOnQueryPhase_whenNotHybridQueryOnSingleShard_thenFetchWindowUnchanged() {
        SearchContext searchContext = searchContext(1, new MatchAllDocsQuery());

        listener.onQueryPhase(searchContext, 0L);

        verify(searchContext, never()).from(anyInt());
        verify(searchContext, never()).size(anyInt());
    }

    private static SearchContext searchContext(final int numberOfShards, final org.apache.lucene.search.Query query) {
        SearchContext searchContext = mock(SearchContext.class);
        when(searchContext.numberOfShards()).thenReturn(numberOfShards);
        when(searchContext.query()).thenReturn(query);
        // the compound result of a hybrid query with one sub-query that matches one document: start, delimiter, document, stop
        QuerySearchResult querySearchResult = new QuerySearchResult();
        TopDocs topDocs = new TopDocs(
            new TotalHits(1, TotalHits.Relation.EQUAL_TO),
            new ScoreDoc[] { new ScoreDoc(0, 0.5f), new ScoreDoc(0, 0.5f), new ScoreDoc(0, 0.5f), new ScoreDoc(0, 0.5f) }
        );
        querySearchResult.topDocs(new TopDocsAndMaxScore(topDocs, 0.5f), new DocValueFormat[0]);
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        return searchContext;
    }
}
