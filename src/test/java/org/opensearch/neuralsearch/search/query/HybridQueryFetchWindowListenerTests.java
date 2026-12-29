/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.index.query.ParsedQuery;
import org.opensearch.neuralsearch.query.HybridQuery;
import org.opensearch.neuralsearch.query.OpenSearchQueryTestCase;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.query.QuerySearchResult;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.neuralsearch.search.util.HybridSearchResultFormatUtil.createDelimiterElementForHybridSearchResults;
import static org.opensearch.neuralsearch.search.util.HybridSearchResultFormatUtil.createStartStopElementForHybridSearchResults;

public class HybridQueryFetchWindowListenerTests extends OpenSearchQueryTestCase {

    // the compound result of a hybrid query with one sub-query that matches one document: start, delimiter, document, stop
    private static final ScoreDoc[] COMPOUND_RESULT = new ScoreDoc[] {
        createStartStopElementForHybridSearchResults(0),
        createDelimiterElementForHybridSearchResults(0),
        new ScoreDoc(0, 0.5f),
        createStartStopElementForHybridSearchResults(0) };

    private final HybridQueryFetchWindowListener listener = new HybridQueryFetchWindowListener();

    public void testOnQueryPhase_whenCacheHitKeepsRequestWindow_thenFetchWindowCoversCompoundResult() {
        // a cache hit skips the query phase, so the context still holds the request's window: a page from 5 of size 2
        FetchWindow window = new FetchWindow(5, 2);
        SearchContext searchContext = searchContext(1, mock(HybridQuery.class), COMPOUND_RESULT, window);

        listener.onQueryPhase(searchContext, 0L);

        assertEquals(0, window.from.get());
        assertEquals(COMPOUND_RESULT.length, window.size.get());
    }

    public void testOnQueryPhase_whenHybridQueryWrappedInBooleanQuery_thenFetchWindowCoversCompoundResult() {
        // a nested field or a filtered alias wrap the hybrid query in a bool query; parsedQuery() keeps the hybrid query
        HybridQuery hybridQuery = mock(HybridQuery.class);
        Query wrapped = new BooleanQuery.Builder().add(hybridQuery, BooleanClause.Occur.MUST)
            .add(new TermQuery(new Term("category", "bakery")), BooleanClause.Occur.FILTER)
            .build();
        FetchWindow window = new FetchWindow(5, 2);
        SearchContext searchContext = searchContext(1, wrapped, COMPOUND_RESULT, window);
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(hybridQuery));

        listener.onQueryPhase(searchContext, 0L);

        assertEquals(0, window.from.get());
        assertEquals(COMPOUND_RESULT.length, window.size.get());
    }

    public void testOnQueryPhase_whenHybridQueryExtendedWithDlsRules_thenFetchWindowCoversCompoundResult() {
        // the security plugin puts its DLS rules as SHOULD constant_score clauses before the hybrid query, in query and parsedQuery
        HybridQuery hybridQuery = mock(HybridQuery.class);
        Query withDlsRules = new BooleanQuery.Builder().add(
            new ConstantScoreQuery(new TermQuery(new Term("owner", "user1"))),
            BooleanClause.Occur.SHOULD
        ).add(hybridQuery, BooleanClause.Occur.MUST).build();
        FetchWindow window = new FetchWindow(5, 2);
        SearchContext searchContext = searchContext(1, withDlsRules, COMPOUND_RESULT, window);
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(withDlsRules));

        listener.onQueryPhase(searchContext, 0L);

        assertEquals(0, window.from.get());
        assertEquals(COMPOUND_RESULT.length, window.size.get());
    }

    public void testOnQueryPhase_whenHybridQueryOnMultipleShards_thenFetchWindowUnchanged() {
        SearchContext searchContext = searchContext(2, mock(HybridQuery.class), COMPOUND_RESULT, new FetchWindow(5, 2));

        listener.onQueryPhase(searchContext, 0L);

        verify(searchContext, never()).queryResult();
        assertWindowUnchanged(searchContext);
    }

    public void testOnQueryPhase_whenResultHasNoHybridMarker_thenReturnsBeforeReadingQuery() {
        ScoreDoc[] plainResult = new ScoreDoc[] { new ScoreDoc(0, 1.2f), new ScoreDoc(1, 0.7f) };
        SearchContext searchContext = searchContext(1, new MatchAllDocsQuery(), plainResult, new FetchWindow(0, 10));

        listener.onQueryPhase(searchContext, 0L);

        // the result check alone rejects the search, so the query is never inspected
        verify(searchContext, never()).query();
        assertWindowUnchanged(searchContext);
    }

    public void testOnQueryPhase_whenResultIsEmpty_thenFetchWindowUnchanged() {
        SearchContext searchContext = searchContext(1, mock(HybridQuery.class), new ScoreDoc[0], new FetchWindow(0, 10));

        listener.onQueryPhase(searchContext, 0L);

        verify(searchContext, never()).query();
        assertWindowUnchanged(searchContext);
    }

    public void testOnQueryPhase_whenNotHybridQueryAndFirstScoreEqualsMarker_thenFetchWindowUnchanged() {
        SearchContext searchContext = searchContext(1, new MatchAllDocsQuery(), COMPOUND_RESULT, new FetchWindow(0, 10));

        listener.onQueryPhase(searchContext, 0L);

        // the marker check passes, so the query check is the one that rejects the search
        verify(searchContext).query();
        assertWindowUnchanged(searchContext);
    }

    public void testOnQueryPhase_whenTopDocsConsumed_thenFetchWindowUnchanged() {
        SearchContext searchContext = searchContext(1, mock(HybridQuery.class), COMPOUND_RESULT, new FetchWindow(0, 10));
        searchContext.queryResult().consumeTopDocs();

        listener.onQueryPhase(searchContext, 0L);

        assertWindowUnchanged(searchContext);
    }

    private static void assertWindowUnchanged(final SearchContext searchContext) {
        verify(searchContext, never()).from(anyInt());
        verify(searchContext, never()).size(anyInt());
    }

    private static final class FetchWindow {
        private final AtomicInteger from;
        private final AtomicInteger size;

        private FetchWindow(final int from, final int size) {
            this.from = new AtomicInteger(from);
            this.size = new AtomicInteger(size);
        }
    }

    private static SearchContext searchContext(
        final int numberOfShards,
        final Query query,
        final ScoreDoc[] scoreDocs,
        final FetchWindow window
    ) {
        SearchContext searchContext = mock(SearchContext.class);
        when(searchContext.numberOfShards()).thenReturn(numberOfShards);
        when(searchContext.query()).thenReturn(query);
        when(searchContext.from()).thenAnswer(invocation -> window.from.get());
        when(searchContext.size()).thenAnswer(invocation -> window.size.get());
        doAnswer(invocation -> {
            window.from.set(invocation.getArgument(0));
            return searchContext;
        }).when(searchContext).from(anyInt());
        doAnswer(invocation -> {
            window.size.set(invocation.getArgument(0));
            return searchContext;
        }).when(searchContext).size(anyInt());
        QuerySearchResult querySearchResult = new QuerySearchResult();
        TopDocs topDocs = new TopDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), scoreDocs);
        querySearchResult.topDocs(new TopDocsAndMaxScore(topDocs, 0.5f), new DocValueFormat[0]);
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        return searchContext;
    }
}
