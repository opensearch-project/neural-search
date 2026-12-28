/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import java.util.Locale;
import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.MultiCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.SortField;
import org.opensearch.common.Nullable;
import org.opensearch.common.lucene.search.FilteredCollector;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.neuralsearch.common.MinClusterVersionUtil;
import org.opensearch.neuralsearch.query.HybridQuery;
import org.opensearch.neuralsearch.search.HitsThresholdChecker;
import org.opensearch.neuralsearch.search.collector.HybridCollapsingTopDocsCollector;
import org.opensearch.neuralsearch.search.collector.HybridCollapsingTopGroupsCollector;
import org.opensearch.neuralsearch.search.collector.HybridCollectorFactory;
import org.opensearch.neuralsearch.search.collector.HybridCollectorFactoryDTO;
import org.opensearch.neuralsearch.search.collector.HybridSearchCollector;
import org.opensearch.neuralsearch.search.collector.HybridTopFieldDocSortCollector;
import org.opensearch.neuralsearch.search.collector.HybridTopScoreDocCollector;
import org.opensearch.neuralsearch.search.query.util.HybridSearchCollectorResultUtil;
import org.opensearch.neuralsearch.search.query.util.HybridSliceResultsReducer;
import org.opensearch.neuralsearch.search.util.HybridSearchCollapseUtil;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.query.QuerySearchResult;
import org.opensearch.search.query.ReduceableSearchResult;
import org.opensearch.search.sort.SortAndFormats;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Collector manager based on HybridTopScoreDocCollector that allows users to parallelize counting the number of hits.
 * In most cases it will be wrapped in MultiCollectorManager.
 */
@RequiredArgsConstructor
@Log4j2
public class HybridCollectorManager implements CollectorManager<Collector, ReduceableSearchResult> {

    private final int numHits;
    private final HitsThresholdChecker hitsThresholdChecker;
    private final SortAndFormats sortAndFormats;
    @Nullable
    private final FieldDoc after;
    private final SearchContext searchContext;

    private static final Set<Class<?>> VALID_COLLECTOR_TYPES = Set.of(
        HybridTopScoreDocCollector.class,
        HybridTopFieldDocSortCollector.class,
        HybridCollapsingTopDocsCollector.class,
        HybridCollapsingTopGroupsCollector.class
    );

    /**
     * Create new instance of HybridCollectorManager depending on the concurrent search beeing enabled or disabled.
     * @param searchContext
     * @return
     */
    public static CollectorManager createHybridCollectorManager(final SearchContext searchContext, final Query query) {
        if (searchContext.scrollContext() != null) {
            throw new IllegalArgumentException(String.format(Locale.ROOT, "Scroll operation is not supported in hybrid query"));
        }
        // the sort is validated before the window size, so a request with an unsupported sort is told about its sort, not
        // about a pagination_depth that would not make it valid
        if (searchContext.sort() != null) {
            validateSortCriteria(searchContext, searchContext.trackScores(), searchContext.minimumScore());
        }
        final IndexReader reader = searchContext.searcher().getIndexReader();
        final int totalNumDocs = Math.max(0, reader.numDocs());
        int numDocs = Math.min(getSubqueryResultsRetrievalSize(searchContext, query), totalNumDocs);
        int trackTotalHitsUpTo = searchContext.trackTotalHitsUpTo();

        boolean isSingleShard = searchContext.numberOfShards() == 1;
        // In case of single shard, it can happen that fetch phase might execute before normalization phase. Moreover, The pagination logic
        // lies in the fetch phase.
        // If the fetch phase gets executed before the normalization phase, then the result will be not paginated as per normalized score.
        // Therefore, to avoid it we will update from value in search context to 0. This will stop fetch phase to trim results prematurely.
        // Later in the normalization phase we will update QuerySearchResult object with the right from value, to handle the effective
        // trimming of results. HybridQueryFetchWindowListener sets from to 0 again after every single-shard hybrid query phase
        // with a non-empty result, on a cache miss and on a cache hit, so the fetch uses the window it sets.
        if (isSingleShard && searchContext.from() > 0) {
            searchContext.from(0);
        }

        // Earlier we use to initiate Collector manager on the basis of concurrent search/non-concurrent search.
        // This we use to do because createHybridCollectorManager was called from HybridAggregationProcessor. But now we don't call it from
        // there.
        // 1. createHybridCollectorManager is called from HybridQueryCollectorContextSpec
        // 2. HybridQueryCollectorContextSpec is created from the DefaultQueryPhaseSearcher [searchWithCollector
        // method](https://github.com/opensearch-project/OpenSearch/blob/3.2/server/src/main/java/org/opensearch/search/query/QueryPhase.java#L441).

        // In case of concurrent search
        // 1. ConcurrentQueryPhaseSearcher extends DefaultQueryPhaseSearcher and uses its [searchWith method]
        // (https://github.com/opensearch-project/OpenSearch/blob/3.2/server/src/main/java/org/opensearch/search/query/QueryPhase.java#L425)
        // for creating QueryCollectorContextSpec.
        // 2. After loading collectors, if it is concurrent search then it gets directed to ConcurrentQueryPhaseSearcher
        // [searchWithCollector
        // method](https://github.com/opensearch-project/OpenSearch/blob/3.2/server/src/main/java/org/opensearch/search/query/ConcurrentQueryPhaseSearcher.java#L43).
        return new HybridCollectorManager(
            numDocs,
            new HitsThresholdChecker(Math.max(numDocs, trackTotalHitsUpTo)),
            searchContext.sort(),
            searchContext.searchAfter(),
            searchContext
        );
    }

    @Override
    public Collector newCollector() {
        return HybridCollectorFactory.createCollector(
            HybridCollectorFactoryDTO.builder()
                .sortAndFormats(sortAndFormats)
                .searchContext(searchContext)
                .hitsThresholdChecker(hitsThresholdChecker)
                .numHits(numHits)
                .after(after)
                .build()
        );
    }

    /**
     * Reduce the results from hybrid scores collector into a format specific for hybrid search query:
     * - start
     * - sub-query-delimiter
     * - scores
     * - stop
     * Ignore other collectors if they are present in the context
     * @param collectors collection of collectors after they has been executed and collected documents and scores
     * @return search results that can be reduced be the caller
     */
    @Override
    public ReduceableSearchResult reduce(Collection<Collector> collectors) throws IOException {
        final List<HybridSearchCollector> hybridSearchCollectors = getHybridSearchCollectors(collectors);
        if (hybridSearchCollectors.isEmpty()) {
            throw new IllegalStateException("cannot collect results of hybrid search query, there are no proper collectors");
        }
        final HybridCollectorResultsUtilParams hybridCollectorResultsUtilParams = new HybridCollectorResultsUtilParams.Builder()
            .searchContext(searchContext)
            .build();
        // distinct-groups collapse results cannot be merged across slices, so such a shard keeps the per-collector fold; the
        // reducer owns that decision (see HybridSliceResultsReducer#canMerge) and is asked before any queue is drained
        if (HybridSliceResultsReducer.canMerge(hybridCollectorResultsUtilParams, hybridSearchCollectors) == false) {
            return reduceSearchResults(getSearchResults(hybridSearchCollectors, hybridCollectorResultsUtilParams));
        }
        final TopDocsAndMaxScore topDocsAndMaxScore = new HybridSliceResultsReducer(hybridCollectorResultsUtilParams, numHits).reduce(
            hybridSearchCollectors
        );
        return (QuerySearchResult result) -> result.topDocs(topDocsAndMaxScore, hybridCollectorResultsUtilParams.getDocValueFormats());
    }

    private List<ReduceableSearchResult> getSearchResults(
        final List<HybridSearchCollector> hybridSearchCollectors,
        final HybridCollectorResultsUtilParams hybridCollectorResultsUtilParams
    ) throws IOException {
        List<ReduceableSearchResult> results = new ArrayList<>();
        for (HybridSearchCollector collector : hybridSearchCollectors) {
            HybridSearchCollectorResultUtil hybridSearchCollectorResultUtil = new HybridSearchCollectorResultUtil(
                hybridCollectorResultsUtilParams,
                collector
            );
            TopDocsAndMaxScore topDocsAndMaxScore = hybridSearchCollectorResultUtil.getTopDocsAndMaxScore();
            results.add((QuerySearchResult result) -> hybridSearchCollectorResultUtil.reduceCollectorResults(result, topDocsAndMaxScore));
        }
        return results;
    }

    private List<HybridSearchCollector> getHybridSearchCollectors(final Collection<Collector> collectors) {
        final List<HybridSearchCollector> hybridSearchCollectors = new ArrayList<>();
        for (final Collector collector : collectors) {
            if (collector instanceof MultiCollector) {
                for (final Collector sub : (((MultiCollector) collector).getCollectors())) {
                    if (isHybridNonFilteredCollector(sub)) {
                        hybridSearchCollectors.add((HybridSearchCollector) sub);
                    }
                }
            } else if (isHybridNonFilteredCollector(collector)) {
                hybridSearchCollectors.add((HybridSearchCollector) collector);
            } else if (isHybridFilteredCollector(collector)) {
                hybridSearchCollectors.add((HybridSearchCollector) ((FilteredCollector) collector).getCollector());
            }
        }
        return hybridSearchCollectors;
    }

    private boolean isHybridNonFilteredCollector(Collector collector) {
        return VALID_COLLECTOR_TYPES.stream().anyMatch(type -> type.isInstance(collector));
    }

    private boolean isHybridFilteredCollector(Collector collector) {
        return collector instanceof FilteredCollector
            && VALID_COLLECTOR_TYPES.stream().anyMatch(type -> type.isInstance(((FilteredCollector) collector).getCollector()));
    }

    private static void validateSortCriteria(SearchContext searchContext, boolean trackScores, Float minScore) {
        SortField[] sortFields = searchContext.sort().sort.getSort();
        boolean hasFieldSort = false;
        boolean hasScoreSort = false;
        int scoreSortCount = 0;
        for (SortField sortField : sortFields) {
            SortField.Type type = sortField.getType();
            if (type.equals(SortField.Type.SCORE)) {
                hasScoreSort = true;
                scoreSortCount++;
            } else {
                hasFieldSort = true;
            }
        }
        if (hasScoreSort && hasFieldSort) {
            // without collapse, the page is ordered and its search_after cursor applied by the normalization processor after
            // combination; a node from before that cannot do either, so the shape waits until every node in the cluster can
            if (searchContext.collapse() == null
                && MinClusterVersionUtil.isClusterOnOrAfterMinReqVersionForScoreAndFieldSortInHybridQuery() == false) {
                throw new IllegalArgumentException(
                    "_score sort criteria cannot be applied with any other criteria unless the query uses collapse with _score as the "
                        + "primary, descending key. Please select one sort criteria out of them."
                );
            }
            // _score may be combined with field keys only as the primary (first), descending key: the fields then break ties
            // between equal combined scores (a stable search_after cursor, a deterministic collapse group head). A field-primary
            // sort would ask for an order no sub-query can collect by, and an ascending _score would put the least relevant
            // documents first, which hybrid never collects (see HybridSearchCollapseUtil#isScorePrimaryDescendingSort).
            if (HybridSearchCollapseUtil.isScorePrimarySort(sortFields) == false) {
                throw new IllegalArgumentException("_score must be the primary sort key when combined with a field in a hybrid query");
            }
            if (HybridSearchCollapseUtil.isScorePrimaryDescendingSort(sortFields) == false) {
                throw new IllegalArgumentException("_score must be sorted descending when combined with a field in a hybrid query");
            }
        }
        // "_score" listed more than once (core keeps every sort field, so the Sort has several SCORE fields): only the first sort
        // value is replaced with the combined score, so the response would carry raw, un-normalized sub-query scores in the other
        // sort values and in _score, which core reads from the last SCORE field. This applies with and without collapse.
        if (scoreSortCount > 1) {
            throw new IllegalArgumentException(
                "Sorting a hybrid query by _score more than once is not supported; use a single \"_score\" sort criterion."
            );
        }
        // A lone "_score" sort in ascending order (SortField reverse == true; a lone descending one is the default ranking and core
        // drops it): without collapse, the sort collectors key every sub-query's queue on the summed raw score of all sub-queries
        // instead of that sub-query's own score, do not refresh the score of an entry that replaces the bottom of a queue, and the
        // shard results are merged on raw sort values, so the result would carry wrong documents and wrong scores. With collapse,
        // ascending _score is a supported shape: the collapse collectors keep each sub-query's lowest-scoring window with that
        // sub-query's own score.
        if (hasScoreSort && hasFieldSort == false && searchContext.collapse() == null && sortFields[0].getReverse()) {
            throw new IllegalArgumentException(
                "Sorting a hybrid query by _score in ascending order is not supported; hybrid results are ranked by descending "
                    + "relevance. Use \"order\": \"desc\" for _score, or sort by a field."
            );
        }
        if (trackScores && hasFieldSort) {
            throw new IllegalArgumentException(
                "Hybrid search results when sorted by any field, docId or _id, track_scores must be set to false."
            );
        }
        if (trackScores && hasScoreSort) {
            throw new IllegalArgumentException("Hybrid search results are by default sorted by _score, track_scores must be set to false.");
        }
        if (minScore != null && hasFieldSort) {
            throw new IllegalArgumentException("Hybrid search results when sorted by any field, docId or _id, min_score cannot be set.");
        }
    }

    /**
     * For collection of search results, return a single one that has results from all individual result objects.
     * @param results collection of search results
     * @return single search result that represents all results as one object
     */
    private ReduceableSearchResult reduceSearchResults(final List<ReduceableSearchResult> results) {
        return (result) -> {
            for (ReduceableSearchResult r : results) {
                // call reduce for results of each single collector, this will update top docs in query result
                r.reduce(result);
            }
        };
    }

    /**
     * Get maximum subquery results count to be collected from each shard.
     * @param searchContext search context that contains pagination depth
     * @return results size to collected
     */
    private static int getSubqueryResultsRetrievalSize(final SearchContext searchContext, final Query query) {
        assert query instanceof HybridQuery;
        HybridQuery hybridQuery = (HybridQuery) query;
        Integer paginationDepth = hybridQuery.getQueryContext().getPaginationDepth();

        // Pagination is expected to work only when pagination_depth is provided in the search request.
        if (Objects.isNull(paginationDepth) && searchContext.from() > 0) {
            throw new IllegalArgumentException(String.format(Locale.ROOT, "pagination_depth param is missing in the search request"));
        }
        // A sort by _score and a field is ordered, and its search_after cursor applied, over the combined scores of the window the
        // shards collect. A cursor taken from one page is only valid on a page computed over the same window, and the first page
        // of a walk is a request without a cursor, so the window has to be stated on every such request, exactly as it has to be
        // for from > 0. Field-sorted cursors are applied on the shard and keep their size-sized window.
        if (Objects.isNull(paginationDepth) && isScoreAndFieldSortWithoutCollapse(searchContext)) {
            throw new IllegalArgumentException(
                "pagination_depth param is missing in the search request; it is required when a hybrid query is sorted by _score "
                    + "and a field"
            );
        }

        if (Objects.nonNull(paginationDepth)) {
            return paginationDepth;
        }

        // Switch to from+size retrieval size during standard hybrid query execution where from is 0.
        return searchContext.size();
    }

    // validateSortCriteria has accepted the sort, so a _score-led one is [_score desc, field...]: core drops a lone descending
    // _score, and the rest of the _score-led sorts are rejected
    private static boolean isScoreAndFieldSortWithoutCollapse(final SearchContext searchContext) {
        return searchContext.sort() != null
            && searchContext.collapse() == null
            && HybridSearchCollapseUtil.isScorePrimarySort(searchContext.sort().sort.getSort());
    }
}
