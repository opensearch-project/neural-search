/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.processor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.search.FieldDoc;
import org.opensearch.action.search.SearchPhaseContext;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.neuralsearch.processor.collapse.CollapseDTO;
import org.opensearch.neuralsearch.processor.collapse.CollapseExecutor;
import org.opensearch.neuralsearch.processor.combination.CombineScoresDto;
import org.opensearch.neuralsearch.processor.combination.ScoreCombiner;
import org.opensearch.neuralsearch.processor.dto.ExplainDTO;
import org.opensearch.neuralsearch.processor.dto.NormalizeScoresDTO;
import org.opensearch.neuralsearch.processor.explain.CombinedExplanationDetails;
import org.opensearch.neuralsearch.processor.explain.DocIdAtSearchShard;
import org.opensearch.neuralsearch.processor.explain.ExplanationDetails;
import org.opensearch.neuralsearch.processor.explain.ExplanationPayload;
import org.opensearch.neuralsearch.processor.normalization.ScoreNormalizer;
import org.opensearch.neuralsearch.search.util.HybridSearchCollapseUtil;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.fetch.FetchSearchResult;
import org.opensearch.search.pipeline.PipelineProcessingContext;
import org.opensearch.search.query.QuerySearchResult;
import org.opensearch.search.searchafter.SearchAfterBuilder;
import org.opensearch.search.sort.SortAndFormats;

import lombok.AllArgsConstructor;
import lombok.extern.log4j.Log4j2;

import static org.opensearch.neuralsearch.plugin.NeuralSearch.EXPLANATION_RESPONSE_KEY;
import static org.opensearch.neuralsearch.search.util.HybridSearchSortUtil.evaluateSortCriteria;
import static org.opensearch.neuralsearch.search.util.HybridSearchCollapseUtil.getCollapseFieldType;
import static org.opensearch.neuralsearch.search.util.HybridSearchResultFormatUtil.getShardSortFields;

/**
 * Class abstracts steps required for score normalization and combination, this includes pre-processing of incoming data
 * and post-processing of final results
 */
@AllArgsConstructor
@Log4j2
public class NormalizationProcessorWorkflow {

    private final ScoreNormalizer scoreNormalizer;
    private final ScoreCombiner scoreCombiner;

    /**
     * Start execution of this workflow
     * @param request contains querySearchResults input data with QuerySearchResult
     * from multiple shards, fetchSearchResultOptional, normalizationTechnique technique for score normalization
     *  combinationTechnique technique for score combination, and nullable rankConstant only used in RRF technique
     */
    public void execute(final NormalizationProcessorWorkflowExecuteRequest request) {
        List<QuerySearchResult> originalQuerySearchResults = request.getQuerySearchResults();
        Optional<FetchSearchResult> fetchSearchResultOptional = request.getFetchSearchResultOptional();

        // Filter out null instance results early - these occur when:
        // 1. A shard has no matching documents (match_no_docs)
        // 2. A shard's query was rewritten to empty
        // 3. Partial reduce consumed the topDocs during batched shard processing (>512 shards)
        // We must filter these before any processing because isNull() results have topDocsAndMaxScore = null
        // and calling topDocs() on them throws IllegalStateException("topDocs already consumed")
        List<QuerySearchResult> querySearchResults = filterValidResults(originalQuerySearchResults);

        List<Integer> unprocessedDocIds = unprocessedDocIds(querySearchResults);
        Float minScore = getMinScore(request);

        // pre-process data
        log.debug("Pre-process query results");
        List<CompoundTopDocs> queryTopDocs = getQueryTopDocs(querySearchResults);

        boolean isSingleShard = getIsSingleShard(request);
        // explanations are handed to the response processor through the pipeline context
        boolean isExplainEnabled = request.isExplain() && Objects.nonNull(request.getPipelineProcessingContext());

        // explain normalization on the raw scores, before normalizeScores replaces them
        Map<DocIdAtSearchShard, ExplanationDetails> normalizationExplain = isExplainEnabled
            ? explainNormalization(request, queryTopDocs, isSingleShard)
            : Map.of();

        // Data transfer object for score normalization used to pass nullable rankConstant which is only used in RRF
        NormalizeScoresDTO normalizeScoresDTO = NormalizeScoresDTO.builder()
            .queryTopDocs(queryTopDocs)
            .normalizationTechnique(request.getNormalizationTechnique())
            .singleShard(isSingleShard)
            .build();

        // normalize
        log.debug("Do score normalization");
        scoreNormalizer.normalizeScores(normalizeScoresDTO);

        Sort sort = evaluateSortCriteria(querySearchResults, queryTopDocs);

        // explain combination on the normalized scores, the ones combineScores reads
        if (isExplainEnabled) {
            explainCombination(request, queryTopDocs, normalizationExplain, sort, minScore);
        }

        CombineScoresDto combineScoresDTO = CombineScoresDto.builder()
            .queryTopDocs(queryTopDocs)
            .scoreCombinationTechnique(request.getCombinationTechnique())
            .querySearchResults(querySearchResults)
            .sort(sort)
            .fromValueForSingleShard(getFromValueIfSingleShard(request))
            .isSingleShard(isSingleShard)
            .minScore(minScore)
            .isCollapseEnabled(request.searchPhaseContext.getRequest().source().collapse() != null)
            .searchAfterPerShard(getScoreSortedSearchAfterPerShard(request, sort, querySearchResults))
            .build();

        // combine
        log.debug("Do score combination");
        scoreCombiner.combineScores(combineScoresDTO);

        // post-process data
        log.debug("Post-process query results after score normalization and combination");
        updateOriginalQueryResults(combineScoresDTO, fetchSearchResultOptional.isPresent());
        updateOriginalFetchResults(
            querySearchResults,
            fetchSearchResultOptional,
            unprocessedDocIds,
            combineScoresDTO.getFromValueForSingleShard(),
            isZeroSizeRequest(request)
        );
    }

    private boolean isZeroSizeRequest(final NormalizationProcessorWorkflowExecuteRequest request) {
        SearchPhaseContext searchPhaseContext = request.getSearchPhaseContext();
        return Objects.nonNull(searchPhaseContext)
            && Objects.nonNull(searchPhaseContext.getRequest())
            && Objects.nonNull(searchPhaseContext.getRequest().source())
            && searchPhaseContext.getRequest().source().size() == 0;
    }

    private boolean getIsSingleShard(final NormalizationProcessorWorkflowExecuteRequest request) {
        final SearchPhaseContext searchPhaseContext = request.getSearchPhaseContext();
        return searchPhaseContext.getNumShards() == 1 || request.fetchSearchResultOptional.isEmpty() == false;
    }

    private Float getMinScore(final NormalizationProcessorWorkflowExecuteRequest request) {
        final SearchPhaseContext searchPhaseContext = request.getSearchPhaseContext();
        Float minScore = null;
        if (searchPhaseContext.getRequest() != null && searchPhaseContext.getRequest().source() != null) {
            minScore = searchPhaseContext.getRequest().source().minScore();
            validateMinScore(minScore);
        }
        return minScore;
    }

    private void validateMinScore(final Float minScore) {
        if (Objects.nonNull(minScore) && (minScore.isInfinite() || minScore.isNaN())) {
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, "min_score is invalid : [%f], must neither be Infinity nor NaN", minScore)
            );
        }
    }

    /**
     * The request's {@code search_after} cursor for every shard result, in the order of {@code querySearchResults}, when the
     * sort is led by {@code _score}; {@code null} otherwise. A {@code _score}-led cursor compares against the combined score,
     * which exists only here after normalization and combination, so the shards collected their full window and left the
     * cursor to this workflow. Each shard's cursor is typed with that shard's own sort fields and formats, as core types it on
     * a shard: the indices behind one search can map the tie-breaker field differently (e.g. integer and long). A cursor of a
     * sort that is not led by {@code _score} is not this workflow's to apply.
     */
    private List<FieldDoc> getScoreSortedSearchAfterPerShard(
        final NormalizationProcessorWorkflowExecuteRequest request,
        final Sort sort,
        final List<QuerySearchResult> querySearchResults
    ) {
        if (Objects.isNull(sort) || HybridSearchCollapseUtil.isScorePrimarySort(sort.getSort()) == false) {
            return null;
        }
        // collapse needs no check: core accepts search_after with collapse only when the sort is the collapse field alone
        Object[] searchAfter = request.getSearchPhaseContext().getRequest().source().searchAfter();
        if (Objects.isNull(searchAfter)) {
            return null;
        }
        // the same conversion core applies on a shard: each cursor value is parsed with its sort field's type and format
        List<FieldDoc> searchAfterPerShard = new ArrayList<>(querySearchResults.size());
        for (QuerySearchResult querySearchResult : querySearchResults) {
            SortAndFormats shardSortAndFormats = new SortAndFormats(
                new Sort(getShardSortFields(querySearchResult.topDocs().topDocs, sort)),
                querySearchResult.sortValueFormats()
            );
            searchAfterPerShard.add(SearchAfterBuilder.buildFieldDoc(shardSortAndFormats, searchAfter));
        }
        return searchAfterPerShard;
    }

    /**
     * Get value of from parameter when there is a single shard
     * and fetch phase is already executed
     * Ref https://github.com/opensearch-project/OpenSearch/blob/main/server/src/main/java/org/opensearch/search/SearchService.java#L715
     */
    private int getFromValueIfSingleShard(final NormalizationProcessorWorkflowExecuteRequest request) {
        final SearchPhaseContext searchPhaseContext = request.getSearchPhaseContext();
        if (getIsSingleShard(request) == false) {
            return -1;
        }
        int from = searchPhaseContext.getRequest().source().from();
        // for the initial searchRequest, it creates a default search context which sets the value of
        // from to 0 if it's -1. That's not the case with SearchPhaseContext, that's why need to
        // explicitly set to 0 for the single shard case
        // Ref:
        // https://github.com/opensearch-project/OpenSearch/blob/2.18/server/src/main/java/org/opensearch/search/DefaultSearchContext.java#L288
        if (from == -1) {
            return 0;
        }
        return from;
    }

    /**
     * Explains the normalization of the raw sub-query scores. Runs before normalizeScores: explain reads scoreDoc.score and
     * leaves it unchanged, so on already normalized scores it would explain a second normalization. Called only when
     * explain is enabled.
     * @return normalization explanations per document, never null
     */
    private Map<DocIdAtSearchShard, ExplanationDetails> explainNormalization(
        final NormalizationProcessorWorkflowExecuteRequest request,
        final List<CompoundTopDocs> queryTopDocs,
        final boolean isSingleShard
    ) {
        ExplainDTO explainDTO = ExplainDTO.builder()
            .queryTopDocs(queryTopDocs)
            .explainableTechnique(request.getNormalizationTechnique())
            .singleShard(isSingleShard)
            .build();
        return scoreNormalizer.explain(explainDTO);
    }

    /**
     * Collects explanations from the combination technique on the normalized scores, pairs them with the normalization
     * explanations and saves them into pipeline context. Later that information will be read by the response processor to
     * add it to search response. Called only when explain is enabled, so the pipeline context is not null.
     */
    private void explainCombination(
        final NormalizationProcessorWorkflowExecuteRequest request,
        final List<CompoundTopDocs> queryTopDocs,
        final Map<DocIdAtSearchShard, ExplanationDetails> normalizationExplain,
        final Sort sort,
        final Float minScore
    ) {
        // build final result object with all explain related information
        Map<SearchShard, List<ExplanationDetails>> combinationExplain = scoreCombiner.explain(
            queryTopDocs,
            request.getCombinationTechnique(),
            sort,
            minScore
        );
        Map<SearchShard, List<CombinedExplanationDetails>> combinedExplanations = new HashMap<>();
        for (Map.Entry<SearchShard, List<ExplanationDetails>> entry : combinationExplain.entrySet()) {
            List<CombinedExplanationDetails> combinedDetailsList = new ArrayList<>();
            for (ExplanationDetails explainDetail : entry.getValue()) {
                DocIdAtSearchShard docIdAtSearchShard = new DocIdAtSearchShard(explainDetail.getDocId(), entry.getKey());
                CombinedExplanationDetails combinedDetail = CombinedExplanationDetails.builder()
                    .normalizationExplanations(normalizationExplain.get(docIdAtSearchShard))
                    .combinationExplanations(explainDetail)
                    .build();
                combinedDetailsList.add(combinedDetail);
            }
            combinedExplanations.put(entry.getKey(), combinedDetailsList);
        }

        ExplanationPayload explanationPayload = ExplanationPayload.builder()
            .explainPayload(Map.of(ExplanationPayload.PayloadType.NORMALIZATION_PROCESSOR, combinedExplanations))
            .build();
        // store explain object to pipeline context
        PipelineProcessingContext pipelineProcessingContext = request.getPipelineProcessingContext();
        pipelineProcessingContext.setAttribute(EXPLANATION_RESPONSE_KEY, explanationPayload);
    }

    /**
     * Getting list of CompoundTopDocs from list of QuerySearchResult. Each CompoundTopDocs is for individual shard
     * @param querySearchResults collection of QuerySearchResult for all shards
     * @return collection of CompoundTopDocs, one object for each shard
     */
    private List<CompoundTopDocs> getQueryTopDocs(final List<QuerySearchResult> querySearchResults) {
        List<CompoundTopDocs> queryTopDocs = querySearchResults.stream()
            .filter(searchResult -> Objects.nonNull(searchResult.topDocs()))
            .map(CompoundTopDocs::new)
            .collect(Collectors.toList());
        if (queryTopDocs.size() != querySearchResults.size()) {
            throw new IllegalStateException(
                String.format(
                    Locale.ROOT,
                    "query results were not formatted correctly by the hybrid query; sizes of querySearchResults [%d] and queryTopDocs [%d] must match",
                    querySearchResults.size(),
                    queryTopDocs.size()
                )
            );
        }
        return queryTopDocs;
    }

    private void updateOriginalQueryResults(final CombineScoresDto combineScoresDTO, final boolean isFetchPhaseExecuted) {
        final List<QuerySearchResult> querySearchResults = combineScoresDTO.getQuerySearchResults();
        final List<CompoundTopDocs> queryTopDocs = getCompoundTopDocs(combineScoresDTO, querySearchResults);
        final Sort sort = combineScoresDTO.getSort();
        int totalScoreDocsCount = 0;

        if (combineScoresDTO.isCollapseEnabled()) {
            CollapseExecutor collapseExecutor = new CollapseExecutor();
            CollapseDTO collapseDTO = new CollapseDTO(
                queryTopDocs,
                querySearchResults,
                sort,
                isFetchPhaseExecuted,
                combineScoresDTO,
                getCollapseFieldType(queryTopDocs)
            );
            totalScoreDocsCount = collapseExecutor.executeCollapse(collapseDTO);
        } else {
            for (int shardIndex = 0; shardIndex < querySearchResults.size(); shardIndex++) {
                QuerySearchResult querySearchResult = querySearchResults.get(shardIndex);
                CompoundTopDocs updatedTopDocs = queryTopDocs.get(shardIndex);
                totalScoreDocsCount += updatedTopDocs.getScoreDocs().size();
                TopDocsAndMaxScore updatedTopDocsAndMaxScore = new TopDocsAndMaxScore(
                    buildTopDocs(updatedTopDocs, sort, querySearchResult),
                    NormalizationProcessorWorkflowUtil.maxScoreForShard(updatedTopDocs, sort != null)
                );
                // Fetch Phase had ran before the normalization phase, therefore update the from value in result of each shard.
                // This will ensure the trimming of the search results.
                if (isFetchPhaseExecuted) {
                    querySearchResult.from(combineScoresDTO.getFromValueForSingleShard());
                }
                querySearchResult.topDocs(updatedTopDocsAndMaxScore, querySearchResult.sortValueFormats());
            }
        }

        final int from = querySearchResults.get(0).from();
        if (from > totalScoreDocsCount) {
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, "Reached end of search result, increase pagination_depth value to see more results")
            );
        }
    }

    private List<CompoundTopDocs> getCompoundTopDocs(CombineScoresDto combineScoresDTO, List<QuerySearchResult> querySearchResults) {
        final List<CompoundTopDocs> queryTopDocs = combineScoresDTO.getQueryTopDocs();
        if (querySearchResults.size() != queryTopDocs.size()) {
            throw new IllegalStateException(
                String.format(
                    Locale.ROOT,
                    "query results were not formatted correctly by the hybrid query; sizes of querySearchResults [%d] and queryTopDocs [%d] must match",
                    querySearchResults.size(),
                    queryTopDocs.size()
                )
            );
        }
        return queryTopDocs;
    }

    /**
     * Get Top Docs on Shard
     * @param updatedTopDocs compound top docs on a shard
     * @param sort  sort criteria
     * @param querySearchResult the shard's result: the top docs keep the sort fields the shard collected with, because core
     *                          merges the shards' sorted top docs and widens a numeric sort field only when it sees the shards'
     *                          indices map it with different types
     * @return TopDocs which will be instance of TopFieldDocs  if sort is enabled.
     */
    private TopDocs buildTopDocs(CompoundTopDocs updatedTopDocs, Sort sort, QuerySearchResult querySearchResult) {
        if (sort != null) {
            return new TopFieldDocs(
                updatedTopDocs.getTotalHits(),
                updatedTopDocs.getScoreDocs().toArray(new FieldDoc[0]),
                getShardSortFields(querySearchResult.topDocs().topDocs, sort)
            );
        }
        return new TopDocs(updatedTopDocs.getTotalHits(), updatedTopDocs.getScoreDocs().toArray(new ScoreDoc[0]));
    }

    /**
     * A workaround for a single shard case, fetch has happened, and we need to update both fetch and query results
     */
    private void updateOriginalFetchResults(
        final List<QuerySearchResult> querySearchResults,
        final Optional<FetchSearchResult> fetchSearchResultOptional,
        final List<Integer> docIds,
        final int fromValueForSingleShard,
        final boolean isZeroSizeRequest
    ) {
        // A size:0 request intentionally fetches no hits. The cached query phase may still carry the hybrid candidate
        // window, but there are no fetched documents whose scores or order need to be rewritten.
        if (fetchSearchResultOptional.isEmpty() || isZeroSizeRequest) {
            return;
        }
        // fetch results have list of document content, that includes start/stop and
        // delimiter elements. list is in original order from query searcher. We need to:
        // 1. filter out start/stop and delimiter elements
        // 2. filter out duplicates from different sub-queries
        // 3. update original scores to normalized and combined values
        // 4. order scores based on normalized and combined values
        FetchSearchResult fetchSearchResult = fetchSearchResultOptional.get();
        // checking case when results are cached
        boolean requestCache = Objects.nonNull(querySearchResults)
            && !querySearchResults.isEmpty()
            && Objects.nonNull(querySearchResults.get(0).getShardSearchRequest().requestCache())
            && querySearchResults.get(0).getShardSearchRequest().requestCache();

        SearchHit[] searchHitArray = getSearchHits(docIds, fetchSearchResult, requestCache);

        // create map of docId to index of search hits. This solves (2), duplicates are from
        // delimiter and start/stop elements, they all have same valid doc_id. For this map
        // we use doc_id as a key, and all those special elements are collapsed into a single
        // key-value pair.
        Map<Integer, SearchHit> docIdToSearchHit = new HashMap<>();
        for (int i = 0; i < searchHitArray.length; i++) {
            int originalDocId = docIds.get(i);
            docIdToSearchHit.put(originalDocId, searchHitArray[i]);
        }

        QuerySearchResult querySearchResult = querySearchResults.get(0);
        TopDocs topDocs = querySearchResult.topDocs().topDocs;
        // Scenario to handle when calculating the trimmed length of updated search hits
        // When normalization process runs after fetch phase, then search hits already fetched. Therefore, use the from value sent in the
        // search request to calculate the effective length of updated search hits array.
        int trimmedLengthOfSearchHits = topDocs.scoreDocs.length - fromValueForSingleShard;
        // iterate over the normalized/combined scores, that solves (1) and (3)
        SearchHit[] updatedSearchHitArray = new SearchHit[trimmedLengthOfSearchHits];
        for (int i = 0; i < trimmedLengthOfSearchHits; i++) {
            // Read topDocs after the desired from length
            ScoreDoc scoreDoc = topDocs.scoreDocs[i + fromValueForSingleShard];
            // get fetched hit content by doc_id
            SearchHit searchHit = docIdToSearchHit.get(scoreDoc.doc);
            // update score to normalized/combined value (3)
            searchHit.score(scoreDoc.score);
            updatedSearchHitArray[i] = searchHit;
        }
        SearchHits updatedSearchHits = new SearchHits(
            updatedSearchHitArray,
            querySearchResult.getTotalHits(),
            querySearchResult.getMaxScore()
        );
        fetchSearchResult.hits(updatedSearchHits);
    }

    private SearchHit[] getSearchHits(final List<Integer> docIds, final FetchSearchResult fetchSearchResult, final boolean requestCache) {
        SearchHits searchHits = fetchSearchResult.hits();
        SearchHit[] searchHitArray = searchHits.getHits();
        // validate the both collections are of the same size
        if (Objects.isNull(searchHitArray)) {
            throw new IllegalStateException(
                "score normalization processor cannot produce final query result, fetch query phase returns empty results"
            );
        }
        // in case of cached request results of fetch and query may be different, only restriction is
        // that number of query results size is greater or equal size of fetch results
        if ((!requestCache && searchHitArray.length != docIds.size()) || requestCache && docIds.size() < searchHitArray.length) {
            throw new IllegalStateException(
                String.format(
                    Locale.ROOT,
                    "score normalization processor cannot produce final query result, the number of documents after fetch phase [%d] is different from number of documents from query phase [%d]",
                    searchHitArray.length,
                    docIds.size()
                )
            );
        }
        return searchHitArray;
    }

    private List<Integer> unprocessedDocIds(final List<QuerySearchResult> querySearchResults) {
        List<Integer> docIds = querySearchResults.isEmpty()
            ? List.of()
            : Arrays.stream(querySearchResults.get(0).topDocs().topDocs.scoreDocs)
                .map(scoreDoc -> scoreDoc.doc)
                .collect(Collectors.toList());
        return docIds;
    }

    /**
     * Filters out results that hold nothing to normalize, and refuses results that held hybrid documents this workflow can
     * no longer reach.
     *
     * <p>Dropped: a {@code null} entry, and a {@link QuerySearchResult#nullInstance() null instance} — a shard whose request
     * was built after another shard had answered and whose query could not match (core's can-match shortcut: no matching
     * documents, or a query rewritten to {@code match_none}). Such a result never held a hit.
     *
     * <p>Refused, with an explanation: a result whose topDocs a partial reduce has already consumed. Its documents are
     * already in the partially reduced TopDocs, un-normalized and still in the hybrid delimiter format, where this workflow
     * cannot rewrite them; dropping the result here would hand the final reduce a mix of normalized and raw documents at
     * HTTP 200. {@code HybridQuerySearchRequestFilter} prevents the situation for any request whose submitted top-level
     * query is a hybrid, by disabling batched reduction; it can only arise when a search-pipeline request processor
     * creates the hybrid after that filter ran, which is not a supported way to run a hybrid query.
     * @param querySearchResults the list of QuerySearchResult from all shards
     * @return the results that can be normalized
     */
    private List<QuerySearchResult> filterValidResults(final List<QuerySearchResult> querySearchResults) {
        List<QuerySearchResult> readable = querySearchResults.stream()
            .filter(searchResult -> Objects.nonNull(searchResult) && !searchResult.isNull())
            .collect(Collectors.toList());
        if (readable.stream().anyMatch(QuerySearchResult::hasConsumedTopDocs)) {
            throw new IllegalStateException(
                "hybrid query results were partially reduced before normalization and can no longer be processed. A hybrid "
                    + "query must be the request's top-level query when the request is submitted, so that batched reduction "
                    + "can be disabled for it; a search-pipeline request processor that creates or replaces the hybrid query "
                    + "is not supported"
            );
        }
        return readable;
    }
}
