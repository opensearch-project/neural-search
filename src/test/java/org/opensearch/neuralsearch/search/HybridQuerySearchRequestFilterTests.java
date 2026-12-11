/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.TotalHits;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.admin.indices.validate.query.ValidateQueryAction;
import org.opensearch.action.admin.indices.validate.query.ValidateQueryRequest;
import org.opensearch.action.admin.indices.validate.query.ValidateQueryResponse;
import org.opensearch.action.bulk.BulkAction;
import org.opensearch.action.explain.ExplainAction;
import org.opensearch.action.explain.ExplainRequest;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
import org.opensearch.neuralsearch.query.NeuralKNNQueryBuilder;
import org.opensearch.neuralsearch.query.ObservedSourceSizes;
import org.opensearch.neuralsearch.query.OpenSearchQueryTestCase;
import org.opensearch.neuralsearch.search.explain.FusedDocExplanations;
import org.opensearch.neuralsearch.search.explain.FusedFirstPassMarker;
import org.opensearch.neuralsearch.search.profile.FusedCoordinatorTimings;
import org.opensearch.neuralsearch.util.NeuralSearchClusterUtil;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.search.profile.NetworkTime;
import org.opensearch.search.profile.ProfileShardResult;
import org.opensearch.search.profile.SearchProfileShardResults;
import org.opensearch.search.profile.aggregation.AggregationProfileShardResult;
import org.opensearch.search.profile.fetch.FetchProfileShardResult;
import org.opensearch.tasks.Task;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.neuralsearch.query.FusedWindowGuardRescorerBuilder;

public class HybridQuerySearchRequestFilterTests extends OpenSearchQueryTestCase {

    /** The shape a profile entry's key has: node, index, shard. Leg labels are inserted after it. */
    private static final String SHARD_KEY = "[node][index][0]";

    private HybridQuerySearchRequestFilter filter;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        filter = new HybridQuerySearchRequestFilter();
        ObservedSourceSizes.clear();
        // No cluster service: a classic hybrid stays classic (DefaultFusion cannot decide), so the classic-root tests below keep
        // their meaning whatever an earlier test class left in the singleton. The default-fusion tests wire a cluster themselves.
        NeuralSearchClusterUtil.instance().initialize(null, null);
    }

    /**
     * A classic hybrid that no search pipeline would combine runs in fused mode with the default techniques, decided first and
     * on a copy of the request: the chain proceeds with the copy, which needs neither classic workaround — DFS is propagated to
     * the legs, batched reduction is safe — and carries the fused reporting; the caller's request is left exactly as written.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenAClassicHybridRunsWithTheDefaultFusion_thenTheChainRunsACopyWithFusedReporting() {
        initClusterWithPipelines(Map.of());
        HybridQueryBuilder submitted = new HybridQueryBuilder();
        submitted.add(new MatchQueryBuilder("field", "value"));
        submitted.add(new MatchAllQueryBuilder());
        SearchSourceBuilder submittedSource = new SearchSourceBuilder().query(submitted).explain(true);
        SearchRequest searchRequest = new SearchRequest("test_index").source(submittedSource);
        searchRequest.searchType(SearchType.DFS_QUERY_THEN_FETCH);
        searchRequest.setBatchedReduceSize(5);

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(listener, never()).onFailure(any());
        ArgumentCaptor<SearchRequest> proceeded = ArgumentCaptor.forClass(SearchRequest.class);
        ArgumentCaptor<ActionListener<ActionResponse>> wrapped = ArgumentCaptor.forClass(ActionListener.class);
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), proceeded.capture(), wrapped.capture());
        SearchRequest copy = proceeded.getValue();
        assertNotSame(searchRequest, copy);
        assertEquals(SearchType.DFS_QUERY_THEN_FETCH, copy.searchType());
        assertEquals("batched reduction is safe in fused mode", 5, copy.getBatchedReduceSize());
        HybridQueryBuilder installed = (HybridQueryBuilder) copy.source().query();
        assertNotSame(submitted, installed);
        assertEquals(Map.of(), installed.fusion());
        assertNotNull("explain attaches to the copy's query", installed.fusedExplanationConsumer());
        assertNotSame(listener, wrapped.getValue());
        // The caller's request, source and hybrid are as written.
        assertSame(submittedSource, searchRequest.source());
        assertSame(submitted, submittedSource.query());
        assertNull(submitted.fusion());
        assertNull(submitted.fusedExplanationConsumer());
        assertEquals(5, searchRequest.getBatchedReduceSize());
    }

    /** With a normalizing pipeline nothing changes: the classic hybrid keeps both classic workarounds. */
    @SuppressWarnings("unchecked")
    public void testApply_whenAPipelineCombinesTheScores_thenTheClassicWorkaroundsStillApply() {
        initClusterWithPipelines(Map.of("norm", "normalization-processor"));
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        SearchRequest searchRequest = new SearchRequest("test_index").source(new SearchSourceBuilder().query(hybridQuery));
        searchRequest.pipeline("norm");
        searchRequest.setBatchedReduceSize(5);

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);
        assertSame(hybridQuery, searchRequest.source().query());
        assertEquals(Integer.MAX_VALUE, searchRequest.getBatchedReduceSize());

        searchRequest.searchType(SearchType.DFS_QUERY_THEN_FETCH);
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);
        verify(listener).onFailure(any(IllegalArgumentException.class));
    }

    public void testApply_whenCollapseInnerHitsExpansionWrapsClassicHybrid_thenProceeds() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        BoolQueryBuilder groupQuery = QueryBuilders.boolQuery().must(hybridQuery).filter(new MatchQueryBuilder("group", "one"));
        SearchRequest searchRequest = new SearchRequest("test_index").source(new SearchSourceBuilder().query(groupQuery));
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(listener, never()).onFailure(any());
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), same(searchRequest), any());
    }

    public void testApply_whenNestedQueryWrapsClassicHybrid_thenProceeds() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("nested.field", "value"));
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(QueryBuilders.nestedQuery("nested", hybridQuery, org.apache.lucene.search.join.ScoreMode.Max))
        );
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(listener, never()).onFailure(any());
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), same(searchRequest), any());
    }

    /** Every wrapper other than a boosting negative clause is left to the shard-side check, which sees the Lucene query. */
    public void testApply_whenBoolOrBoostingPositiveWrapsClassicHybrid_thenProceeds() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        for (QueryBuilder wrapper : List.of(
            QueryBuilders.boolQuery().must(hybridQuery),
            QueryBuilders.boostingQuery(hybridQuery, new MatchAllQueryBuilder()).negativeBoost(0.5f)
        )) {
            SearchRequest searchRequest = new SearchRequest("test_index").source(new SearchSourceBuilder().query(wrapper));
            Task task = mock(Task.class);
            ActionListener<ActionResponse> listener = mock(ActionListener.class);
            ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

            filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

            verify(listener, never()).onFailure(any());
            verify(chain).proceed(eq(task), eq(SearchAction.NAME), same(searchRequest), any());
        }
    }

    public void testApply_whenBoostingNegativeContainsClassicHybrid_thenFails() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(QueryBuilders.boostingQuery(new MatchAllQueryBuilder(), hybridQuery).negativeBoost(0.5f))
        );
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
        verify(listener).onFailure(failure.capture());
        assertThat(failure.getValue().getMessage(), containsString("hybrid query must be a top level query"));
        verify(chain, never()).proceed(any(), any(), any(), any());
    }

    public void testApply_whenBoostingNegativeContainsFusedHybrid_thenProceeds() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        hybridQuery.fusion(Map.of());
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(QueryBuilders.boostingQuery(new MatchAllQueryBuilder(), hybridQuery).negativeBoost(0.5f))
        );
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(listener, never()).onFailure(any());
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), same(searchRequest), any());
    }

    /** The request's own classic hybrid is walked too: a boosting query among its sub-queries is as hidden from the shard. */
    public void testApply_whenTopLevelClassicHybridHoldsBoostingNegativeHybrid_thenFails() {
        HybridQueryBuilder innerHybrid = new HybridQueryBuilder();
        innerHybrid.add(new MatchQueryBuilder("field", "value"));
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(QueryBuilders.boostingQuery(new MatchQueryBuilder("field", "a"), innerHybrid).negativeBoost(0.5f));
        hybridQuery.add(new MatchQueryBuilder("field", "c"));
        SearchRequest searchRequest = new SearchRequest("test_index").source(new SearchSourceBuilder().query(hybridQuery));
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(listener).onFailure(any(IllegalArgumentException.class));
        verify(chain, never()).proceed(any(), any(), any(), any());
    }

    /**
     * Decided on the request as submitted, ahead of the default fusion: that would make the top-level hybrid a fused one,
     * which the walk does not descend into.
     */
    public void testApply_whenTopLevelClassicHybridRunsWithTheDefaultFusionAndHoldsBoostingNegativeHybrid_thenFails() {
        initClusterWithPipelines(Map.of());
        HybridQueryBuilder innerHybrid = new HybridQueryBuilder();
        innerHybrid.add(new MatchQueryBuilder("field", "value"));
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(QueryBuilders.boostingQuery(new MatchQueryBuilder("field", "a"), innerHybrid).negativeBoost(0.5f));
        SearchRequest searchRequest = new SearchRequest("test_index").source(new SearchSourceBuilder().query(hybridQuery));
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(listener).onFailure(any(IllegalArgumentException.class));
        verify(chain, never()).proceed(any(), any(), any(), any());
    }

    /** A classic hybrid nested in a fused one is left to the fused rewrite and its mixed-nesting message. */
    public void testApply_whenFusedHybridHoldsBoostingNegativeClassicHybrid_thenProceeds() {
        HybridQueryBuilder innerHybrid = new HybridQueryBuilder();
        innerHybrid.add(new MatchQueryBuilder("field", "value"));
        HybridQueryBuilder fusedHybrid = new HybridQueryBuilder();
        fusedHybrid.add(QueryBuilders.boostingQuery(new MatchQueryBuilder("field", "a"), innerHybrid).negativeBoost(0.5f));
        fusedHybrid.fusion(Map.of());
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(QueryBuilders.boolQuery().must(fusedHybrid))
        );
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(listener, never()).onFailure(any());
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), same(searchRequest), any());
    }

    /** _validate/query reports the query as invalid, the way core reports a query that fails its coordinator rewrite. */
    public void testApply_whenValidateQueryHasBoostingNegativeHybrid_thenInvalid() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        ValidateQueryRequest request = new ValidateQueryRequest("test_index").query(
            QueryBuilders.boostingQuery(new MatchAllQueryBuilder(), hybridQuery).negativeBoost(0.5f)
        );
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<ValidateQueryRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, ValidateQueryAction.NAME, request, listener, chain);

        ArgumentCaptor<ActionResponse> response = ArgumentCaptor.forClass(ActionResponse.class);
        verify(listener).onResponse(response.capture());
        verify(listener, never()).onFailure(any());
        verify(chain, never()).proceed(any(), any(), any(), any());
        ValidateQueryResponse validateQueryResponse = (ValidateQueryResponse) response.getValue();
        assertFalse(validateQueryResponse.isValid());
        assertEquals(1, validateQueryResponse.getQueryExplanation().size());
        assertThat(validateQueryResponse.getQueryExplanation().get(0).getError(), containsString("hybrid query must be a top level query"));
    }

    public void testApply_whenValidateQueryHasNoBoostingNegativeHybrid_thenProceeds() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        ValidateQueryRequest request = new ValidateQueryRequest("test_index").query(hybridQuery);
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<ValidateQueryRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, ValidateQueryAction.NAME, request, listener, chain);

        verify(listener, never()).onResponse(any());
        verify(chain).proceed(eq(task), eq(ValidateQueryAction.NAME), same(request), same(listener));
    }

    public void testApply_whenExplainHasBoostingNegativeHybrid_thenFails() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        ExplainRequest request = new ExplainRequest("test_index", "1").query(
            QueryBuilders.boostingQuery(new MatchAllQueryBuilder(), hybridQuery).negativeBoost(0.5f)
        );
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<ExplainRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, ExplainAction.NAME, request, listener, chain);

        ArgumentCaptor<Exception> failure = ArgumentCaptor.forClass(Exception.class);
        verify(listener).onFailure(failure.capture());
        assertTrue(failure.getValue() instanceof IllegalArgumentException);
        assertThat(failure.getValue().getMessage(), containsString("hybrid query must be a top level query"));
        verify(chain, never()).proceed(any(), any(), any(), any());
    }

    public void testApply_whenExplainHasNoBoostingNegativeHybrid_thenProceeds() {
        ExplainRequest request = new ExplainRequest("test_index", "1").query(new MatchAllQueryBuilder());
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<ExplainRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, ExplainAction.NAME, request, listener, chain);

        verify(listener, never()).onFailure(any());
        verify(chain).proceed(eq(task), eq(ExplainAction.NAME), same(request), same(listener));
    }

    /**
     * Wire NeuralSearchClusterUtil to a current-version cluster with fused mode on, holding the given pipelines (id to the one
     * phase-results processor each declares), and one index, {@code test_index}, without a default pipeline.
     */
    private static void initClusterWithPipelines(final Map<String, String> phaseResultsProcessorByPipelineId) {
        org.opensearch.cluster.service.ClusterService clusterService = mock(org.opensearch.cluster.service.ClusterService.class);
        org.opensearch.cluster.ClusterState clusterState = mock(org.opensearch.cluster.ClusterState.class);
        org.opensearch.cluster.metadata.Metadata metadata = mock(org.opensearch.cluster.metadata.Metadata.class);
        org.mockito.Mockito.when(clusterService.state()).thenReturn(clusterState);
        org.mockito.Mockito.when(clusterState.metadata()).thenReturn(metadata);
        org.mockito.Mockito.when(clusterState.getMetadata()).thenReturn(metadata);
        org.opensearch.cluster.node.DiscoveryNodes nodes = mock(org.opensearch.cluster.node.DiscoveryNodes.class);
        org.mockito.Mockito.when(clusterState.getNodes()).thenReturn(nodes);
        org.mockito.Mockito.when(nodes.getMinNodeVersion()).thenReturn(org.opensearch.Version.CURRENT);
        org.opensearch.neuralsearch.util.NeuralSearchClusterTestUtils.stubFusedModeEnabled(clusterService);
        Map<String, org.opensearch.search.pipeline.PipelineConfiguration> pipelines = new java.util.HashMap<>();
        phaseResultsProcessorByPipelineId.forEach((id, processor) -> {
            try {
                pipelines.put(
                    id,
                    new org.opensearch.search.pipeline.PipelineConfiguration(
                        id,
                        org.opensearch.core.common.bytes.BytesReference.bytes(
                            org.opensearch.common.xcontent.XContentFactory.jsonBuilder()
                                .startObject()
                                .startArray("phase_results_processors")
                                .startObject()
                                .startObject(processor)
                                .endObject()
                                .endObject()
                                .endArray()
                                .endObject()
                        ),
                        org.opensearch.core.xcontent.MediaTypeRegistry.JSON
                    )
                );
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
        org.mockito.Mockito.when(metadata.custom(org.opensearch.search.pipeline.SearchPipelineMetadata.TYPE))
            .thenReturn(new org.opensearch.search.pipeline.SearchPipelineMetadata(pipelines));
        org.opensearch.core.index.Index index = new org.opensearch.core.index.Index("test_index", "uuid");
        org.mockito.Mockito.when(metadata.index(index))
            .thenReturn(
                org.opensearch.cluster.metadata.IndexMetadata.builder("test_index")
                    .settings(
                        org.opensearch.common.settings.Settings.builder()
                            .put("index.number_of_shards", 1)
                            .put("index.number_of_replicas", 0)
                            .put("index.version.created", org.opensearch.Version.CURRENT.id)
                    )
                    .build()
            );
        org.opensearch.cluster.metadata.IndexNameExpressionResolver resolver = mock(
            org.opensearch.cluster.metadata.IndexNameExpressionResolver.class
        );
        org.mockito.Mockito.when(
            resolver.concreteIndices(any(org.opensearch.cluster.ClusterState.class), any(org.opensearch.action.IndicesRequest.class))
        ).thenReturn(new org.opensearch.core.index.Index[] { index });
        NeuralSearchClusterUtil.instance().initialize(clusterService, resolver);
    }

    public void testOrder_thenReturnsZero() {
        assertEquals(0, filter.order());
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenHybridQueryWithDfsQueryThenFetchSearchType_thenFails() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));

        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        sourceBuilder.query(hybridQuery);
        searchRequest.source(sourceBuilder);
        searchRequest.searchType(SearchType.DFS_QUERY_THEN_FETCH);

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        ArgumentCaptor<Exception> exceptionCaptor = ArgumentCaptor.forClass(Exception.class);
        verify(listener).onFailure(exceptionCaptor.capture());
        verify(chain, never()).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
        assertTrue(exceptionCaptor.getValue() instanceof IllegalArgumentException);
        assertThat(
            exceptionCaptor.getValue().getMessage(),
            containsString("hybrid query does not support search_type [dfs_query_then_fetch]")
        );
    }

    /**
     * The wiring that makes the fused rescore guard invisible to a user: a fused hybrid carrying a {@code rescore} comes
     * back from the shards with unranked documents demoted to {@code FusedWindowGuardRescorerBuilder.UNRANKED_SCORE}, and
     * this filter's response wrap maps that back to {@code 0.0} — the score those documents carry when the same request
     * has no rescore. Driven through the real listener the filter hands the chain, because the normalisation happens on
     * the response path.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenFusedHybridWithARescore_thenTheGuardSentinelIsNormalisedOutOfTheResponse() {
        HybridQueryBuilder fused = new HybridQueryBuilder();
        fused.add(new MatchQueryBuilder("field", "value"));
        fused.add(new MatchAllQueryBuilder());
        fused.fusion(new java.util.HashMap<>(java.util.Map.of("normalization", java.util.Map.of("technique", "min_max"))));

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(fused).addRescorer(new QueryRescorerBuilder(new MatchAllQueryBuilder())));

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        ArgumentCaptor<ActionListener<ActionResponse>> wrapped = ArgumentCaptor.forClass(ActionListener.class);
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), wrapped.capture());
        assertNotSame("a fused request with a rescore must get a wrapped listener", listener, wrapped.getValue());

        wrapped.getValue().onResponse(responseWithScores(FusedWindowGuardRescorerBuilder.UNRANKED_SCORE, 3.0f));

        ArgumentCaptor<ActionResponse> delivered = ArgumentCaptor.forClass(ActionResponse.class);
        verify(listener).onResponse(delivered.capture());
        SearchHit[] hits = ((SearchResponse) delivered.getValue()).getInternalResponse().hits().getHits();
        assertEquals("the sentinel must never reach a response", 0.0f, hits[0].getScore(), 0.0f);
        assertEquals("a ranked score is untouched", 3.0f, hits[1].getScore(), 0.0f);
    }

    /**
     * The guard marks every first pass it explains, including those of inner hits and {@code top_hits} buckets that ask
     * for {@code explain} on their own, so the marker has to be stripped whenever the guard was installed — not only when
     * the request itself was explained and the merger ran.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenARescoredFusedHybridIsNotExplained_thenTheFirstPassMarkerIsStillStripped() {
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(fusedHybrid()).addRescorer(new QueryRescorerBuilder(new MatchAllQueryBuilder()))
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        // An inner hit that asked for explain on its own: core folds the request's rescorers into its explanation too.
        Explanation firstPass = Explanation.match(3.0f, "first pass");
        SearchHit innerHit = new SearchHit(0, "inner", null, null);
        innerHit.explanation(FusedFirstPassMarker.mark(firstPass));
        SearchResponse response = responseWithScores(3.0f);
        response.getHits().getHits()[0].setInnerHits(
            Map.of("leg", new SearchHits(new SearchHit[] { innerHit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 3.0f))
        );

        proceeded.onResponse(response);

        ArgumentCaptor<ActionResponse> delivered = ArgumentCaptor.forClass(ActionResponse.class);
        verify(listener).onResponse(delivered.capture());
        SearchHit deliveredHit = ((SearchResponse) delivered.getValue()).getHits().getHits()[0];
        assertSame(firstPass, deliveredHit.getInnerHits().get("leg").getHits()[0].getExplanation());
    }

    /**
     * The merger runs before the strip: it is what replaces the marker on a ranked hit with the fused breakdown, so with
     * the strip first the marker would be gone and the hit would fall back to the final-score node.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenARescoredRankedHitIsExplained_thenTheMergerReplacesTheMarkerBeforeTheStrip() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(hybridQuery).explain(true).addRescorer(new QueryRescorerBuilder(new MatchAllQueryBuilder()))
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        FusedDocExplanations collected = new FusedDocExplanations();
        collected.combinationDescription("arithmetic_mean combination of:").normalizationDescription("min_max normalization of:");
        collected.addDocument(
            FusedDocExplanations.documentKey("test_index", "1", 0),
            0.75f,
            0.75f,
            List.of(new FusedDocExplanations.LegContribution(0, 0.5f, Explanation.match(2.0f, "leg")))
        );
        hybridQuery.fusedExplanationConsumer().accept(collected);
        SearchResponse response = responseWithRankedHit();
        SearchHit hit = response.getHits().getHits()[0];
        hit.score(2.75f);
        // Core's layers around the marked first pass: 0.75 x 1.0 plus 1.0 x 2.0.
        hit.explanation(
            Explanation.match(
                2.75f,
                "sum of:",
                Explanation.match(
                    0.75f,
                    "product of:",
                    FusedFirstPassMarker.mark(Explanation.match(0.75f, "first pass")),
                    Explanation.match(1.0f, "primaryWeight")
                ),
                Explanation.match(
                    2.0f,
                    "product of:",
                    Explanation.match(1.0f, "weight(text:lamp)"),
                    Explanation.match(2.0f, "secondaryWeight")
                )
            )
        );

        proceeded.onResponse(response);

        ArgumentCaptor<ActionResponse> delivered = ArgumentCaptor.forClass(ActionResponse.class);
        verify(listener).onResponse(delivered.capture());
        Explanation explanation = ((SearchResponse) delivered.getValue()).getHits().getHits()[0].getExplanation();
        assertEquals("core's rescore tree is kept", "sum of:", explanation.getDescription());
        assertEquals(
            "with the fusion where the marker was",
            "arithmetic_mean combination of:",
            explanation.getDetails()[0].getDetails()[0].getDescription()
        );
    }

    /**
     * The band is decoded before explanations are merged, so a ranked hit whose rescored score saturated into the band
     * is explained at the score the caller sees rather than at the band value.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenARescoredRankedHitSaturated_thenItsExplanationNamesTheDecodedScore() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(hybridQuery).explain(true).addRescorer(new QueryRescorerBuilder(new MatchAllQueryBuilder()))
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        FusedDocExplanations collected = new FusedDocExplanations();
        collected.combinationDescription("arithmetic_mean combination of:").normalizationDescription("min_max normalization of:");
        collected.addDocument(
            FusedDocExplanations.documentKey("test_index", "1", 0),
            0.75f,
            0.75f,
            List.of(new FusedDocExplanations.LegContribution(0, 0.5f, Explanation.match(2.0f, "leg")))
        );
        hybridQuery.fusedExplanationConsumer().accept(collected);
        SearchResponse response = responseWithRankedHit();
        SearchHit hit = response.getHits().getHits()[0];
        hit.score(FusedWindowGuardRescorerBuilder.RANKED_FLOOR);
        // What the guard's explain reports for a saturated hit: the delegates' own value, before the band was applied.
        hit.explanation(
            Explanation.match(Float.NEGATIVE_INFINITY, "sum of:", FusedFirstPassMarker.mark(Explanation.match(0.75f, "first pass")))
        );

        proceeded.onResponse(response);

        ArgumentCaptor<ActionResponse> delivered = ArgumentCaptor.forClass(ActionResponse.class);
        verify(listener).onResponse(delivered.capture());
        SearchHit decoded = ((SearchResponse) delivered.getValue()).getHits().getHits()[0];
        assertEquals(FusedWindowGuardRescorerBuilder.RANKED_FLOOR_NORMALIZED, decoded.getScore(), 0.0f);
        assertEquals(
            "the explanation names the score the caller sees",
            decoded.getScore(),
            decoded.getExplanation().getValue().floatValue(),
            0.0f
        );
        assertEquals("arithmetic_mean combination of:", decoded.getExplanation().getDetails()[0].getDescription());
    }

    /**
     * The guard is installed only for a fused hybrid that is the request's own query, so a rescore beside a nested one
     * (which the rewrite refuses) gives this filter nothing to decode or strip, and the listener is handed straight through.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenARescoredRequestNestsTheFusedHybrid_thenNoGuardIsAssumed() {
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(QueryBuilders.boolQuery().must(fusedHybrid()))
                .addRescorer(new QueryRescorerBuilder(new MatchAllQueryBuilder()))
        );
        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    /** A fused hybrid with no rescore has no sentinel to normalise, so the caller's listener is handed straight through. */
    @SuppressWarnings("unchecked")
    public void testApply_whenFusedHybridWithoutARescore_thenTheListenerIsNotWrappedForNormalisation() {
        HybridQueryBuilder fused = new HybridQueryBuilder();
        fused.add(new MatchAllQueryBuilder());
        fused.fusion(new java.util.HashMap<>(java.util.Map.of("normalization", java.util.Map.of("technique", "min_max"))));

        SearchRequest searchRequest = new SearchRequest("test_index");
        // Totals off: with them on, the one report every default fused request carries would wrap the listener for its own reason.
        searchRequest.source(new SearchSourceBuilder().query(fused).trackTotalHits(false).sort("_score")); // as above: neither the derived
                                                                                                           // total nor the fast path may
                                                                                                           // wrap the listener here

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    private SearchResponse responseWithScores(final float... scores) {
        SearchHit[] hits = new SearchHit[scores.length];
        for (int i = 0; i < scores.length; i++) {
            hits[i] = new SearchHit(i, String.valueOf(i), null, null);
            hits[i].score(scores[i]);
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(scores.length, TotalHits.Relation.EQUAL_TO), scores[0]);
        return new SearchResponse(
            new InternalSearchResponse(searchHits, null, null, null, false, null, 1),
            null,
            1,
            1,
            0,
            1L,
            new ShardSearchFailure[0],
            null,
            null
        );
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenHybridQueryWithQueryThenFetchSearchType_thenDisablesBatchedReduction() {
        // Setup
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        hybridQuery.add(new MatchAllQueryBuilder());

        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        sourceBuilder.query(hybridQuery);
        searchRequest.source(sourceBuilder);

        // Verify default batch reduce size before filter
        assertEquals(SearchRequest.DEFAULT_BATCHED_REDUCE_SIZE, searchRequest.getBatchedReduceSize());

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was changed to MAX_VALUE
        assertEquals(Integer.MAX_VALUE, searchRequest.getBatchedReduceSize());
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenHybridQueryWithCustomBatchReduceSize_thenOverridesUserConfig() {
        // Setup - user explicitly set a custom batch reduce size
        int customBatchReduceSize = 1024;

        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));

        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        sourceBuilder.query(hybridQuery);
        searchRequest.source(sourceBuilder);
        searchRequest.setBatchedReduceSize(customBatchReduceSize);

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was overridden - batched reduction is incompatible with hybrid queries
        assertEquals(Integer.MAX_VALUE, searchRequest.getBatchedReduceSize());

        // Verify chain.proceed was called
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenNonHybridQuery_thenDoesNotModifyBatchReduceSize() {
        // Setup with regular match query (not hybrid)
        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        sourceBuilder.query(new MatchQueryBuilder("field", "value"));
        searchRequest.source(sourceBuilder);

        int originalBatchReduceSize = searchRequest.getBatchedReduceSize();

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was not changed
        assertEquals(originalBatchReduceSize, searchRequest.getBatchedReduceSize());

        // Verify chain.proceed was called
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenNullSource_thenDoesNotModifyRequest() {
        // Setup with null source
        SearchRequest searchRequest = new SearchRequest("test_index");
        // source is null by default

        int originalBatchReduceSize = searchRequest.getBatchedReduceSize();

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was not changed
        assertEquals(originalBatchReduceSize, searchRequest.getBatchedReduceSize());

        // Verify chain.proceed was called
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenNullQuery_thenDoesNotModifyRequest() {
        // Setup with source but null query
        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        // query is null
        searchRequest.source(sourceBuilder);

        int originalBatchReduceSize = searchRequest.getBatchedReduceSize();

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was not changed
        assertEquals(originalBatchReduceSize, searchRequest.getBatchedReduceSize());

        // Verify chain.proceed was called
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenNonSearchAction_thenDoesNotModifyRequest() {
        // Setup with non-search action (e.g., bulk)
        BulkRequest bulkRequest = new BulkRequest();

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<BulkRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute with bulk action
        filter.apply(task, BulkAction.NAME, bulkRequest, listener, chain);

        // Verify chain.proceed was called (request passed through unchanged)
        verify(chain).proceed(eq(task), eq(BulkAction.NAME), eq(bulkRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenMatchAllQuery_thenDoesNotModifyBatchReduceSize() {
        // Setup with match_all query (not hybrid)
        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        sourceBuilder.query(new MatchAllQueryBuilder());
        searchRequest.source(sourceBuilder);

        int originalBatchReduceSize = searchRequest.getBatchedReduceSize();

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was not changed
        assertEquals(originalBatchReduceSize, searchRequest.getBatchedReduceSize());

        // Verify chain.proceed was called
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenHybridQueryWithSmallBatchReduceSize_thenOverridesUserConfig() {
        // Setup - user explicitly set batchReduceSize to a small value that would cause failures
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));

        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        sourceBuilder.query(hybridQuery);
        searchRequest.source(sourceBuilder);
        searchRequest.setBatchedReduceSize(100); // small value that would cause hybrid query to fail

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was overridden - hybrid queries don't honor this setting
        assertEquals(Integer.MAX_VALUE, searchRequest.getBatchedReduceSize());

        // Verify chain.proceed was called
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenSearchActionNameButNotSearchRequestType_thenPassesThrough() {
        // Setup - edge case where action name is SearchAction but request is not SearchRequest
        // This tests the "request instanceof SearchRequest" check
        BulkRequest bulkRequest = new BulkRequest();

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<BulkRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute with search action name but non-search request type
        // This is an edge case that shouldn't happen in normal operation but tests the instanceof check
        filter.apply(task, SearchAction.NAME, bulkRequest, listener, chain);

        // Verify chain.proceed was called (request passed through unchanged)
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(bulkRequest), eq(listener));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenEmptyHybridQuery_thenDisablesBatchedReduction() {
        // Setup - hybrid query with no sub-queries (edge case)
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        // Note: HybridQueryBuilder can exist without sub-queries

        SearchRequest searchRequest = new SearchRequest("test_index");
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder();
        sourceBuilder.query(hybridQuery);
        searchRequest.source(sourceBuilder);

        // Verify default batch reduce size before filter
        assertEquals(SearchRequest.DEFAULT_BATCHED_REDUCE_SIZE, searchRequest.getBatchedReduceSize());

        Task task = mock(Task.class);
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);

        // Execute
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);

        // Verify batch reduce size was changed to MAX_VALUE (still a hybrid query even if empty)
        assertEquals(Integer.MAX_VALUE, searchRequest.getBatchedReduceSize());
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), eq(listener));
    }

    /** Per-leg profiling attaches when the request asks for {@code profile} and carries a fused hybrid. */
    @SuppressWarnings("unchecked")
    public void testApply_whenProfiledFusedHybrid_thenLegProfilingIsAttached() {
        HybridQueryBuilder hybridQuery = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        assertNotNull("the fused hybrid must be handed somewhere to publish its leg trees", hybridQuery.legProfileConsumer());
        assertNotNull("and somewhere to publish what the coordinator itself spent", hybridQuery.fusionTimingConsumer());
        assertNotSame("and the response listener must be wrapped so those trees reach the response", listener, proceeded);
    }

    /** Without {@code profile} there is nothing to collect, so neither the query nor the listener is touched. Totals are
     *  switched off here so the one report every default request carries (see the hits.total tests) stays out of the way. */
    @SuppressWarnings("unchecked")
    public void testApply_whenFusedHybridIsNotProfiled_thenNothingIsAttached() {
        HybridQueryBuilder hybridQuery = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).trackTotalHits(false).sort("_score")); // totals off + _score
                                                                                                                 // sort: nothing to report,
                                                                                                                 // nothing the fast path
                                                                                                                 // answers

        ActionListener<ActionResponse> listener = mock(ActionListener.class);

        assertNull(hybridQuery.legProfileConsumer());
        assertNull(hybridQuery.fusionTimingConsumer());
        assertNull("and a request that cannot time out has no timeout to watch for either", hybridQuery.legTimeoutConsumer());
        assertSame(listener, proceedListener(searchRequest, listener));
    }

    /** The per-leg breakdown attaches when the request asks to be explained and the fused hybrid is its own query. */
    @SuppressWarnings("unchecked")
    public void testApply_whenAnExplainedFusedHybridIsTheRequestQuery_thenTheBreakdownIsAttached() {
        HybridQueryBuilder hybridQuery = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).explain(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        assertNotNull("the legs have to have somewhere to publish what they explained", hybridQuery.fusedExplanationConsumer());
        assertNull("explain alone collects no leg trees", hybridQuery.legProfileConsumer());
        assertNotSame("and the listener has to be wrapped for the tree to reach the response", listener, proceeded);
    }

    /**
     * A hit's explanation is one tree describing that hit's score. For a fused hybrid nested inside a container the fused
     * score is an input to the enclosing query's scoring rather than the hit's score, so replacing the tree would describe
     * the wrong thing — the request keeps core's own explanation of the query round 2 ran.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenAnExplainedFusedHybridIsNestedInTheRequestQuery_thenNothingIsAttached() {
        HybridQueryBuilder hybridQuery = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(new BoolQueryBuilder().must(hybridQuery).filter(new MatchAllQueryBuilder())).explain(true)
        );

        ActionListener<ActionResponse> listener = mock(ActionListener.class);

        assertNull("this hybrid's fused score is not the hit's score", hybridQuery.fusedExplanationConsumer());
        assertSame("and with nothing to report the listener is handed on as it came", listener, proceedListener(searchRequest, listener));
    }

    /**
     * The same reasoning, on the shape the identity check is actually written against: the finder stops at a fused hybrid,
     * so two of them found means neither can be the request's own query, and neither may claim the hit's score.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenTwoExplainedFusedHybridsAreSiblings_thenNothingIsAttached() {
        HybridQueryBuilder first = fusedHybrid();
        HybridQueryBuilder second = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(new BoolQueryBuilder().should(first).should(second)).explain(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        proceedListener(searchRequest, listener);

        assertNull(first.fusedExplanationConsumer());
        assertNull("neither sibling's fused score is the hit's score", second.fusedExplanationConsumer());
    }

    /**
     * {@code explain} writes onto the response's hits while {@code profile} replaces the response around them, so asking for
     * both has to yield both — that outcome is what this pins.
     *
     * <p>It does not pin the order, and cannot: the mergers run profile-first, so the explanation is written onto whatever
     * hits the rebuilt response carries, and a rebuild that copied them would receive the write on the copies and still
     * pass here. What makes the order safe is that the profile rebuild passes {@code SearchHits} through by reference,
     * which is pinned where it belongs, by the {@code assertSame} in {@code FusedLegProfileMergerTests}.
     */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenExplainedAndProfiled_thenTheResponseCarriesBoth() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true).explain(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.legProfileConsumer().accept(0, Map.of(SHARD_KEY, legProfile()));

        FusedDocExplanations collected = new FusedDocExplanations();
        collected.combinationDescription("arithmetic_mean combination of:").normalizationDescription("min_max normalization of:");
        collected.addDocument(
            FusedDocExplanations.documentKey("test_index", "1", 0),
            0.75f,
            0.75f,
            List.of(new FusedDocExplanations.LegContribution(0, 0.5f, Explanation.match(2.0f, "leg")))
        );
        hybridQuery.fusedExplanationConsumer().accept(collected);

        SearchResponse merged = merge(proceeded, listener, responseWithRankedHit());

        assertEquals(Set.of(SHARD_KEY + "[fused:hybrid_0.leg_0]"), merged.getProfileResults().keySet());
        Explanation explanation = merged.getHits().getHits()[0].getExplanation();
        assertNotNull("the breakdown must survive the rebuild the profile section needed", explanation);
        assertEquals("arithmetic_mean combination of:", explanation.getDescription());
    }

    /**
     * A soft {@code timeout} is reported whether or not the request asked for a diagnostic: a truncated leg narrows the
     * window the ranking comes out of, which is part of the answer rather than part of the instrumentation.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenAFusedHybridRequestSetsATimeout_thenTheTimeoutReportAttachesWithoutProfiling() {
        HybridQueryBuilder hybridQuery = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).timeout(TimeValue.timeValueMillis(50)));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        assertNotNull("a leg can be cut short, so it must have somewhere to say so", hybridQuery.legTimeoutConsumer());
        assertNull("without profile there are still no leg trees to collect", hybridQuery.legProfileConsumer());
        assertNotSame("and the listener has to be wrapped for the flag to reach the response", listener, proceeded);
    }

    /** The flag the truncation sets is the response's own {@code timed_out}, on a request that asked for nothing else. */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenALegTimedOut_thenTheResponseSaysSo() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).timeout(TimeValue.timeValueMillis(50)));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.legTimeoutConsumer().accept(true);

        SearchResponse merged = merge(proceeded, listener, responseWithoutProfile());

        assertTrue("the fusion ranked an incomplete candidate set, and the client has to be able to tell", merged.isTimedOut());
        assertTrue("and an unprofiled request must not grow a profile section on the way", merged.getProfileResults().isEmpty());
    }

    /** The overwhelmingly common case: the timeout was set, no leg hit it, and the response is handed back as it came. */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenNoLegTimedOut_thenTheResponseIsNotRebuilt() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).timeout(TimeValue.timeValueMillis(50)));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.legTimeoutConsumer().accept(false);

        SearchResponse response = responseWithoutProfile();
        assertSame("nothing to report means nothing to rebuild", response, merge(proceeded, listener, response));
    }

    /**
     * Round 2 can time out on its own, entirely apart from the legs. The response's own flag is therefore an input to the
     * OR rather than something the fused report overwrites, and a fan-out that all completed must not clear it.
     */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenRoundTwoTimedOutButNoLegDid_thenTheFlagIsNotCleared() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).timeout(TimeValue.timeValueMillis(50)));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.legTimeoutConsumer().accept(false);

        SearchResponse merged = merge(proceeded, listener, response(null, true));

        assertTrue("the search's own truncation is not the fused report's to undo", merged.isTimedOut());
    }

    /** Two reports on one request are one rebuild, so asking for both must not cost either of them. */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenProfiledAndALegTimedOut_thenOneResponseCarriesBoth() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true).timeout(TimeValue.timeValueMillis(50)));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.legProfileConsumer().accept(1, Map.of(SHARD_KEY, legProfile()));
        hybridQuery.legTimeoutConsumer().accept(true);

        SearchResponse merged = merge(proceeded, listener, responseWithProfile(Map.of(SHARD_KEY, legProfile())));

        assertTrue(merged.isTimedOut());
        assertEquals(Set.of(SHARD_KEY + "[fused:rewrite]", SHARD_KEY + "[fused:hybrid_0.leg_1]"), merged.getProfileResults().keySet());
    }

    /** One truncated hybrid makes the whole answer incomplete, so a completed sibling must not talk it back down. */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenOnlyOneOfTwoFusedHybridsTimedOut_thenTheResponseStillSaysSo() {
        HybridQueryBuilder first = fusedHybrid();
        HybridQueryBuilder second = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(new BoolQueryBuilder().should(first).should(second)).timeout(TimeValue.timeValueMillis(50))
        );

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        first.legTimeoutConsumer().accept(true);
        second.legTimeoutConsumer().accept(false);

        assertTrue(merge(proceeded, listener, responseWithoutProfile()).isTimedOut());
    }

    /** A classic hybrid's sub-queries run inside the search phases, where core's own counters already see a timeout. */
    @SuppressWarnings("unchecked")
    public void testApply_whenAClassicHybridRequestSetsATimeout_thenNothingIsAttached() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).timeout(TimeValue.timeValueMillis(50)));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);

        assertSame("a classic hybrid times out as it always has", listener, proceedListener(searchRequest, listener));
        assertNull(hybridQuery.legTimeoutConsumer());
    }

    /**
     * The precondition of this seam, stated as a test. An ActionFilter runs <b>before</b> search request processors, so it
     * only ever sees the query as it arrived. A processor that <i>replaces</i> the query rather than mutating it — as
     * {@code AgenticQueryTranslatorProcessor} does — therefore produces a fused hybrid the filter never walked: leg
     * profiling silently does not attach, and the response carries round 2 only. Nothing breaks, the request still answers
     * correctly, the per-leg detail is simply missing.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenAProcessorCreatesTheFusedHybridAfterTheFilter_thenLegProfilingDoesNotAttach() {
        SearchRequest searchRequest = new SearchRequest("test_index");
        // What the user sent: no hybrid anywhere in it, but profiling asked for.
        searchRequest.source(new SearchSourceBuilder().query(new MatchQueryBuilder("field", "value")).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        assertSame("no hybrid was there to attach to", listener, proceeded);

        // What a request processor then does, downstream of every ActionFilter.
        HybridQueryBuilder createdByProcessor = fusedHybrid();
        searchRequest.source().query(createdByProcessor);

        assertNull("the filter cannot reach a hybrid that did not exist when it ran", createdByProcessor.legProfileConsumer());
    }

    /** A fused hybrid nested below the top level is still found: the finder walks the whole tree, not just the root. */
    @SuppressWarnings("unchecked")
    public void testApply_whenProfiledFusedHybridIsNested_thenLegProfilingIsAttached() {
        HybridQueryBuilder hybridQuery = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(new BoolQueryBuilder().must(hybridQuery).filter(new MatchAllQueryBuilder())).profile(true)
        );

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        assertNotNull(hybridQuery.legProfileConsumer());
        assertNotSame(listener, proceeded);
    }

    /** A classic hybrid has no legs to profile, so a profiled classic request is left exactly as it arrives. */
    @SuppressWarnings("unchecked")
    public void testApply_whenClassicHybridIsProfiled_thenNothingIsAttached() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);

        assertSame("a classic hybrid profiles as it always has", listener, proceedListener(searchRequest, listener));
        assertNull(hybridQuery.legProfileConsumer());
        assertEquals(
            "and the classic-only batched-reduce workaround still applies",
            Integer.MAX_VALUE,
            searchRequest.getBatchedReduceSize()
        );
    }

    /**
     * Only search actions are touched. Nothing else carries a {@link SearchRequest} today, but the gate is what keeps a
     * future action that does from having its listener silently wrapped by this filter.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenTheActionIsNotSearch_thenTheListenerIsNotWrapped() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);
        filter.apply(mock(Task.class), "indices:data/read/some_other_action", searchRequest, listener, chain);

        assertNull(hybridQuery.legProfileConsumer());
        verify(chain).proceed(any(), eq("indices:data/read/some_other_action"), eq(searchRequest), eq(listener));
    }

    /** Sibling fused hybrids are numbered in walk order, so their legs stay apart in the merged profile section. */
    @SuppressWarnings("unchecked")
    public void testApply_whenTwoFusedHybridsAreSiblings_thenTheirLegsAreLabelledApart() {
        HybridQueryBuilder first = fusedHybrid();
        HybridQueryBuilder second = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(new BoolQueryBuilder().should(first).should(second)).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        first.legProfileConsumer().accept(0, Map.of(SHARD_KEY, legProfile()));
        second.legProfileConsumer().accept(0, Map.of(SHARD_KEY, legProfile()));

        assertEquals(
            Set.of(SHARD_KEY + "[fused:hybrid_0.leg_0]", SHARD_KEY + "[fused:hybrid_1.leg_0]"),
            merge(proceeded, listener, responseWithoutProfile()).getProfileResults().keySet()
        );
    }

    /**
     * A fused hybrid below another one is a leg of it, and a leg sub-search re-enters this filter and numbers its own legs
     * from {@code hybrid_0}. So the outer walk must stop at the outer hybrid: numbering the inner one too would burn an
     * index nothing ever emits, and would hand the same builder two consumers on the paths where the leg is not copied.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenAFusedHybridIsNestedInAFusedHybrid_thenOnlyTheOuterOneIsNumbered() {
        HybridQueryBuilder inner = fusedHybrid();
        HybridQueryBuilder outer = new HybridQueryBuilder();
        outer.add(inner);
        outer.add(new MatchAllQueryBuilder());
        outer.fusion(Map.of("window_size", 10));

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(outer).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        proceedListener(searchRequest, listener);

        assertNotNull("the hybrid this request fans out is numbered", outer.legProfileConsumer());
        assertNull("the one below it labels itself, from its own leg sub-search", inner.legProfileConsumer());
    }

    /**
     * A classic hybrid is walked through rather than stopped at, since it fans nothing out. This pins only the walk, which runs
     * before the rewrite: the rewrite then refuses a fused hybrid nested in a classic one.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenAFusedHybridIsNestedInAClassicHybrid_thenItIsStillFound() {
        HybridQueryBuilder fused = fusedHybrid();
        HybridQueryBuilder classic = new HybridQueryBuilder();
        classic.add(fused);

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(classic).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        proceedListener(searchRequest, listener);

        assertNotNull(fused.legProfileConsumer());
        assertNull("and the classic wrapper has no legs of its own to profile", classic.legProfileConsumer());
    }

    /**
     * {@code neural_knn} exposes nothing to {@code visit}; the walk reads its filter, so a fused hybrid there is found. A
     * {@code neural} leg runs resolved, as a {@code neural_knn}, and its leg sub-search re-enters this filter with it.
     */
    @SuppressWarnings("unchecked")
    public void testApply_whenAFusedHybridIsInANeuralKnnFilter_thenItIsFound() {
        HybridQueryBuilder fused = fusedHybrid();
        NeuralKNNQueryBuilder neuralKnn = NeuralKNNQueryBuilder.builder()
            .fieldName("embedding")
            .vector(new float[] { 1f, 2f })
            .k(10)
            .filter(fused)
            .build();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(neuralKnn).profile(true));

        proceedListener(searchRequest, mock(ActionListener.class));

        assertNotNull(fused.legProfileConsumer());
    }

    /** The response the user gets carries the leg trees, with round 2 relabelled so it cannot read as the user's query. */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenTheResponseComesBack_thenLegTreesAreMergedIntoIt() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.legProfileConsumer().accept(1, Map.of(SHARD_KEY, legProfile()));

        SearchResponse merged = merge(proceeded, listener, responseWithProfile(Map.of(SHARD_KEY, legProfile())));

        assertEquals(Set.of(SHARD_KEY + "[fused:rewrite]", SHARD_KEY + "[fused:hybrid_0.leg_1]"), merged.getProfileResults().keySet());
    }

    /**
     * The two consumers a hybrid is handed have to name it the same way, or the fan-out cost and the legs it paid for would
     * read as belonging to different queries. Asserted through the merged response, which is where the labels are visible.
     */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenTheResponseComesBack_thenTheCoordinatorEntryShareTheHybridsLabel() {
        HybridQueryBuilder first = fusedHybrid();
        HybridQueryBuilder second = fusedHybrid();

        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(new BoolQueryBuilder().should(first).should(second)).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        first.legProfileConsumer().accept(0, Map.of(SHARD_KEY, legProfile()));
        first.fusionTimingConsumer().accept(new FusedCoordinatorTimings());
        second.fusionTimingConsumer().accept(new FusedCoordinatorTimings());

        assertEquals(
            Set.of(SHARD_KEY + "[fused:hybrid_0.leg_0]", "[coordinator][fused:hybrid_0]", "[coordinator][fused:hybrid_1]"),
            merge(proceeded, listener, responseWithoutProfile()).getProfileResults().keySet()
        );
    }

    /** Nothing else the chain can answer with is a search response, so anything else is handed on untouched. */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenTheResponseIsNotASearchResponse_thenItIsPassedThrough() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.legProfileConsumer().accept(0, Map.of(SHARD_KEY, legProfile()));

        ActionResponse notASearchResponse = mock(ActionResponse.class);
        proceeded.onResponse(notASearchResponse);

        verify(listener).onResponse(same(notASearchResponse));
    }

    /** A failure is the search's own and must arrive unchanged — there is no response to merge into. */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenTheSearchFails_thenTheFailureIsForwarded() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).profile(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        IllegalStateException failure = new IllegalStateException("leg fan-out failed");
        proceeded.onFailure(failure);

        verify(listener).onFailure(same(failure));
        verify(listener, never()).onResponse(any());
    }

    private HybridQueryBuilder fusedHybrid() {
        HybridQueryBuilder hybridQuery = new HybridQueryBuilder();
        hybridQuery.add(new MatchQueryBuilder("field", "value"));
        hybridQuery.add(new MatchAllQueryBuilder());
        hybridQuery.fusion(Map.of("window_size", 10));
        return hybridQuery;
    }

    /** Feeds {@code response} to the wrapped listener and returns what the caller's own listener was handed. */
    @SuppressWarnings("unchecked")
    private SearchResponse merge(
        final ActionListener<ActionResponse> proceeded,
        final ActionListener<ActionResponse> listener,
        final SearchResponse response
    ) {
        proceeded.onResponse(response);
        ArgumentCaptor<ActionResponse> captor = ArgumentCaptor.forClass(ActionResponse.class);
        verify(listener).onResponse(captor.capture());
        return (SearchResponse) captor.getValue();
    }

    private static ProfileShardResult legProfile() {
        return new ProfileShardResult(
            List.of(),
            new AggregationProfileShardResult(List.of()),
            new FetchProfileShardResult(List.of()),
            new NetworkTime(0, 0)
        );
    }

    private static SearchResponse responseWithoutProfile() {
        return responseWithProfile(null);
    }

    private static SearchResponse responseWithProfile(final Map<String, ProfileShardResult> profiles) {
        return response(profiles, false);
    }

    /** A response as the search phases built it, carrying the given profile section and its own {@code timed_out}. */
    private static SearchResponse response(final Map<String, ProfileShardResult> profiles, final boolean timedOut) {
        InternalSearchResponse sections = new InternalSearchResponse(
            SearchHits.empty(),
            InternalAggregations.EMPTY,
            null,
            Objects.isNull(profiles) ? null : new SearchProfileShardResults(profiles),
            timedOut,
            null,
            1
        );
        return new SearchResponse(sections, null, 1, 1, 0, 3L, ShardSearchFailure.EMPTY_ARRAY, SearchResponse.Clusters.EMPTY);
    }

    /** A profiled response carrying one hit, for the reports that write onto the hits rather than around them. */
    private static SearchResponse responseWithRankedHit() {
        SearchHit hit = new SearchHit(0, "1", null, null);
        // The shard target is what gives a hit its _index, which is half of the key the breakdown is correlated by.
        hit.shard(new SearchShardTarget("node", new ShardId("test_index", "test_index-uuid", 0), null, OriginalIndices.NONE));
        hit.score(0.75f);
        SearchHits hits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 0.75f);
        InternalSearchResponse sections = new InternalSearchResponse(
            hits,
            InternalAggregations.EMPTY,
            null,
            new SearchProfileShardResults(Map.of()),
            false,
            null,
            1
        );
        return new SearchResponse(sections, null, 1, 1, 0, 3L, ShardSearchFailure.EMPTY_ARRAY, SearchResponse.Clusters.EMPTY);
    }

    /** Runs the filter and returns the listener it handed down the chain. */
    @SuppressWarnings("unchecked")
    private ActionListener<ActionResponse> proceedListener(
        final SearchRequest searchRequest,
        final ActionListener<ActionResponse> listener
    ) {
        Task task = mock(Task.class);
        ActionFilterChain<SearchRequest, ActionResponse> chain = mock(ActionFilterChain.class);
        filter.apply(task, SearchAction.NAME, searchRequest, listener, chain);
        ArgumentCaptor<ActionListener<ActionResponse>> captor = ArgumentCaptor.forClass(ActionListener.class);
        verify(chain).proceed(eq(task), eq(SearchAction.NAME), eq(searchRequest), captor.capture());
        return captor.getValue();
    }

    // ---- a fused page ends at the ranked documents ----

    /** The ranked hit of {@link #responseWithRankedHit} plus one Tail-only document at score 0 behind it. */
    private static SearchResponse responseWithRankedHitAndTailFiller() {
        SearchResponse ranked = responseWithRankedHit();
        SearchHit filler = new SearchHit(1, "tail-only", null, null);
        filler.shard(new SearchShardTarget("node", new ShardId("test_index", "test_index-uuid", 0), null, OriginalIndices.NONE));
        filler.score(0.0f);
        SearchHits hits = new SearchHits(
            new SearchHit[] { ranked.getHits().getHits()[0], filler },
            new TotalHits(40, TotalHits.Relation.EQUAL_TO),
            0.75f
        );
        InternalSearchResponse sections = new InternalSearchResponse(
            hits,
            InternalAggregations.EMPTY,
            null,
            new SearchProfileShardResults(Map.of()),
            false,
            null,
            1
        );
        return new SearchResponse(sections, null, 1, 1, 0, 3L, ShardSearchFailure.EMPTY_ARRAY, SearchResponse.Clusters.EMPTY);
    }

    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenTheRankedWindowWasPublished_thenThePageKeepsOnlyTheRankedHits() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index").source(new SearchSourceBuilder().query(hybridQuery));
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        assertNotNull(hybridQuery.fusedRankedPageConsumer());
        hybridQuery.fusedRankedPageConsumer().accept(new String[] { "test_index" }, new String[] { "1" });

        SearchResponse merged = merge(proceeded, listener, responseWithRankedHitAndTailFiller());

        assertEquals(1, merged.getHits().getHits().length);
        assertEquals("1", merged.getHits().getHits()[0].getId());
        assertEquals("the total still counts the whole match set", 40L, merged.getHits().getTotalHits().value());
    }

    public void testApply_whenThePageIsTheFusedRankingAndMayHoldTheTail_thenTheRankedPageConsumerAttaches() {
        for (SearchSourceBuilder source : List.of(
            new SearchSourceBuilder(),
            new SearchSourceBuilder().trackTotalHits(true),
            new SearchSourceBuilder().trackTotalHits(false)
                .aggregation(org.opensearch.search.aggregations.AggregationBuilders.terms("t").field("f")),
            new SearchSourceBuilder().sort("_score").sort("price")
        )) {
            HybridQueryBuilder hybridQuery = fusedHybrid();
            ActionListener<ActionResponse> listener = mock(ActionListener.class);
            ActionListener<ActionResponse> proceeded = proceedListener(
                new SearchRequest("test_index").source(source.query(hybridQuery)),
                listener
            );
            assertNotNull(source.toString(), hybridQuery.fusedRankedPageConsumer());
            assertNotSame(source.toString(), listener, proceeded);
        }
    }

    public void testApply_whenThePageCannotHoldTailOnlyDocuments_thenNoRankedPageConsumerAttaches() {
        // A field sort is not the fused ranking, a nested hybrid's hits are scored by the enclosing query, and a Top-only
        // shape (totals off, nothing else that keeps the Tail) has no Tail-only document to drop.
        for (SearchSourceBuilder source : List.of(
            new SearchSourceBuilder().query(fusedHybrid()).sort("rank"),
            new SearchSourceBuilder().query(new BoolQueryBuilder().must(fusedHybrid())),
            new SearchSourceBuilder().query(fusedHybrid()).trackTotalHits(false)
        )) {
            HybridQueryBuilder hybridQuery = source.query() instanceof HybridQueryBuilder
                ? (HybridQueryBuilder) source.query()
                : (HybridQueryBuilder) ((BoolQueryBuilder) source.query()).must().get(0);
            proceedListener(new SearchRequest("test_index").source(source), mock(ActionListener.class));
            assertNull(source.toString(), hybridQuery.fusedRankedPageConsumer());
        }
    }

    // ---- hits.total derived from the legs ----

    public void testApply_whenTheRequestQueryIsAFusedHybridWantingTotalsBeyondTheWindow_thenTheTotalsConsumerAttaches() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        assertNotNull(
            "default totals reach past the window, so the legs' count needs somewhere to go",
            hybridQuery.fusedTotalHitsConsumer()
        );
        assertNotSame("and the listener has to be wrapped for it to reach the response", listener, proceeded);
    }

    public void testApply_whenTotalsAreDisabledOrExact_thenNoTotalsConsumerAttaches() {
        for (SearchSourceBuilder source : List.of(
            new SearchSourceBuilder().trackTotalHits(false),
            new SearchSourceBuilder().trackTotalHits(true)
        )) {
            HybridQueryBuilder hybridQuery = fusedHybrid();
            SearchRequest searchRequest = new SearchRequest("test_index").source(source.query(hybridQuery));
            ActionListener<ActionResponse> listener = mock(ActionListener.class);
            ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
            assertNull(source.toString(), hybridQuery.fusedTotalHitsConsumer());
            if (source.trackTotalHitsUpTo() == SearchContext.TRACK_TOTAL_HITS_ACCURATE) {
                // Exact totals rule out the fast path too, but they keep the Tail, so the page has to be kept to the ranking.
                assertNotNull(hybridQuery.fusedRankedPageConsumer());
                assertNotSame(listener, proceeded);
            } else {
                assertNotNull(
                    "totals off is the fast path's own shape: the hits consumer attaches instead",
                    hybridQuery.fusedHitsConsumer()
                );
            }
        }
    }

    public void testApply_whenTheFusedHybridIsNested_thenNoTotalsConsumerAttaches() {
        // Nested, the legs' union is not what the enclosing clause counts — the Tail must stay, so nothing is attached.
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(new BoolQueryBuilder().must(hybridQuery).filter(new MatchAllQueryBuilder())));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);

        assertNull(hybridQuery.fusedTotalHitsConsumer());
        assertSame(listener, proceeded);
    }

    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenATotalWasDerived_thenItReplacesRoundTwosOwn() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery));
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.fusedTotalHitsConsumer().accept(new TotalHits(10_000, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));

        SearchResponse merged = merge(proceeded, listener, responseWithRankedHit());

        assertEquals(10_000L, merged.getHits().getTotalHits().value());
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, merged.getHits().getTotalHits().relation());
        assertEquals("the hits themselves are untouched", 1, merged.getHits().getHits().length);
    }

    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenNoTotalWasDerived_thenTheResponseIsNotRebuilt() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery));
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.fusedTotalHitsConsumer().accept(null);

        SearchResponse response = responseWithRankedHit();
        assertSame("the Tail was kept, round 2's total is the right one", response, merge(proceeded, listener, response));
    }

    /**
     * {@code explain} is deliberately not a Tail trigger, so an explained request can also be the one whose total the legs
     * derived — and then two rebuilders run over one response. This pins that the response carries both.
     *
     * <p>It does not pin the order, and measurement says so: swapping the two merges leaves this test passing, because
     * {@code FusedTotalHitsMerger} constructs its {@code SearchHits} around the very same {@code SearchHit} instances, so an
     * explanation written after it still lands on the hits the caller sees. What makes the order safe is that
     * pass-by-reference, and it is pinned where it belongs — the {@code assertSame} in {@code FusedTotalHitsMergerTests}.
     */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenExplainedAndATotalWasDerived_thenTheResponseCarriesBoth() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).explain(true));

        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        assertNotNull("explain does not keep the Tail, so the legs may still prove the count", hybridQuery.fusedTotalHitsConsumer());

        FusedDocExplanations collected = new FusedDocExplanations();
        collected.combinationDescription("arithmetic_mean combination of:").normalizationDescription("min_max normalization of:");
        collected.addDocument(
            FusedDocExplanations.documentKey("test_index", "1", 0),
            0.75f,
            0.75f,
            List.of(new FusedDocExplanations.LegContribution(0, 0.5f, Explanation.match(2.0f, "leg")))
        );
        hybridQuery.fusedExplanationConsumer().accept(collected);
        hybridQuery.fusedTotalHitsConsumer().accept(new TotalHits(10_000, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));

        SearchResponse merged = merge(proceeded, listener, responseWithRankedHit());

        assertEquals("the derived total survives the explanation rebuild", 10_000L, merged.getHits().getTotalHits().value());
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, merged.getHits().getTotalHits().relation());
        Explanation explanation = merged.getHits().getHits()[0].getExplanation();
        assertNotNull("and the breakdown survives the totals rebuild", explanation);
        assertEquals("arithmetic_mean combination of:", explanation.getDescription());
    }

    public void testApply_whenTheRequestShapeKeepsTheTailAnyway_thenNoTotalsConsumerAttaches() {
        // Aggregations, highlight, field sort, _score asc, collapse, search_after, min_score: the Tail stays whatever the legs
        // count, so nothing is attached — and, downstream, the legs are not asked to count for nothing.
        List<SearchSourceBuilder> shapes = List.of(
            new SearchSourceBuilder().aggregation(org.opensearch.search.aggregations.AggregationBuilders.terms("t").field("f")),
            new SearchSourceBuilder().highlighter(new org.opensearch.search.fetch.subphase.highlight.HighlightBuilder().field("f")),
            new SearchSourceBuilder().sort("price"),
            new SearchSourceBuilder().sort("_score", org.opensearch.search.sort.SortOrder.ASC),
            new SearchSourceBuilder().collapse(new org.opensearch.search.collapse.CollapseBuilder("grp")),
            new SearchSourceBuilder().searchAfter(new Object[] { 1 }),
            new SearchSourceBuilder().minScore(0.1f)
        );
        for (SearchSourceBuilder shape : shapes) {
            HybridQueryBuilder hybridQuery = fusedHybrid();
            SearchRequest searchRequest = new SearchRequest("test_index").source(shape.query(hybridQuery));
            ActionListener<ActionResponse> listener = mock(ActionListener.class);
            ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
            assertNull(shape.toString(), hybridQuery.fusedTotalHitsConsumer());
            // The Tail stays, so a shape that pages the fused ranking still gets its page kept to it; one that does not
            // (a field sort, _score ascending) has nothing attached at all.
            if (HybridQueryBuilder.requestPagesTheFusedRanking(shape)) {
                assertNotNull(shape.toString(), hybridQuery.fusedRankedPageConsumer());
                assertNotSame(shape.toString(), listener, proceeded);
            } else {
                assertNull(shape.toString(), hybridQuery.fusedRankedPageConsumer());
                assertSame(shape.toString(), listener, proceeded);
            }
        }
    }

    public void testApply_whenTheRootIsNotAFusedHybrid_thenNoTotalsConsumerAttaches() {
        // a classic hybrid (no fusion block) and a non-hybrid root, both with default totals: nothing to derive
        HybridQueryBuilder classic = new HybridQueryBuilder();
        classic.add(new MatchAllQueryBuilder());
        for (SearchSourceBuilder source : List.of(
            new SearchSourceBuilder().query(classic),
            new SearchSourceBuilder().query(new MatchAllQueryBuilder())
        )) {
            ActionListener<ActionResponse> listener = mock(ActionListener.class);
            assertSame(source.toString(), listener, proceedListener(new SearchRequest("test_index").source(source), listener));
        }
        assertNull(classic.fusedTotalHitsConsumer());
    }

    public void testApply_whenAnIntegerThresholdIsSet_thenTheTotalsConsumerAttaches() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(hybridQuery).trackTotalHitsUpTo(500)
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        assertNotSame(listener, proceedListener(searchRequest, listener));
        assertNotNull(hybridQuery.fusedTotalHitsConsumer());
    }

    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenWrappedForATimeoutOnly_thenNoTotalIsTouched() {
        // totals off, timeout set: the listener is wrapped for the timeout report alone, and the totals step is a no-op
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(new SearchSourceBuilder().query(hybridQuery).trackTotalHits(false).timeout(TimeValue.timeValueMillis(50)));
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        assertNull(hybridQuery.fusedTotalHitsConsumer());
        hybridQuery.legTimeoutConsumer().accept(false);
        SearchResponse response = responseWithRankedHit();
        assertSame(response, merge(proceeded, listener, response));
    }

    @SuppressWarnings("unchecked")
    public void testApply_whenRescoredWithTotalsOff_thenWrappedForTheSentinelAloneAndNoTotalsConsumerAttaches() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index");
        searchRequest.source(
            new SearchSourceBuilder().query(hybridQuery)
                .trackTotalHits(false)
                .addRescorer(new org.opensearch.search.rescore.QueryRescorerBuilder(new MatchAllQueryBuilder()))
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        assertNotSame("the sentinel normalisation wraps the listener", listener, proceeded);
        assertNull("but there is no count to derive", hybridQuery.fusedTotalHitsConsumer());
    }
    // ---- fast path: hits assembled from the legs ----

    public void testApply_whenTheRequestShapeAllowsTheFastPath_thenTheHitsConsumerAttaches() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(hybridQuery).trackTotalHits(false)
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        assertNotNull(hybridQuery.fusedHitsConsumer());
        assertNotSame(listener, proceeded);
    }

    public void testApply_whenTheRequestShapeNeedsRoundTwo_thenNoHitsConsumerAttaches() {
        List<SearchSourceBuilder> shapes = List.of(
            new SearchSourceBuilder().trackTotalHits(false).sort("_score"),
            new SearchSourceBuilder().trackTotalHits(false).profile(true),
            new SearchSourceBuilder().trackTotalHits(false)
                .addRescorer(new org.opensearch.search.rescore.QueryRescorerBuilder(new MatchAllQueryBuilder())),
            new SearchSourceBuilder().trackTotalHits(true),
            new SearchSourceBuilder().trackTotalHits(false).scriptField("s", new org.opensearch.script.Script("1"))
        );
        for (SearchSourceBuilder shape : shapes) {
            HybridQueryBuilder hybridQuery = fusedHybrid();
            proceedListener(new SearchRequest("test_index").source(shape.query(hybridQuery)), mock(ActionListener.class));
            assertNull(shape.toString(), hybridQuery.fusedHitsConsumer());
        }
        // and never for a nested fused hybrid
        HybridQueryBuilder nested = fusedHybrid();
        proceedListener(
            new SearchRequest("test_index").source(
                new SearchSourceBuilder().trackTotalHits(false).query(new BoolQueryBuilder().must(nested))
            ),
            mock(ActionListener.class)
        );
        assertNull(nested.fusedHitsConsumer());
    }

    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenAPageWasAssembled_thenItReplacesRoundTwosHitsBeforeExplanationsAttach() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(hybridQuery).trackTotalHits(false).explain(true)
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        assertNotNull(hybridQuery.fusedHitsConsumer());
        assertNotNull(hybridQuery.fusedExplanationConsumer());

        SearchHit assembledHit = new SearchHit(0, "9", Map.of(), Map.of());
        assembledHit.score(0.75f);
        SearchHits assembled = new SearchHits(new SearchHit[] { assembledHit }, null, 0.75f);
        hybridQuery.fusedHitsConsumer().accept(assembled);

        // round 2 ran empty
        SearchResponse merged = merge(proceeded, listener, responseWithoutProfile());

        assertEquals(1, merged.getHits().getHits().length);
        assertSame("the assembled hit instance is what the caller receives", assembledHit, merged.getHits().getHits()[0]);
        assertEquals(0.75f, merged.getHits().getMaxScore(), 0.0f);
    }

    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenNoPageWasAssembled_thenRoundTwosHitsStand() {
        HybridQueryBuilder hybridQuery = fusedHybrid();
        SearchRequest searchRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(hybridQuery).trackTotalHits(false)
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(searchRequest, listener);
        hybridQuery.fusedHitsConsumer().accept(null);
        SearchResponse response = responseWithRankedHit();
        assertSame(response, merge(proceeded, listener, response));
    }

    /**
     * The fetch gate learns the returned _source size from here, on either path: the two-round page (nothing assembled)
     * and the assembled page both carry the _source the request asked for. A request whose shape the fast path cannot
     * answer attaches no hits consumer and teaches nothing.
     */
    @SuppressWarnings("unchecked")
    public void testWrappedListener_whenAFastPathShapedResponsePasses_thenItsSourceSizeIsObserved() {
        // two-round path: round 2's own page is the observation
        HybridQueryBuilder twoRound = fusedHybrid();
        SearchRequest twoRoundRequest = new SearchRequest("test_index").source(
            new SearchSourceBuilder().query(twoRound).trackTotalHits(false)
        );
        ActionListener<ActionResponse> listener = mock(ActionListener.class);
        ActionListener<ActionResponse> proceeded = proceedListener(twoRoundRequest, listener);
        twoRound.fusedHitsConsumer().accept(null);
        merge(proceeded, listener, responseWithSourcedHits("test_index", 120, 280));
        assertEquals(
            "the two-round page taught the mean returned _source size",
            java.util.OptionalLong.of(200),
            ObservedSourceSizes.bytesPerDocument("test_index", twoRoundRequest.source())
        );

        // fast path: the assembled page is the observation (a second index, to keep the two apart)
        HybridQueryBuilder fast = fusedHybrid();
        SearchRequest fastRequest = new SearchRequest("other_index").source(new SearchSourceBuilder().query(fast).trackTotalHits(false));
        ActionListener<ActionResponse> fastListener = mock(ActionListener.class);
        ActionListener<ActionResponse> fastProceeded = proceedListener(fastRequest, fastListener);
        fast.fusedHitsConsumer().accept(responseWithSourcedHits("other_index", 1_000).getHits());
        merge(fastProceeded, fastListener, responseWithoutProfile());
        assertEquals(java.util.OptionalLong.of(1_000), ObservedSourceSizes.bytesPerDocument("other_index", fastRequest.source()));

        // a shape round 2 is needed for (aggregations) attaches no hits consumer, so nothing is learned from it
        HybridQueryBuilder aggregated = fusedHybrid();
        SearchRequest aggregatedRequest = new SearchRequest("agg_index").source(
            new SearchSourceBuilder().query(aggregated)
                .trackTotalHits(false)
                .aggregation(org.opensearch.search.aggregations.AggregationBuilders.terms("t").field("f"))
        );
        ActionListener<ActionResponse> aggListener = mock(ActionListener.class);
        ActionListener<ActionResponse> aggProceeded = proceedListener(aggregatedRequest, aggListener);
        assertNull(aggregated.fusedHitsConsumer());
        merge(aggProceeded, aggListener, responseWithSourcedHits("agg_index", 5_000));
        assertEquals(java.util.OptionalLong.empty(), ObservedSourceSizes.bytesPerDocument("agg_index", aggregatedRequest.source()));
    }

    /** A response whose hits come from {@code index} and carry JSON _source documents of exactly the given byte sizes. */
    private static SearchResponse responseWithSourcedHits(final String index, final int... sourceBytes) {
        SearchHit[] hits = new SearchHit[sourceBytes.length];
        for (int i = 0; i < sourceBytes.length; i++) {
            SearchHit hit = new SearchHit(i, String.valueOf(i), null, null);
            hit.shard(
                new org.opensearch.search.SearchShardTarget(
                    "node",
                    new org.opensearch.core.index.shard.ShardId(index, "uuid", 0),
                    null,
                    org.opensearch.action.OriginalIndices.NONE
                )
            );
            String frame = "{\"body\":\"\"}";
            hit.sourceRef(
                new org.opensearch.core.common.bytes.BytesArray(
                    frame.substring(0, 9) + "x".repeat(Math.max(0, sourceBytes[i] - frame.length())) + frame.substring(9)
                )
            );
            hit.score(1.0f);
            hits[i] = hit;
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1.0f);
        InternalSearchResponse sections = new InternalSearchResponse(searchHits, null, null, null, false, null, 1);
        return new SearchResponse(sections, null, 1, 1, 0, 3L, ShardSearchFailure.EMPTY_ARRAY, SearchResponse.Clusters.EMPTY);
    }
}
