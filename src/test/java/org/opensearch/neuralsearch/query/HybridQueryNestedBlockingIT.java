/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import static org.hamcrest.Matchers.containsString;
import static org.opensearch.neuralsearch.util.TestUtils.TEST_DIMENSION;
import static org.opensearch.neuralsearch.util.TestUtils.TEST_SPACE_TYPE;
import static org.opensearch.neuralsearch.util.TestUtils.createRandomVector;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.junit.BeforeClass;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.DisMaxQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.neuralsearch.BaseNeuralSearchIT;

import com.google.common.primitives.Floats;
import lombok.SneakyThrows;

/**
 * Integration tests verifying that a classic hybrid query wrapped in another query is refused with a clear error message,
 * and that the wrapped shapes core and the search pipeline produce themselves keep working.
 *
 * <p>Two layers refuse a wrapped hybrid, and each test asserts which one answered. A hybrid in the negative clause of a
 * boosting query is refused on the coordinating node, by {@code HybridQuerySearchRequestFilter}, before any shard runs:
 * the shard cannot see that clause. Every other wrapper (function_score, constant_score, bool, dis_max, the positive clause
 * of boosting, and any combination of them) is refused on the shard, by {@code HybridQueryPhaseSearcher}, which reports it
 * as a failed search phase. No search pipeline is needed for either refusal. Every node of the test cluster runs the same
 * version, so the shard check's version gate is open; the mixed-cluster side is covered by the rolling-upgrade
 * {@code HybridSearchWrappedHybridRefusalIT}.
 */
public class HybridQueryNestedBlockingIT extends BaseNeuralSearchIT {

    private static final String TEST_INDEX = "test-hybrid-nested-blocking-index";
    private static final String SEARCH_PIPELINE = "phase-results-hybrid-nested-blocking-pipeline";
    private static final String TEST_KNN_VECTOR_FIELD = "test-knn-vector-1";
    private static final String TEST_TEXT_FIELD = "test-text-field-1";
    private static final String QUERY_TEXT = "hello";
    private static final String QUERY_TEXT_2 = "world";
    private static final String DOC_TEXT_1 = "Hello world";
    private static final String DOC_TEXT_2 = "Hi to this place";
    private static final String EXPECTED_ERROR = "hybrid query must be a top level query and cannot be wrapped into other queries";
    private static final String EXPECTED_DEFAULT_FUSION_NESTING_ERROR =
        "a [hybrid] query without [fusion] cannot be nested in a [hybrid] query with [fusion]";

    private final float[] testVector1 = createRandomVector(TEST_DIMENSION);
    private final float[] testVector2 = createRandomVector(TEST_DIMENSION);

    @BeforeClass
    @SneakyThrows
    public static void setUpCluster() {
        HybridQueryNestedBlockingIT instance = new HybridQueryNestedBlockingIT();
        instance.initClient();
        instance.updateClusterSettings();
    }

    @SneakyThrows
    private void initializeIndexIfNotExist() {
        if (indexExists(TEST_INDEX)) {
            return;
        }
        prepareKnnIndex(
            TEST_INDEX,
            Collections.singletonList(new KNNFieldConfig(TEST_KNN_VECTOR_FIELD, TEST_DIMENSION, TEST_SPACE_TYPE)),
            1
        );
        addKnnDoc(
            TEST_INDEX,
            "1",
            Collections.singletonList(TEST_KNN_VECTOR_FIELD),
            Collections.singletonList(Floats.asList(testVector1).toArray()),
            Collections.singletonList(TEST_TEXT_FIELD),
            Collections.singletonList(DOC_TEXT_1)
        );
        addKnnDoc(
            TEST_INDEX,
            "2",
            Collections.singletonList(TEST_KNN_VECTOR_FIELD),
            Collections.singletonList(Floats.asList(testVector2).toArray()),
            Collections.singletonList(TEST_TEXT_FIELD),
            Collections.singletonList(DOC_TEXT_2)
        );
        assertEquals(2, getDocCount(TEST_INDEX));
    }

    private HybridQueryBuilder createSimpleHybridQuery() {
        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
        hybridQueryBuilder.add(QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT));
        hybridQueryBuilder.add(QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT_2));
        return hybridQueryBuilder;
    }

    /** Refused on the shard, by HybridQueryPhaseSearcher: the error is a failed query phase. */
    private void assertNestedHybridBlockedOnShard(QueryBuilder query) {
        assertBlockedOnShard(searchRequestFor(query, TEST_INDEX, null));
    }

    /** Refused on the coordinating node, by HybridQuerySearchRequestFilter, before any shard runs. */
    private void assertNestedHybridBlockedOnCoordinator(QueryBuilder query) {
        assertBlockedOnCoordinator(searchRequestFor(query, TEST_INDEX, null));
    }

    @SneakyThrows
    private void assertBlockedOnShard(Request request) {
        initializeIndexIfNotExist();
        Map<String, Object> error = expectError(request);
        assertEquals("search_phase_execution_exception", error.get("type"));
        org.hamcrest.MatcherAssert.assertThat(rootCauseReason(error), containsString(EXPECTED_ERROR));
        assertEquals("illegal_argument_exception", rootCauseType(error));
    }

    @SneakyThrows
    private void assertBlockedOnCoordinator(Request request) {
        initializeIndexIfNotExist();
        Map<String, Object> error = expectError(request);
        assertEquals("illegal_argument_exception", error.get("type"));
        org.hamcrest.MatcherAssert.assertThat((String) error.get("reason"), containsString(EXPECTED_ERROR));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> expectError(Request request) throws Exception {
        ResponseException exception = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertEquals(RestStatus.BAD_REQUEST.getStatus(), exception.getResponse().getStatusLine().getStatusCode());
        Map<String, Object> body = XContentHelper.convertToMap(
            XContentType.JSON.xContent(),
            EntityUtils.toString(exception.getResponse().getEntity()),
            false
        );
        return (Map<String, Object>) body.get("error");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> firstRootCause(Map<String, Object> error) {
        return ((List<Map<String, Object>>) error.get("root_cause")).get(0);
    }

    private static String rootCauseReason(Map<String, Object> error) {
        return (String) firstRootCause(error).get("reason");
    }

    private static String rootCauseType(Map<String, Object> error) {
        return (String) firstRootCause(error).get("type");
    }

    private static Request searchRequestFor(QueryBuilder query, String target, String pipeline) {
        return searchRequestFor("{\"query\":" + query.toString() + "}", target, pipeline);
    }

    private static Request searchRequestFor(String body, String target, String pipeline) {
        Request request = new Request("POST", "/" + target + "/_search");
        if (pipeline != null) {
            request.addParameter("search_pipeline", pipeline);
        }
        request.setJsonEntity(body);
        return request;
    }

    @SneakyThrows
    private Map<String, Object> searchSuccessfully(Request request) {
        initializeIndexIfNotExist();
        Response response = client().performRequest(request);
        assertEquals(RestStatus.OK, RestStatus.fromCode(response.getStatusLine().getStatusCode()));
        return XContentHelper.convertToMap(XContentType.JSON.xContent(), EntityUtils.toString(response.getEntity()), false);
    }

    @SneakyThrows
    private void createPipeline(String pipelineId, String body) {
        Request request = new Request("PUT", "/_search/pipeline/" + pipelineId);
        request.setJsonEntity(body);
        assertEquals(RestStatus.OK, RestStatus.fromCode(client().performRequest(request).getStatusLine().getStatusCode()));
    }

    private static QueryBuilder boosting(QueryBuilder positive, QueryBuilder negative) {
        return QueryBuilders.boostingQuery(positive, negative).negativeBoost(0.5f);
    }

    private QueryBuilder matchText() {
        return QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT);
    }

    // Depth 1: direct wrapping

    @SneakyThrows
    public void testNestedHybrid_whenWrappedInFunctionScore_thenFail() {
        assertNestedHybridBlockedOnShard(QueryBuilders.functionScoreQuery(createSimpleHybridQuery()));
    }

    @SneakyThrows
    public void testNestedHybrid_whenBoostingPositive_thenFailOnShard() {
        assertNestedHybridBlockedOnShard(
            QueryBuilders.boostingQuery(createSimpleHybridQuery(), QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT))
                .negativeBoost(0.5f)
        );
    }

    @SneakyThrows
    public void testNestedHybrid_whenBoostingNegative_thenFailOnCoordinator() {
        assertNestedHybridBlockedOnCoordinator(boosting(matchText(), createSimpleHybridQuery()));
    }

    @SneakyThrows
    public void testNestedHybrid_whenBoostingInsideBool_thenFail() {
        QueryBuilder boostingQuery = QueryBuilders.boostingQuery(
            createSimpleHybridQuery(),
            QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT)
        ).negativeBoost(0.5f);
        assertNestedHybridBlockedOnShard(QueryBuilders.boolQuery().must(boostingQuery));
    }

    @SneakyThrows
    public void testNestedHybrid_whenWrappedInConstantScore_thenFail() {
        assertNestedHybridBlockedOnShard(QueryBuilders.constantScoreQuery(createSimpleHybridQuery()));
    }

    @SneakyThrows
    public void testNestedHybrid_whenWrappedInBoolShould_thenFail() {
        // bool with hybrid + another clause to prevent single-clause rewrite optimization
        BoolQueryBuilder boolQuery = QueryBuilders.boolQuery()
            .should(createSimpleHybridQuery())
            .should(QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT));
        assertNestedHybridBlockedOnShard(boolQuery);
    }

    @SneakyThrows
    public void testNestedHybrid_whenWrappedInDisMax_thenFail() {
        // dis_max with hybrid + another clause to prevent single-clause rewrite optimization
        DisMaxQueryBuilder disMaxQuery = QueryBuilders.disMaxQuery()
            .add(createSimpleHybridQuery())
            .add(QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT));
        assertNestedHybridBlockedOnShard(disMaxQuery);
    }

    // Depth 2: mixed compound query nesting

    @SneakyThrows
    public void testNestedHybrid_whenInsideFunctionScoreInsideBool_thenFail() {
        // bool(should: function_score(hybrid))
        QueryBuilder functionScoreQuery = QueryBuilders.functionScoreQuery(createSimpleHybridQuery());
        assertNestedHybridBlockedOnShard(QueryBuilders.boolQuery().should(functionScoreQuery));
    }

    @SneakyThrows
    public void testNestedHybrid_whenInsideBoolInsideFunctionScore_thenFail() {
        // function_score(bool(must: hybrid))
        BoolQueryBuilder boolQuery = QueryBuilders.boolQuery().must(createSimpleHybridQuery());
        assertNestedHybridBlockedOnShard(QueryBuilders.functionScoreQuery(boolQuery));
    }

    @SneakyThrows
    public void testNestedHybrid_whenInsideDisMaxInsideBool_thenFail() {
        // bool(must: dis_max(hybrid, match))
        DisMaxQueryBuilder disMaxQuery = QueryBuilders.disMaxQuery()
            .add(createSimpleHybridQuery())
            .add(QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT));
        assertNestedHybridBlockedOnShard(QueryBuilders.boolQuery().must(disMaxQuery));
    }

    @SneakyThrows
    public void testNestedHybrid_whenInsideConstantScoreInsideBool_thenFail() {
        // bool(filter: constant_score(hybrid))
        QueryBuilder constantScoreQuery = QueryBuilders.constantScoreQuery(createSimpleHybridQuery());
        assertNestedHybridBlockedOnShard(QueryBuilders.boolQuery().filter(constantScoreQuery));
    }

    // Depth 3: triple nesting across type boundaries

    @SneakyThrows
    public void testNestedHybrid_whenInsideBoolInsideFunctionScoreInsideBool_thenFail() {
        // bool(must: function_score(bool(should: hybrid)))
        BoolQueryBuilder innerBool = QueryBuilders.boolQuery().should(createSimpleHybridQuery());
        QueryBuilder functionScoreQuery = QueryBuilders.functionScoreQuery(innerBool);
        assertNestedHybridBlockedOnShard(QueryBuilders.boolQuery().must(functionScoreQuery));
    }

    // Shapes #517 lists: boosting > bool > hybrid, on both sides of the boosting query

    @SneakyThrows
    public void testNestedHybrid_whenInsideBoolInsideBoostingNegative_thenFailOnCoordinator() {
        assertNestedHybridBlockedOnCoordinator(boosting(matchText(), QueryBuilders.boolQuery().should(createSimpleHybridQuery())));
    }

    @SneakyThrows
    public void testNestedHybrid_whenInsideBoolInsideBoostingPositive_thenFailOnShard() {
        assertNestedHybridBlockedOnShard(
            boosting(QueryBuilders.boolQuery().should(createSimpleHybridQuery()).should(matchText()), matchText())
        );
    }

    // A boosting negative hybrid the shard cannot see, wherever it sits

    @SneakyThrows
    public void testNestedHybrid_whenTopLevelHybridHoldsBoostingNegativeHybrid_thenFailOnCoordinator() {
        HybridQueryBuilder topLevelHybrid = new HybridQueryBuilder();
        topLevelHybrid.add(boosting(matchText(), createSimpleHybridQuery()));
        topLevelHybrid.add(QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT_2));
        assertNestedHybridBlockedOnCoordinator(topLevelHybrid);
    }

    // A classic hybrid wrapped one level down, inside the request's own top-level hybrid (review #5). With a normalization
    // pipeline the request runs in classic mode and the shard refuses it; without one it runs with the default fusion, whose
    // rewrite refuses a classic hybrid nested in it.

    @SneakyThrows
    public void testNestedHybrid_whenTopLevelHybridHoldsFunctionScoreHybridWithPipeline_thenFailOnShard() {
        initializeIndexIfNotExist();
        createSearchPipelineWithResultsPostProcessor(SEARCH_PIPELINE);
        assertBlockedOnShard(
            searchRequestFor(
                topLevelHybridHolding(QueryBuilders.functionScoreQuery(createSimpleHybridQuery())),
                TEST_INDEX,
                SEARCH_PIPELINE
            )
        );
    }

    @SneakyThrows
    public void testNestedHybrid_whenTopLevelHybridHoldsFunctionScoreHybridWithoutPipeline_thenFailInDefaultFusion() {
        assertBlockedByDefaultFusion(
            searchRequestFor(topLevelHybridHolding(QueryBuilders.functionScoreQuery(createSimpleHybridQuery())), TEST_INDEX, null)
        );
    }

    @SneakyThrows
    public void testNestedHybrid_whenTopLevelHybridHoldsBoostingPositiveHybridWithPipeline_thenFailOnShard() {
        initializeIndexIfNotExist();
        createSearchPipelineWithResultsPostProcessor(SEARCH_PIPELINE);
        assertBlockedOnShard(
            searchRequestFor(topLevelHybridHolding(boosting(createSimpleHybridQuery(), matchText())), TEST_INDEX, SEARCH_PIPELINE)
        );
    }

    @SneakyThrows
    public void testNestedHybrid_whenTopLevelHybridHoldsBoostingPositiveHybridWithoutPipeline_thenFailInDefaultFusion() {
        assertBlockedByDefaultFusion(
            searchRequestFor(topLevelHybridHolding(boosting(createSimpleHybridQuery(), matchText())), TEST_INDEX, null)
        );
    }

    private HybridQueryBuilder topLevelHybridHolding(QueryBuilder wrappedHybrid) {
        HybridQueryBuilder topLevelHybrid = new HybridQueryBuilder();
        topLevelHybrid.add(wrappedHybrid);
        topLevelHybrid.add(QueryBuilders.matchQuery(TEST_TEXT_FIELD, QUERY_TEXT_2));
        return topLevelHybrid;
    }

    /**
     * Refused on the coordinating node by the default-fusion rewrite: a classic hybrid with no normalization pipeline runs in
     * fusion mode, which does not allow a classic hybrid nested in it.
     */
    @SneakyThrows
    private void assertBlockedByDefaultFusion(Request request) {
        initializeIndexIfNotExist();
        Map<String, Object> error = expectError(request);
        assertEquals("illegal_argument_exception", error.get("type"));
        org.hamcrest.MatcherAssert.assertThat((String) error.get("reason"), containsString(EXPECTED_DEFAULT_FUSION_NESTING_ERROR));
    }

    @SneakyThrows
    public void testNestedHybrid_whenWrapperQueryInBoostingNegativeHoldsHybrid_thenFailOnCoordinator() {
        assertNestedHybridBlockedOnCoordinator(
            boosting(QueryBuilders.matchAllQuery(), new WrapperQueryBuilder(createSimpleHybridQuery().toString()))
        );
    }

    @SneakyThrows
    public void testNestedHybrid_whenValidatingBoostingNegativeHybrid_thenInvalid() {
        initializeIndexIfNotExist();
        Request request = new Request("POST", "/" + TEST_INDEX + "/_validate/query");
        request.addParameter("explain", "true");
        request.setJsonEntity("{\"query\":" + boosting(matchText(), createSimpleHybridQuery()) + "}");
        Response response = client().performRequest(request);
        Map<String, Object> body = XContentHelper.convertToMap(
            XContentType.JSON.xContent(),
            EntityUtils.toString(response.getEntity()),
            false
        );
        assertEquals(Boolean.FALSE, body.get("valid"));
        org.hamcrest.MatcherAssert.assertThat(body.toString(), containsString(EXPECTED_ERROR));
    }

    @SneakyThrows
    public void testNestedHybrid_whenExplainingBoostingNegativeHybrid_thenFailOnCoordinator() {
        Request request = new Request("POST", "/" + TEST_INDEX + "/_explain/1");
        request.setJsonEntity("{\"query\":" + boosting(matchText(), createSimpleHybridQuery()) + "}");
        assertBlockedOnCoordinator(request);
    }

    /** filter_query wraps the request's query after the coordinator check has run; the shard still refuses the shape. */
    @SneakyThrows
    public void testNestedHybrid_whenFilterQueryProcessorWrapsWrappedHybrid_thenFailOnShard() {
        initializeIndexIfNotExist();
        String pipeline = "nested-blocking-filter-query-pipeline";
        createPipeline(pipeline, "{\"request_processors\":[{\"filter_query\":{\"query\":" + QueryBuilders.matchAllQuery() + "}}]}");
        try {
            assertBlockedOnShard(searchRequestFor(QueryBuilders.functionScoreQuery(createSimpleHybridQuery()), TEST_INDEX, pipeline));
        } finally {
            deleteSearchPipeline(pipeline);
        }
    }

    // Wrapped shapes that core or the search pipeline produce, and that must keep working

    /** filter_query wraps a top-level hybrid in bool{must: hybrid, filter: ...}. */
    @SneakyThrows
    public void testHybrid_whenFilterQueryProcessorWrapsTopLevelHybrid_thenSucceeds() {
        initializeIndexIfNotExist();
        String pipeline = "nested-blocking-filter-query-normalization-pipeline";
        createPipeline(
            pipeline,
            String.format(
                Locale.ROOT,
                "{\"request_processors\":[{\"filter_query\":{\"query\":%s}}],"
                    + "\"phase_results_processors\":[{\"normalization-processor\":{\"normalization\":{\"technique\":\"min_max\"},"
                    + "\"combination\":{\"technique\":\"arithmetic_mean\"}}}]}",
                QueryBuilders.termQuery("_id", "1")
            )
        );
        try {
            Map<String, Object> response = searchSuccessfully(searchRequestFor(createSimpleHybridQuery(), TEST_INDEX, pipeline));
            assertEquals(List.of("1"), getDocIds(response));
        } finally {
            deleteSearchPipeline(pipeline);
        }
    }

    /** Collapse inner hits expand each group through bool{must: hybrid, filter: group}, a sub-search of its own. */
    @SneakyThrows
    public void testHybrid_whenCollapseWithInnerHits_thenSucceeds() {
        initializeIndexIfNotExist();
        createSearchPipelineWithResultsPostProcessor(SEARCH_PIPELINE);
        String body = String.format(
            Locale.ROOT,
            "{\"query\":%s,\"collapse\":{\"field\":\"%s.keyword\",\"inner_hits\":{\"name\":\"by_text\",\"size\":2}}}",
            createSimpleHybridQuery(),
            TEST_TEXT_FIELD
        );
        Map<String, Object> response = searchSuccessfully(searchRequestFor(body, TEST_INDEX, SEARCH_PIPELINE));
        assertFalse(getDocIds(response).isEmpty());
        org.hamcrest.MatcherAssert.assertThat(response.toString(), containsString("by_text"));
    }

    /** A filtered alias wraps the hybrid in bool{must: hybrid, filter: alias filter} on the shard. */
    @SneakyThrows
    public void testHybrid_whenSearchedThroughFilteredAlias_thenSucceeds() {
        initializeIndexIfNotExist();
        createSearchPipelineWithResultsPostProcessor(SEARCH_PIPELINE);
        String alias = "nested-blocking-filtered-alias";
        createIndexAlias(TEST_INDEX, alias, QueryBuilders.termQuery("_id", "1"));
        try {
            Map<String, Object> response = searchSuccessfully(searchRequestFor(createSimpleHybridQuery(), alias, SEARCH_PIPELINE));
            assertEquals(List.of("1"), getDocIds(response));
        } finally {
            deleteIndexAlias(TEST_INDEX, alias);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> getDocIds(Map<String, Object> response) {
        List<Map<String, Object>> hits = (List<Map<String, Object>>) ((Map<String, Object>) response.get("hits")).get("hits");
        return hits.stream().map(hit -> (String) hit.get("_id")).toList();
    }
}
