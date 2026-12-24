/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import java.util.Map;

import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.junit.After;
import org.junit.Before;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.neuralsearch.BaseNeuralSearchIT;
import org.opensearch.neuralsearch.SparseTestCommon;

import lombok.SneakyThrows;

import static org.opensearch.neuralsearch.util.TestUtils.RELATION_EQUAL_TO;
import static org.opensearch.neuralsearch.util.TestUtils.RELATION_GREATER_THAN_OR_EQUAL_TO;
import static org.opensearch.neuralsearch.util.TestUtils.getTotalHits;

/**
 * {@code hits.total} of a hybrid query when a shard's hit count lands exactly on {@code track_total_hits}.
 *
 * <p>The hybrid collectors stop counting once the threshold is reached. The relation must only become
 * {@code gte} when more documents match than the threshold, which is what Lucene's collectors and a non-hybrid query
 * report for the same request. The boundary is checked for the collapse collectors, for the score collector (no sort)
 * and for the field sort collector, each with concurrent segment search off and on. The index holds several segments per
 * shard, so with concurrent segment search on the slices share one threshold checker.
 */
public class HybridQueryTotalHitsThresholdIT extends BaseNeuralSearchIT {

    private static final String INDEX = "test-hybrid-total-hits-threshold";
    private static final String SEARCH_PIPELINE = "test-hybrid-total-hits-threshold-pipeline";
    private static final String TEXT_FIELD = "title";
    private static final String GROUP_FIELD = "grp";
    private static final String RANK_FIELD = "rank";
    private static final String CONCURRENT_SEGMENT_SEARCH_MODE = "search.concurrent_segment_search.mode";
    private static final String CONCURRENT_SEGMENT_SEARCH_MAX_SLICE_COUNT = "search.concurrent.max_slice_count";
    private static final int MAX_SLICE_COUNT = 4;
    private static final int DOCS = 24;
    private static final int BATCHES = 4;
    private static final String WINDOW_INDEX = "test-hybrid-total-hits-threshold-window";
    private static final int WINDOW_SIZE = 4096;
    private static final int WINDOW_INDEX_DOCS = WINDOW_SIZE + 4;

    @After
    @SneakyThrows
    public void resetConcurrentSegmentSearch() {
        updateClusterSettings(CONCURRENT_SEGMENT_SEARCH_MODE, null);
        updateClusterSettings(CONCURRENT_SEGMENT_SEARCH_MAX_SLICE_COUNT, null);
    }

    @Before
    @SneakyThrows
    public void setUp() {
        super.setUp();
        createSearchPipeline(SEARCH_PIPELINE, "min_max", "arithmetic_mean", Map.of());
        prepareIndex();
    }

    @SneakyThrows
    private void prepareIndex() {
        if (indexExists(INDEX)) {
            return;
        }
        createIndexWithConfiguration(
            INDEX,
            "{\"settings\":{\"number_of_shards\":1,\"number_of_replicas\":0},\"mappings\":{\"properties\":{\""
                + TEXT_FIELD
                + "\":{\"type\":\"text\"},\""
                + GROUP_FIELD
                + "\":{\"type\":\"keyword\"},\""
                + RANK_FIELD
                + "\":{\"type\":\"integer\"}}}}",
            ""
        );
        // one refresh per batch, so that the shard holds several segments and concurrent segment search uses several slices
        final int docsPerBatch = DOCS / BATCHES;
        for (int batch = 0; batch < BATCHES; batch++) {
            StringBuilder bulk = new StringBuilder();
            for (int i = batch * docsPerBatch + 1; i <= (batch + 1) * docsPerBatch; i++) {
                String title = "spindle" + " w".repeat(i % 6) + (i % 3 == 0 ? " motor" : "");
                bulk.append("{\"index\":{\"_index\":\"").append(INDEX).append("\",\"_id\":\"").append(i).append("\"}}\n");
                bulk.append("{\"")
                    .append(TEXT_FIELD)
                    .append("\":\"")
                    .append(title)
                    .append("\",\"")
                    .append(GROUP_FIELD)
                    .append("\":\"g")
                    .append(i % 4)
                    .append("\",\"")
                    .append(RANK_FIELD)
                    .append("\":")
                    .append(i)
                    .append("}\n");
            }
            Request request = new Request("POST", "/_bulk");
            request.addParameter("refresh", "true");
            request.setJsonEntity(bulk.toString());
            Response response = client().performRequest(request);
            assertEquals(RestStatus.OK, RestStatus.fromCode(response.getStatusLine().getStatusCode()));
        }
    }

    private static String collapsedHybridSearch(String trackTotalHits) {
        return "{\"size\":3,\"_source\":false,\"track_total_hits\":"
            + trackTotalHits
            + ",\"collapse\":{\"field\":\""
            + GROUP_FIELD
            + "\"},\"query\":{\"hybrid\":{\"queries\":[{\"match\":{\""
            + TEXT_FIELD
            + "\":\"spindle\"}},{\"match\":{\""
            + TEXT_FIELD
            + "\":\"motor\"}}]}}}";
    }

    private static String hybridSearch(String trackTotalHits, boolean sorted) {
        return hybridSearchWithSort(trackTotalHits, sorted ? "[{\"" + RANK_FIELD + "\":{\"order\":\"asc\"}}]" : null);
    }

    private static String hybridSearchWithSort(String trackTotalHits, String sort) {
        return "{\"size\":3,\"_source\":false,\"track_total_hits\":"
            + trackTotalHits
            + (sort != null ? ",\"sort\":" + sort : "")
            + ",\"query\":{\"hybrid\":{\"queries\":[{\"match\":{\""
            + TEXT_FIELD
            + "\":\"spindle\"}},{\"match\":{\""
            + TEXT_FIELD
            + "\":\"motor\"}}]}}}";
    }

    @SneakyThrows
    private void setConcurrentSegmentSearch(boolean concurrent) {
        updateClusterSettings(CONCURRENT_SEGMENT_SEARCH_MODE, concurrent ? "all" : "none");
        updateClusterSettings(CONCURRENT_SEGMENT_SEARCH_MAX_SLICE_COUNT, concurrent ? MAX_SLICE_COUNT : null);
    }

    /** Matching documents equal to track_total_hits give eq, one below gives gte, and track_total_hits true gives eq. */
    private void assertBoundary(boolean sorted, boolean concurrent) {
        setConcurrentSegmentSearch(concurrent);

        Map<String, Object> atThreshold = searchTotal(hybridSearch(String.valueOf(DOCS), sorted));
        assertEquals(DOCS, atThreshold.get("value"));
        assertEquals(RELATION_EQUAL_TO, atThreshold.get("relation"));

        Map<String, Object> belowThreshold = searchTotal(hybridSearch(String.valueOf(DOCS - 1), sorted));
        assertEquals(DOCS - 1, belowThreshold.get("value"));
        assertEquals(RELATION_GREATER_THAN_OR_EQUAL_TO, belowThreshold.get("relation"));

        Map<String, Object> tracked = searchTotal(hybridSearch("true", sorted));
        assertEquals(DOCS, tracked.get("value"));
        assertEquals(RELATION_EQUAL_TO, tracked.get("relation"));
    }

    private Map<String, Object> searchTotal(String body) {
        return searchTotal(INDEX, body);
    }

    @SneakyThrows
    private Map<String, Object> searchTotal(String index, String body) {
        Request request = new Request("POST", "/" + index + "/_search");
        request.addParameter("search_pipeline", SEARCH_PIPELINE);
        request.setJsonEntity(body);
        Response response = client().performRequest(request);
        assertEquals(RestStatus.OK, RestStatus.fromCode(response.getStatusLine().getStatusCode()));
        Map<String, Object> responseMap = XContentHelper.convertToMap(
            XContentType.JSON.xContent(),
            EntityUtils.toString(response.getEntity()),
            false
        );
        return getTotalHits(responseMap);
    }

    public void testCollapse_whenMoreDocsMatchThanTrackTotalHits_thenRelationIsGte() {
        Map<String, Object> total = searchTotal(collapsedHybridSearch("10"));
        assertEquals(10, total.get("value"));
        assertEquals(RELATION_GREATER_THAN_OR_EQUAL_TO, total.get("relation"));
    }

    public void testCollapse_whenMatchingDocsEqualTrackTotalHits_thenRelationIsEq() {
        Map<String, Object> total = searchTotal(collapsedHybridSearch(String.valueOf(DOCS)));
        assertEquals(DOCS, total.get("value"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));
    }

    public void testCollapse_whenTrackTotalHitsIsTrue_thenRelationIsEq() {
        Map<String, Object> total = searchTotal(collapsedHybridSearch("true"));
        assertEquals(DOCS, total.get("value"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));
    }

    public void testScoreCollector_whenTrackTotalHitsAtAndBelowMatchCount_thenEqThenGte() {
        assertBoundary(false, false);
    }

    public void testScoreCollector_whenConcurrentSegmentSearch_thenEqThenGte() {
        assertBoundary(false, true);
    }

    public void testFieldSortCollector_whenTrackTotalHitsAtAndBelowMatchCount_thenEqThenGte() {
        assertBoundary(true, false);
    }

    public void testFieldSortCollector_whenConcurrentSegmentSearch_thenEqThenGte() {
        assertBoundary(true, true);
    }

    public void testCollapse_whenConcurrentSegmentSearch_thenEqThenGte() {
        setConcurrentSegmentSearch(true);
        Map<String, Object> atThreshold = searchTotal(collapsedHybridSearch(String.valueOf(DOCS)));
        assertEquals(DOCS, atThreshold.get("value"));
        assertEquals(RELATION_EQUAL_TO, atThreshold.get("relation"));
        Map<String, Object> belowThreshold = searchTotal(collapsedHybridSearch(String.valueOf(DOCS - 1)));
        assertEquals(DOCS - 1, belowThreshold.get("value"));
        assertEquals(RELATION_GREATER_THAN_OR_EQUAL_TO, belowThreshold.get("relation"));
    }

    /**
     * The collapse collectors count through one leaf at a time, so the boundary is only visible when concurrent segment
     * search is off and the threshold is one below the number of matching documents.
     */
    public void testCollapse_whenConcurrentSegmentSearchOffAndTrackTotalHitsBelowMatchCount_thenGte() {
        setConcurrentSegmentSearch(false);
        Map<String, Object> belowThreshold = searchTotal(collapsedHybridSearch(String.valueOf(DOCS - 1)));
        assertEquals(DOCS - 1, belowThreshold.get("value"));
        assertEquals(RELATION_GREATER_THAN_OR_EQUAL_TO, belowThreshold.get("relation"));
        Map<String, Object> atThreshold = searchTotal(collapsedHybridSearch(String.valueOf(DOCS)));
        assertEquals(DOCS, atThreshold.get("value"));
        assertEquals(RELATION_EQUAL_TO, atThreshold.get("relation"));
    }

    /**
     * A sort by {@code _doc} lets the field sort collector terminate a leaf at the threshold. A sort by a field such as
     * {@code rank} never does, because the index has no index sort.
     */
    public void testFieldSortCollector_whenSortByDocAndTrackTotalHitsBelowMatchCount_thenGte() {
        setConcurrentSegmentSearch(false);
        Map<String, Object> belowThreshold = searchTotal(hybridSearchWithSort(String.valueOf(DOCS - 1), "[\"_doc\"]"));
        assertEquals(DOCS - 1, belowThreshold.get("value"));
        assertEquals(RELATION_GREATER_THAN_OR_EQUAL_TO, belowThreshold.get("relation"));
        Map<String, Object> atThreshold = searchTotal(hybridSearchWithSort(String.valueOf(DOCS), "[\"_doc\"]"));
        assertEquals(DOCS, atThreshold.get("value"));
        assertEquals(RELATION_EQUAL_TO, atThreshold.get("relation"));
    }

    /**
     * The score collector counts a whole window of documents before it checks the threshold, so the boundary only shows
     * once a single segment holds more documents than the window. One segment of same-score documents is the smallest
     * setup for that: a threshold equal to the window size must give gte when more documents match.
     */
    @SneakyThrows
    public void testScoreCollector_whenOneSegmentHoldsMoreDocsThanWindowSize_thenGteAtWindowSize() {
        setConcurrentSegmentSearch(false);
        createIndexWithConfiguration(
            WINDOW_INDEX,
            "{\"settings\":{\"number_of_shards\":1,\"number_of_replicas\":0},\"mappings\":{\"properties\":{\""
                + TEXT_FIELD
                + "\":{\"type\":\"text\"}}}}",
            ""
        );
        StringBuilder bulk = new StringBuilder();
        for (int i = 1; i <= WINDOW_INDEX_DOCS; i++) {
            bulk.append("{\"index\":{\"_index\":\"").append(WINDOW_INDEX).append("\",\"_id\":\"").append(i).append("\"}}\n");
            bulk.append("{\"").append(TEXT_FIELD).append("\":\"spindle\"}\n");
        }
        Request bulkRequest = new Request("POST", "/_bulk");
        bulkRequest.addParameter("refresh", "true");
        bulkRequest.setJsonEntity(bulk.toString());
        assertEquals(RestStatus.OK, RestStatus.fromCode(client().performRequest(bulkRequest).getStatusLine().getStatusCode()));
        Request forceMerge = new Request("POST", "/" + WINDOW_INDEX + "/_forcemerge");
        forceMerge.addParameter("max_num_segments", "1");
        client().performRequest(forceMerge);
        // Force merge does not refresh the searcher, so refresh and check that the search sees the single merged segment
        client().performRequest(new Request("POST", "/" + WINDOW_INDEX + "/_refresh"));
        assertEquals(1, SparseTestCommon.getSegmentCount(client(), WINDOW_INDEX));

        try {
            Map<String, Object> total = searchTotal(WINDOW_INDEX, hybridSearch(String.valueOf(WINDOW_SIZE), false));
            assertEquals(WINDOW_SIZE, total.get("value"));
            assertEquals(RELATION_GREATER_THAN_OR_EQUAL_TO, total.get("relation"));
        } finally {
            deleteIndex(WINDOW_INDEX);
        }
    }
}
