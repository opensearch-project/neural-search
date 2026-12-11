/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.neuralsearch.BaseNeuralSearchIT;

import lombok.SneakyThrows;

/**
 * Fused hybrid over one index where custom routing puts two different documents under the same {@code _id}.
 *
 * <p>{@code _id} is unique per shard, not per index. Written under two routing values that map to two shards, the same
 * {@code _id} is two documents. Fusion must keep them apart: each one gets its own fused score, and each one is returned
 * once. Classic hybrid, which works per shard, is the reference for the expected scores.
 *
 * <p>Dataset: {@code dup} under two routing values on different shards, plus two documents with default routing. The
 * {@code label} field says which document a hit is. Scores come from a numeric field through {@code function_score}, so
 * they do not depend on shard-local term statistics.
 *
 * <p>A second dataset is the one from the re-run on #1952: a {@code term} leg and a Lucene {@code knn} leg
 * over ten documents, where the two copies of {@code dup-1} differ in both text and vector. Its hits are labelled
 * {@code <_id>/<tenant>}.
 */
public class HybridQueryFusedModeRoutingIT extends BaseNeuralSearchIT {

    private static final String INDEX = "test-fused-routing-collision";
    private static final String PIPELINE = "fused-routing-collision-pipeline";
    private static final String LABEL_FIELD = "label";
    private static final String SCORE_FIELD = "s";
    private static final String SHARED_ID = "dup";
    private static final Map<String, Integer> SCORE_BY_LABEL = Map.of("dup-high", 90, "plain-1", 70, "dup-low", 40, "plain-2", 20);

    private static final String KNN_INDEX = "test-fused-routing-collision-knn";
    private static final String KNN_INDEX_FIVE_SHARDS = "test-fused-routing-collision-knn-5";
    private static final String KNN_SHARED_ID = "dup-1";
    private static final String ALPHA = "dup-1/alpha";
    private static final String BETA = "dup-1/beta";
    private static final String VECTOR_NEAR_ALPHA = "[1.0, 0.0, 0.0]";
    private static final String VECTOR_NEAR_BETA = "[0.2, 0.8, 0.3]";

    @SneakyThrows
    private void prepareIndex() {
        createSearchPipeline(PIPELINE, "min_max", "arithmetic_mean", Map.of());
        if (indexExists(INDEX)) {
            return;
        }
        createIndexWithConfiguration(
            INDEX,
            "{\"settings\":{\"number_of_shards\":2,\"number_of_replicas\":0},\"mappings\":{\"properties\":{\""
                + LABEL_FIELD
                + "\":{\"type\":\"keyword\"},\""
                + SCORE_FIELD
                + "\":{\"type\":\"integer\"}}}}",
            ""
        );
        String[] routings = routingValuesOnTwoShards(INDEX);
        indexDoc(SHARED_ID, routings[0], "dup-high");
        indexDoc(SHARED_ID, routings[1], "dup-low");
        indexDoc("p1", null, "plain-1");
        indexDoc("p2", null, "plain-2");

        // The precondition of the whole class: one _id, two documents.
        Map<String, Object> all = search("{\"query\":{\"match_all\":{}}}", null);
        assertEquals("both documents with _id [" + SHARED_ID + "] must exist", 2, countById(all).getOrDefault(SHARED_ID, 0).intValue());
    }

    /** The dataset from the re-run on #1952: {@code dup-1} under two routing values on two shards, plus eight unrouted documents. */
    @SneakyThrows
    private void prepareKnnIndex(String index, int shards) {
        createSearchPipeline(PIPELINE, "min_max", "arithmetic_mean", Map.of());
        if (indexExists(index)) {
            return;
        }
        createIndexWithConfiguration(
            index,
            "{\"settings\":{\"index\":{\"number_of_shards\":"
                + shards
                + ",\"number_of_replicas\":0,\"knn\":true}},\"mappings\":{\"properties\":{"
                + "\"text\":{\"type\":\"text\"},\"tenant\":{\"type\":\"keyword\"},"
                + "\"vec\":{\"type\":\"knn_vector\",\"dimension\":3,"
                + "\"method\":{\"name\":\"hnsw\",\"engine\":\"lucene\",\"space_type\":\"l2\"}}}}}",
            ""
        );
        String[] routings = routingValuesOnTwoShards(index);
        indexKnnDoc(index, KNN_SHARED_ID, routings[0], "apple apple apple banana", "[0.95, 0.05, 0.0]", "alpha");
        indexKnnDoc(index, KNN_SHARED_ID, routings[1], "apple cherry cherry cherry cherry cherry", "[0.2, 0.8, 0.3]", "beta");
        indexKnnDoc(index, "plain-2", null, "apple apple cherry", "[0.7, 0.3, 0.1]", "none");
        indexKnnDoc(index, "plain-3", null, "apple", "[0.1, 0.1, 0.9]", "none");
        indexKnnDoc(index, "plain-4", null, "banana cherry", "[0.5, 0.5, 0.0]", "none");
        indexKnnDoc(index, "plain-5", null, "apple banana banana banana", "[0.0, 1.0, 0.0]", "none");
        indexKnnDoc(index, "plain-6", null, "cherry", "[0.3, 0.2, 0.6]", "none");
        indexKnnDoc(index, "plain-7", null, "apple apple", "[0.6, 0.1, 0.4]", "none");
        indexKnnDoc(index, "plain-8", null, "banana", "[0.9, 0.3, 0.2]", "none");
        indexKnnDoc(index, "plain-9", null, "apple cherry banana date", "[0.4, 0.4, 0.4]", "none");

        Map<String, Object> all = search(index, "{\"query\":{\"match_all\":{}},\"size\":20}", null);
        assertEquals("both copies of [" + KNN_SHARED_ID + "] must exist", 2, countById(all).getOrDefault(KNN_SHARED_ID, 0).intValue());
    }

    @SneakyThrows
    private void indexKnnDoc(String index, String id, String routing, String text, String vector, String tenant) {
        Request request = new Request("PUT", "/" + index + "/_doc/" + id);
        request.addParameter("refresh", "true");
        if (routing != null) {
            request.addParameter("routing", routing);
        }
        request.setJsonEntity("{\"text\":\"" + text + "\",\"vec\":" + vector + ",\"tenant\":\"" + tenant + "\"}");
        int code = client().performRequest(request).getStatusLine().getStatusCode();
        assertTrue(
            "indexing " + id + "/" + tenant + " failed: " + code,
            code == RestStatus.OK.getStatus() || code == RestStatus.CREATED.getStatus()
        );
    }

    /** Two routing values that map to different shards of the index, found with the search shards API. */
    @SneakyThrows
    @SuppressWarnings("unchecked")
    private String[] routingValuesOnTwoShards(String index) {
        Map<Integer, String> routingByShard = new LinkedHashMap<>();
        for (int i = 0; i < 100 && routingByShard.size() < 2; i++) {
            String routing = "tenant-" + i;
            Request request = new Request("GET", "/" + index + "/_search_shards");
            request.addParameter("routing", routing);
            Map<String, Object> body = toMap(client().performRequest(request));
            List<List<Map<String, Object>>> shards = (List<List<Map<String, Object>>>) body.get("shards");
            int shard = ((Number) shards.get(0).get(0).get("shard")).intValue();
            routingByShard.putIfAbsent(shard, routing);
        }
        assertEquals("expected two routing values on two different shards", 2, routingByShard.size());
        return routingByShard.values().toArray(new String[0]);
    }

    @SneakyThrows
    private void indexDoc(String id, String routing, String label) {
        Request request = new Request("PUT", "/" + INDEX + "/_doc/" + id);
        request.addParameter("refresh", "true");
        if (routing != null) {
            request.addParameter("routing", routing);
        }
        request.setJsonEntity("{\"" + LABEL_FIELD + "\":\"" + label + "\",\"" + SCORE_FIELD + "\":" + SCORE_BY_LABEL.get(label) + "}");
        Response response = client().performRequest(request);
        int code = response.getStatusLine().getStatusCode();
        assertTrue("indexing " + label + " failed: " + code, code == RestStatus.OK.getStatus() || code == RestStatus.CREATED.getStatus());
    }

    private String leg() {
        return "{\"function_score\":{\"query\":{\"match_all\":{}},\"field_value_factor\":{\"field\":\""
            + SCORE_FIELD
            + "\",\"modifier\":\"none\",\"missing\":1}}}";
    }

    private String fusedHybrid() {
        return "{\"hybrid\":{\"fusion\":{\"window_size\":10,"
            + "\"normalization\":{\"technique\":\"min_max\"},"
            + "\"combination\":{\"technique\":\"arithmetic_mean\"}},"
            + "\"queries\":["
            + leg()
            + ","
            + leg()
            + "]}}";
    }

    private String classicHybrid() {
        return "{\"hybrid\":{\"queries\":[" + leg() + "," + leg() + "]}}";
    }

    private static String knnLegs(String term, String vector) {
        return "\"queries\":[{\"term\":{\"text\":\"" + term + "\"}},{\"knn\":{\"vec\":{\"vector\":" + vector + ",\"k\":20}}}]";
    }

    private static String fusedKnnHybrid(String term, String vector, int windowSize) {
        return "{\"hybrid\":{\"fusion\":{\"window_size\":"
            + windowSize
            + ",\"normalization\":{\"technique\":\"min_max\"},\"combination\":{\"technique\":\"arithmetic_mean\"}},"
            + knnLegs(term, vector)
            + "}}";
    }

    private static String classicKnnHybrid(String term, String vector) {
        return "{\"hybrid\":{" + knnLegs(term, vector) + "}}";
    }

    /**
     * Round 2 runs because exact totals need the Tail. Before the fix the two documents shared one fusion key, and round
     * 2's {@code ids} clause matched both, so both came back with one identical score.
     */
    @SneakyThrows
    public void testFusedRouting_whenTwoRounds_thenSameIdDocumentsKeepTheirOwnScores() {
        prepareIndex();
        Map<String, Object> response = search("{\"query\":" + fusedHybrid() + ",\"track_total_hits\":true,\"size\":10}", null);

        assertPageMatchesClassic(response, classicPage(INDEX, classicHybrid(), 4));
        assertEquals("total_hits counts every document", 4L, totalHits(response));
    }

    /**
     * The page is assembled from the legs, with no round 2. The page fits inside the ranked documents, which the fast
     * path needs. Before the fix the shared fusion key folded the two documents into one entry, so one was missing.
     */
    @SneakyThrows
    public void testFusedRouting_whenFastPath_thenSameIdDocumentsAreBothReturned() {
        prepareIndex();
        String body = "\"query\":" + fusedHybrid() + ",\"track_total_hits\":false,\"size\":3";
        // The fast path's fetch gate learns the index's _source size from earlier responses on each coordinator.
        int nodes = Integer.parseInt(System.getProperty("cluster.number_of_nodes", "1"));
        for (int i = 0; i < 2 * nodes; i++) {
            search("{" + body + "}", null);
        }
        Map<String, Object> verdict = fastPathVerdict(search("{" + body + ",\"profile\":true}", null));
        assertEquals("the request must be one the fast path answers: " + verdict, Boolean.TRUE, verdict.get("would_take"));

        assertPageMatchesClassic(search("{" + body + "}", null), classicPage(INDEX, classicHybrid(), 3));
    }

    /**
     * The first case from the re-run on #1952: the alpha copy tops both legs. Before the fix both copies took one score built from
     * the beta copy's leg scores, and the alpha copy fell from rank 1 to rank 9.
     */
    @SneakyThrows
    public void testFusedRouting_whenKnnLegAndAlphaCopyTopsBothLegs_thenAlphaCopyRanksFirst() {
        prepareKnnIndex(KNN_INDEX, 2);
        String fused = "{\"query\":" + fusedKnnHybrid("apple", VECTOR_NEAR_ALPHA, 20) + ",\"track_total_hits\":true,\"size\":20}";
        Map<String, Object> response = search(KNN_INDEX, fused, null);

        assertPageMatchesClassic(response, classicPage(KNN_INDEX, classicKnnHybrid("apple", VECTOR_NEAR_ALPHA), 20));
        assertEquals("the alpha copy is the top hit", ALPHA, label(hits(response).get(0)));
    }

    /** The second case from the re-run on #1952: each copy tops one leg, so classic gives both copies the same score. */
    @SneakyThrows
    public void testFusedRouting_whenKnnLegAndEachCopyTopsOneLeg_thenBothCopiesKeepClassicScores() {
        prepareKnnIndex(KNN_INDEX, 2);
        String fused = "{\"query\":" + fusedKnnHybrid("apple", VECTOR_NEAR_BETA, 20) + ",\"track_total_hits\":true,\"size\":20}";

        assertPageMatchesClassic(search(KNN_INDEX, fused, null), classicPage(KNN_INDEX, classicKnnHybrid("apple", VECTOR_NEAR_BETA), 20));
    }

    /**
     * The window case from the re-run on #1952. The beta copy is in neither leg's top 3 and lacks the term, so it is not ranked and
     * must not be on the page. Before the fix it came back with the alpha copy's fused score, as a fourth hit for a
     * three-document window. Classic hybrid has no window to compare with, so the page is checked directly.
     */
    @SneakyThrows
    public void testFusedRouting_whenWindowRanksOnlyOneCopy_thenOtherCopyIsNotOnThePage() {
        prepareKnnIndex(KNN_INDEX, 2);
        String fused = "{\"query\":" + fusedKnnHybrid("banana", VECTOR_NEAR_ALPHA, 3) + ",\"size\":10}";
        Map<String, Object> response = search(KNN_INDEX, fused, null);
        Map<String, Double> page = scoreByLabel(response);

        assertFalse("the unranked beta copy is not on the page: " + page, page.containsKey(BETA));
        assertTrue("the alpha copy is on the page: " + page, page.containsKey(ALPHA));
        assertEquals("the page ends at the three ranked documents: " + page, 3, page.size());
    }

    /**
     * The fast-path case from the re-run on #1952, on five shards. The page is built from the legs. Before the fix it held one copy of
     * {@code dup-1}, while the two-round path returned both.
     */
    @SneakyThrows
    public void testFusedRouting_whenKnnLegOnFiveShardsAndFastPath_thenBothCopiesAreReturned() {
        prepareKnnIndex(KNN_INDEX_FIVE_SHARDS, 5);
        String body = "\"query\":" + fusedKnnHybrid("apple", VECTOR_NEAR_ALPHA, 20) + ",\"track_total_hits\":false,\"size\":9";
        int nodes = Integer.parseInt(System.getProperty("cluster.number_of_nodes", "1"));
        for (int i = 0; i < 2 * nodes; i++) {
            search(KNN_INDEX_FIVE_SHARDS, "{" + body + "}", null);
        }
        Map<String, Object> verdict = fastPathVerdict(search(KNN_INDEX_FIVE_SHARDS, "{" + body + ",\"profile\":true}", null));
        assertEquals("the request must be one the fast path answers: " + verdict, Boolean.TRUE, verdict.get("would_take"));

        Map<String, Object> response = search(KNN_INDEX_FIVE_SHARDS, "{" + body + "}", null);
        assertPageMatchesClassic(response, classicPage(KNN_INDEX_FIVE_SHARDS, classicKnnHybrid("apple", VECTOR_NEAR_ALPHA), 9));
        assertEquals(
            "both copies of [" + KNN_SHARED_ID + "] are returned",
            2,
            countById(response).getOrDefault(KNN_SHARED_ID, 0).intValue()
        );
    }

    /** Classic hybrid over the same index, normalized by the search pipeline. */
    private Map<String, Object> classicPage(String index, String classicQuery, int pageSize) {
        return search(index, "{\"query\":" + classicQuery + ",\"size\":" + pageSize + "}", PIPELINE);
    }

    /**
     * The fused page holds the same documents as classic hybrid's page, each once and with the same score, in score order.
     * Documents with equal scores may come in either order. Any document whose {@code _id} two documents share is on both
     * pages or on neither.
     */
    private void assertPageMatchesClassic(Map<String, Object> fused, Map<String, Object> classicResponse) {
        Map<String, Double> classic = scoreByLabel(classicResponse);
        Map<String, Double> actual = scoreByLabel(fused);
        String both = "fused " + actual + ", classic " + classic;

        assertEquals("same documents; " + both, classic.keySet(), actual.keySet());
        for (Map.Entry<String, Double> expected : classic.entrySet()) {
            assertEquals("score of [" + expected.getKey() + "]; " + both, expected.getValue(), actual.get(expected.getKey()), 1e-5d);
        }
        List<Double> scores = new ArrayList<>(actual.values());
        for (int i = 1; i < scores.size(); i++) {
            assertTrue("fused page is in score order; " + both, scores.get(i - 1) >= scores.get(i));
        }
        assertEquals("same hits per _id; " + both, countById(classicResponse), countById(fused));
    }

    /** The {@code fast_path} verdict on the coordinator's profile entry for the fused hybrid. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> fastPathVerdict(Map<String, Object> response) {
        List<Map<String, Object>> entries = (List<Map<String, Object>>) ((Map<String, Object>) response.get("profile")).get("shards");
        for (Map<String, Object> entry : entries) {
            if (String.valueOf(entry.get("id")).endsWith("[fused:hybrid_0]")) {
                Map<String, Object> search = ((List<Map<String, Object>>) entry.get("searches")).get(0);
                Map<String, Object> node = ((List<Map<String, Object>>) search.get("query")).get(0);
                return (Map<String, Object>) ((Map<String, Object>) node.get("debug")).get("fast_path");
            }
        }
        throw new AssertionError("no coordinator profile entry in " + entries);
    }

    // ------------------------------------------------ helpers ------------------------------------------------

    private Map<String, Object> search(String jsonBody, String pipeline) {
        return search(INDEX, jsonBody, pipeline);
    }

    @SneakyThrows
    private Map<String, Object> search(String index, String jsonBody, String pipeline) {
        Request request = new Request("POST", "/" + index + "/_search");
        if (pipeline != null) {
            request.addParameter("search_pipeline", pipeline);
        }
        request.setJsonEntity(jsonBody);
        Response response = client().performRequest(request);
        assertEquals(request.getEndpoint() + ": failed", RestStatus.OK, RestStatus.fromCode(response.getStatusLine().getStatusCode()));
        return toMap(response);
    }

    @SneakyThrows
    private static Map<String, Object> toMap(Response response) {
        return XContentHelper.convertToMap(XContentType.JSON.xContent(), EntityUtils.toString(response.getEntity()), false);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> hits(Map<String, Object> response) {
        Map<String, Object> hits = (Map<String, Object>) response.get("hits");
        List<Map<String, Object>> hitList = (List<Map<String, Object>>) hits.get("hits");
        return hitList == null ? new ArrayList<>() : hitList;
    }

    /** Label to score. A label seen twice fails, because that is one document returned twice. */
    @SuppressWarnings("unchecked")
    private static Map<String, Double> scoreByLabel(Map<String, Object> response) {
        Map<String, Double> out = new LinkedHashMap<>();
        for (Map<String, Object> hit : hits(response)) {
            String label = label(hit);
            Double previous = out.put(label, ((Number) hit.get("_score")).doubleValue());
            assertNull("document [" + label + "] returned more than once in " + hits(response), previous);
        }
        return out;
    }

    /** The {@code label} field, or {@code <_id>/<tenant>} for the k-NN dataset. */
    @SuppressWarnings("unchecked")
    private static String label(Map<String, Object> hit) {
        Map<String, Object> source = (Map<String, Object>) hit.get("_source");
        return source.containsKey(LABEL_FIELD) ? (String) source.get(LABEL_FIELD) : hit.get("_id") + "/" + source.get("tenant");
    }

    private static Map<String, Integer> countById(Map<String, Object> response) {
        Map<String, Integer> out = new LinkedHashMap<>();
        for (Map<String, Object> hit : hits(response)) {
            out.merge((String) hit.get("_id"), 1, Integer::sum);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static long totalHits(Map<String, Object> response) {
        Object total = ((Map<String, Object>) response.get("hits")).get("total");
        return total instanceof Map ? ((Number) ((Map<String, Object>) total).get("value")).longValue() : -1L;
    }
}
