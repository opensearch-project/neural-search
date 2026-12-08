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
 */
public class HybridQueryFusedModeRoutingIT extends BaseNeuralSearchIT {

    private static final String INDEX = "test-fused-routing-collision";
    private static final String PIPELINE = "fused-routing-collision-pipeline";
    private static final String LABEL_FIELD = "label";
    private static final String SCORE_FIELD = "s";
    private static final String SHARED_ID = "dup";
    private static final Map<String, Integer> SCORE_BY_LABEL = Map.of("dup-high", 90, "plain-1", 70, "dup-low", 40, "plain-2", 20);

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
        String[] routings = routingValuesOnTwoShards();
        indexDoc(SHARED_ID, routings[0], "dup-high");
        indexDoc(SHARED_ID, routings[1], "dup-low");
        indexDoc("p1", null, "plain-1");
        indexDoc("p2", null, "plain-2");

        // The precondition of the whole class: one _id, two documents.
        Map<String, Object> all = search("{\"query\":{\"match_all\":{}}}", null);
        assertEquals("both documents with _id [" + SHARED_ID + "] must exist", 2, countById(all).getOrDefault(SHARED_ID, 0).intValue());
    }

    /** Two routing values that map to different shards of the index, found with the search shards API. */
    @SneakyThrows
    @SuppressWarnings("unchecked")
    private String[] routingValuesOnTwoShards() {
        Map<Integer, String> routingByShard = new LinkedHashMap<>();
        for (int i = 0; i < 100 && routingByShard.size() < 2; i++) {
            String routing = "tenant-" + i;
            Request request = new Request("GET", "/" + INDEX + "/_search_shards");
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

    /**
     * Round 2 runs because exact totals need the Tail. Before the fix the two documents shared one fusion key, and round
     * 2's {@code ids} clause matched both, so both came back with one identical score.
     */
    @SneakyThrows
    public void testFusedRouting_whenTwoRounds_thenSameIdDocumentsKeepTheirOwnScores() {
        prepareIndex();
        Map<String, Object> response = search("{\"query\":" + fusedHybrid() + ",\"track_total_hits\":true,\"size\":10}", null);

        assertPageMatchesClassic(response, 4);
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

        assertPageMatchesClassic(search("{" + body + "}", null), 3);
    }

    /**
     * The page holds the top {@code pageSize} documents of classic hybrid over the same data, in the same order, each once
     * and with the same score, and both documents with the shared {@code _id} are among them.
     */
    @SneakyThrows
    private void assertPageMatchesClassic(Map<String, Object> fused, int pageSize) {
        Map<String, Double> classic = scoreByLabel(search("{\"query\":" + classicHybrid() + ",\"size\":" + pageSize + "}", PIPELINE));
        Map<String, Double> actual = scoreByLabel(fused);
        String both = "fused " + actual + ", classic " + classic;

        assertEquals("same documents in the same order; " + both, List.copyOf(classic.keySet()), List.copyOf(actual.keySet()));
        for (Map.Entry<String, Double> expected : classic.entrySet()) {
            assertEquals("score of [" + expected.getKey() + "]; " + both, expected.getValue(), actual.get(expected.getKey()), 1e-5d);
        }
        assertEquals("both documents with the shared _id are returned; " + both, 2, countById(fused).getOrDefault(SHARED_ID, 0).intValue());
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

    @SneakyThrows
    private Map<String, Object> search(String jsonBody, String pipeline) {
        Request request = new Request("POST", "/" + INDEX + "/_search");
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
            String label = (String) ((Map<String, Object>) hit.get("_source")).get(LABEL_FIELD);
            Double previous = out.put(label, ((Number) hit.get("_score")).doubleValue());
            assertNull("document [" + label + "] returned more than once in " + hits(response), previous);
        }
        return out;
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
