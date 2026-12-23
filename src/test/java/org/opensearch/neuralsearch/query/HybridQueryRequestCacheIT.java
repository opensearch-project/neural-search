/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.opensearch.client.Response;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.neuralsearch.BaseNeuralSearchIT;

import lombok.SneakyThrows;

/**
 * A hybrid query whose search resolves to one shard must return the same response when the shard request cache answers it as
 * when the cache is bypassed (#2136). Every index has no replica, so every repeat reaches the same shard copy and its cache.
 */
public class HybridQueryRequestCacheIT extends BaseNeuralSearchIT {

    private static final String NORMALIZATION_PIPELINE = "hybrid-cache-normalization-pipeline";
    private static final String RRF_PIPELINE = "hybrid-cache-rrf-pipeline";
    private static final String ROUTING = "user1";
    private static final String MATCH_LEGS = """
        "query": { "hybrid": { "pagination_depth": 10, "queries": [
          { "match": { "title": "apple" } },
          { "match": { "title": "banana" } } ] } }""";
    private static final String TERM_LEGS = """
        "query": { "hybrid": { "pagination_depth": 10, "queries": [
          { "term": { "category": "bakery" } },
          { "term": { "category": "drinks" } } ] } }""";
    private static final String AGGS = """
        "aggs": { "by_category": { "terms": { "field": "category" } } }""";

    @SneakyThrows
    public void testRequestCache_whenOneShardSizeZeroWithDefaultCache_thenCachedRepeatsMatchUncached() {
        String index = createTestIndex("hybrid-cache-size-zero", 1, null);
        createPipelines();

        // no request_cache parameter: core caches size 0 requests by default
        assertCachedRepeatsMatchUncached(index, "{ \"size\": 0, " + MATCH_LEGS + ", " + AGGS + " }", NORMALIZATION_PIPELINE, Map.of());
    }

    @SneakyThrows
    public void testRequestCache_whenOneShardPageSmallerThanHybridResult_thenCachedRepeatsMatchUncached() {
        String index = createTestIndex("hybrid-cache-small-page", 1, null);
        createPipelines();

        assertCachedRepeatsMatchUncached(
            index,
            "{ \"size\": 2, " + TERM_LEGS + " }",
            NORMALIZATION_PIPELINE,
            Map.of("request_cache", "true")
        );
    }

    @SneakyThrows
    public void testRequestCache_whenOneShardFromGreaterThanZero_thenCachedRepeatsMatchUncached() {
        String index = createTestIndex("hybrid-cache-from", 1, null);
        createPipelines();
        String body = "{ \"from\": 2, \"size\": 10, " + MATCH_LEGS + " }";

        Map<String, Object> uncached = assertCachedRepeatsMatchUncached(
            index,
            body,
            NORMALIZATION_PIPELINE,
            Map.of("request_cache", "true")
        );
        // combined ranking from 0 is _id 1, 2, 3, 4 (0.5 each) and 5 (0.001), so the page from 2 is 3, 4, 5
        assertEquals(List.of("3", "4", "5"), documentIds(uncached));
        assertCachedRepeatsMatchUncached(index, body, RRF_PIPELINE, Map.of("request_cache", "true"));
    }

    @SuppressWarnings("unchecked")
    private static List<String> documentIds(final Map<String, Object> response) {
        List<Map<String, Object>> hits = (List<Map<String, Object>>) ((Map<String, Object>) response.get("hits")).get("hits");
        return hits.stream().map(hit -> (String) hit.get("_id")).toList();
    }

    @SneakyThrows
    public void testRequestCache_whenRoutingSelectsOneShardOfThree_thenCachedRepeatsMatchUncached() {
        String index = createTestIndex("hybrid-cache-routing", 3, ROUTING);
        createPipelines();

        assertCachedRepeatsMatchUncached(
            index,
            "{ \"size\": 0, " + MATCH_LEGS + ", " + AGGS + " }",
            NORMALIZATION_PIPELINE,
            Map.of("routing", ROUTING)
        );
    }

    @SneakyThrows
    public void testRequestCache_whenFanOutSearchStoredTheEntry_thenOneShardSearchMatchesUncached() {
        String index = createTestIndex("hybrid-cache-fan-out", 3, ROUTING);
        createPipelines();
        String body = "{ \"from\": 2, \"size\": 10, " + MATCH_LEGS + " }";
        Map<String, String> oneShard = Map.of("preference", "_shards:" + routedShard(index), "request_cache", "true");
        Map<String, Object> uncached = search(index, body, NORMALIZATION_PIPELINE, withParam(oneShard, "request_cache", "false"));
        clearRequestCache(index);

        // the shard cache key does not include the number of shards, so the entry stored by a search of all three shards
        // answers the later search of the one shard that holds the documents
        search(index, body, NORMALIZATION_PIPELINE, Map.of("request_cache", "true"));
        long hitsBefore = requestCacheHitCount(index);
        Map<String, Object> oneShardResponse = search(index, body, NORMALIZATION_PIPELINE, oneShard);

        assertEquals(hitsBefore + 1, requestCacheHitCount(index));
        assertEquals(uncached, oneShardResponse);
    }

    /**
     * Sends the request once with request_cache=false, then three times with the given parameters, and asserts that the first of
     * the three is a cache miss, the other two are cache hits, and all three return the uncached response.
     * @return the uncached response
     */
    @SneakyThrows
    private Map<String, Object> assertCachedRepeatsMatchUncached(
        final String index,
        final String body,
        final String pipeline,
        final Map<String, String> params
    ) {
        Map<String, Object> uncached = search(index, body, pipeline, withParam(params, "request_cache", "false"));
        clearRequestCache(index);
        long missesBefore = requestCacheStat(index, "miss_count");
        long hitsBefore = requestCacheStat(index, "hit_count");
        for (int call = 1; call <= 3; call++) {
            Map<String, Object> response = search(index, body, pipeline, params);
            assertEquals(String.format(Locale.ROOT, "call %d of %s", call, body), uncached, response);
        }
        assertEquals("only the first call is a cache miss", missesBefore + 1, requestCacheStat(index, "miss_count"));
        assertEquals("the second and third calls are cache hits", hitsBefore + 2, requestCacheStat(index, "hit_count"));
        return uncached;
    }

    @SneakyThrows
    private Map<String, Object> search(final String index, final String body, final String pipeline, final Map<String, String> params) {
        Response response = makeRequest(
            client(),
            "POST",
            "/" + index + "/_search",
            withParam(params, "search_pipeline", pipeline),
            toHttpEntity(body),
            null
        );
        Map<String, Object> responseMap = XContentHelper.convertToMap(
            XContentType.JSON.xContent(),
            EntityUtils.toString(response.getEntity()),
            false
        );
        responseMap.remove("took");
        return responseMap;
    }

    private static Map<String, String> withParam(final Map<String, String> params, final String key, final String value) {
        Map<String, String> result = new HashMap<>(params);
        result.put(key, value);
        return result;
    }

    @SneakyThrows
    private String createTestIndex(final String index, final int shards, final String routing) {
        String settings = String.format(Locale.ROOT, """
            {
              "settings": { "number_of_shards": %d, "number_of_replicas": 0 },
              "mappings": { "properties": {
                "title": { "type": "text" },
                "category": { "type": "keyword" } } }
            }""", shards);
        makeRequest(client(), "PUT", "/" + index, null, toHttpEntity(settings), null);
        List<String> documents = List.of(
            "{\"title\": \"apple pie\", \"category\": \"bakery\"}",
            "{\"title\": \"apple juice\", \"category\": \"drinks\"}",
            "{\"title\": \"banana bread\", \"category\": \"bakery\"}",
            "{\"title\": \"banana milkshake\", \"category\": \"drinks\"}",
            "{\"title\": \"apple banana smoothie\", \"category\": \"drinks\"}",
            "{\"title\": \"cherry tart\", \"category\": \"bakery\"}"
        );
        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < documents.size(); i++) {
            bulk.append(String.format(Locale.ROOT, "{\"index\": {\"_index\": \"%s\", \"_id\": \"%d\"}}\n", index, i + 1));
            bulk.append(documents.get(i)).append('\n');
        }
        Map<String, String> bulkParams = new HashMap<>(Map.of("refresh", "true"));
        if (routing != null) {
            bulkParams.put("routing", routing);
        }
        makeRequest(client(), "POST", "/_bulk", bulkParams, toHttpEntity(bulk.toString()), null);
        makeRequest(client(), "GET", "/_cluster/health/" + index, Map.of("wait_for_status", "green"), null, null);
        return index;
    }

    @SneakyThrows
    private void createPipelines() {
        makeRequest(client(), "PUT", "/_search/pipeline/" + NORMALIZATION_PIPELINE, null, toHttpEntity("""
            { "phase_results_processors": [ { "normalization-processor": {
              "normalization": { "technique": "min_max" },
              "combination": { "technique": "arithmetic_mean" } } } ] }"""), null);
        makeRequest(client(), "PUT", "/_search/pipeline/" + RRF_PIPELINE, null, toHttpEntity("""
            { "phase_results_processors": [ { "score-ranker-processor": {
              "combination": { "technique": "rrf" } } } ] }"""), null);
    }

    @SneakyThrows
    @SuppressWarnings("unchecked")
    private int routedShard(final String index) {
        Response response = makeRequest(client(), "GET", "/" + index + "/_search_shards", Map.of("routing", ROUTING), null, null);
        Map<String, Object> body = XContentHelper.convertToMap(
            XContentType.JSON.xContent(),
            EntityUtils.toString(response.getEntity()),
            false
        );
        List<List<Map<String, Object>>> shards = (List<List<Map<String, Object>>>) body.get("shards");
        return ((Number) shards.get(0).get(0).get("shard")).intValue();
    }

    @SneakyThrows
    private void clearRequestCache(final String index) {
        makeRequest(client(), "POST", "/" + index + "/_cache/clear", Map.of("request", "true"), null, null);
    }

    private long requestCacheHitCount(final String index) {
        return requestCacheStat(index, "hit_count");
    }

    @SneakyThrows
    @SuppressWarnings("unchecked")
    private long requestCacheStat(final String index, final String stat) {
        Response response = makeRequest(client(), "GET", "/" + index + "/_stats/request_cache", null, null, null);
        Map<String, Object> body = XContentHelper.convertToMap(
            XContentType.JSON.xContent(),
            EntityUtils.toString(response.getEntity()),
            false
        );
        Map<String, Object> total = (Map<String, Object>) ((Map<String, Object>) body.get("_all")).get("total");
        return ((Number) ((Map<String, Object>) total.get("request_cache")).get(stat)).longValue();
    }
}
