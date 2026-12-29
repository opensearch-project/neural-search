/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.client.WarningsHandler;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.Request;
import org.opensearch.neuralsearch.BaseNeuralSearchIT;

import static org.opensearch.neuralsearch.util.TestUtils.objectToFloat;
import static org.opensearch.neuralsearch.util.TestUtils.createRandomTokenWeightMap;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.Before;
import org.opensearch.client.ResponseException;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.neuralsearch.stats.events.EventStatName;
import org.opensearch.neuralsearch.util.TestUtils;

import lombok.SneakyThrows;

public class NeuralSparseQueryIT extends BaseNeuralSearchIT {
    private static final String TEST_BASIC_INDEX_NAME = "test-sparse-basic-index";
    private static final String TEST_MULTI_NEURAL_SPARSE_FIELD_INDEX_NAME = "test-sparse-multi-field-index";
    private static final String TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME = "test-sparse-text-and-field-index";
    private static final String TEST_NESTED_INDEX_NAME = "test-sparse-nested-index";
    private static final String TEST_QUERY_TEXT = "Hello world a b";
    private static final String TEST_NEURAL_SPARSE_FIELD_NAME_1 = "test-sparse-encoding-1";
    private static final String TEST_NEURAL_SPARSE_FIELD_NAME_2 = "test-sparse-encoding-2";
    private static final String TEST_TEXT_FIELD_NAME_1 = "test-text-field";
    private static final String TEST_NEURAL_SPARSE_FIELD_NAME_NESTED = "nested.neural_sparse.field";

    private static final List<String> TEST_TOKENS = List.of("hello", "world", "a", "b", "c");

    private static final Float DELTA = 1e-5f;
    private final Map<String, Float> testRankFeaturesDoc = TestUtils.createRandomTokenWeightMap(TEST_TOKENS);

    @Before
    public void setUp() throws Exception {
        super.setUp();
        updateClusterSettings();
    }

    /**
     * Tests basic query with boost:
     * {
     *     "query": {
     *         "neural_sparse": {
     *             "text_sparse": {
     *                 "query_text": "Hello world a b",
     *                 "model_id": "dcsdcasd",
     *                 "boost": 2
     *             }
     *         }
     *     }
     * }
     */
    @SneakyThrows
    public void testBasicQueryUsingQueryText() {
        // Enable stats for the test
        enableStats();
        String modelId = null;
        initializeIndexIfNotExist(TEST_BASIC_INDEX_NAME);
        modelId = prepareSparseEncodingModel();
        NeuralSparseQueryBuilder sparseEncodingQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_1)
            .queryText(TEST_QUERY_TEXT)
            .modelId(modelId)
            .boost(2.0f);
        Map<String, Object> searchResponseAsMap = search(TEST_BASIC_INDEX_NAME, sparseEncodingQueryBuilder, 1);
        Map<String, Object> firstInnerHit = getFirstInnerHit(searchResponseAsMap);

        assertEquals("1", firstInnerHit.get("_id"));
        float expectedScore = 2 * computeExpectedScore(modelId, testRankFeaturesDoc, TEST_QUERY_TEXT);
        assertEquals(expectedScore, objectToFloat(firstInnerHit.get("_score")), DELTA);

        // Get stats
        String responseBody = executeNeuralStatRequest(new ArrayList<>(), new ArrayList<>());
        Map<String, Object> allNodesStats = parseAggregatedNodeStatsResponse(responseBody);

        // Parse json to get stats
        assertEquals(
            "Stats should contain the expected number of neural_sparse_query_requests",
            1,
            getNestedValue(allNodesStats, EventStatName.NEURAL_SPARSE_QUERY_REQUESTS)
        );
        // Disable stats to not impact other tests
        disableStats();
    }

    /**
     * Tests basic query:
     * {
     *     "query": {
     *         "neural_sparse": {
     *             "text_sparse": {
     *                 "query_text": "Hello world a b",
     *                 "analyzer": "standard",
     *                 "boost": 2
     *             }
     *         }
     *     }
     * }
     */
    @SneakyThrows
    public void testBasicQueryUsingQueryTextAndAnalyzer() {
        try {
            initializeIndexIfNotExist(TEST_BASIC_INDEX_NAME);
            NeuralSparseQueryBuilder sparseEncodingQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_1)
                .queryText(TEST_QUERY_TEXT)
                .searchAnalyzer("standard")
                .boost(2.0f);
            Map<String, Object> searchResponseAsMap = search(TEST_BASIC_INDEX_NAME, sparseEncodingQueryBuilder, 1);
            Map<String, Object> firstInnerHit = getFirstInnerHit(searchResponseAsMap);

            assertEquals("1", firstInnerHit.get("_id"));
            float expectedScore = 2 * computeExpectedScore(testRankFeaturesDoc, Map.of("hello", 1f, "world", 1f, "a", 1f, "b", 1f));
            assertEquals(expectedScore, objectToFloat(firstInnerHit.get("_score")), DELTA);

            sparseEncodingQueryBuilder.searchAnalyzer("bert-uncased");
            Map<String, Object> searchResponseAsMap2 = search(TEST_BASIC_INDEX_NAME, sparseEncodingQueryBuilder, 1);
            Map<String, Object> firstInnerHit2 = getFirstInnerHit(searchResponseAsMap2);
            expectedScore = 2 * computeExpectedScore(
                testRankFeaturesDoc,
                Map.of("hello", 6.937756538391113f, "world", 3.4208686351776123f, "a", 0.4022789001464844f, "b", 3.7727110385894775f)
            );
            assertEquals(expectedScore, objectToFloat(firstInnerHit2.get("_score")), DELTA);

            sparseEncodingQueryBuilder.searchAnalyzer("mbert-uncased");
            Map<String, Object> searchResponseAsMap3 = search(TEST_BASIC_INDEX_NAME, sparseEncodingQueryBuilder, 1);
            Map<String, Object> firstInnerHit3 = getFirstInnerHit(searchResponseAsMap3);
            expectedScore = 2 * computeExpectedScore(
                testRankFeaturesDoc,
                Map.of("hello", 3.848525285720825f, "world", 1.5188000202178955f, "a", 1.054316759109497f, "b", 2.0035440921783447f)
            );
            assertEquals(expectedScore, objectToFloat(firstInnerHit3.get("_score")), DELTA);
        } finally {
            wipeOfTestResources(TEST_BASIC_INDEX_NAME, null, null, null);
        }
    }

    /**
     * Tests basic query with boost:
     * {
     *     "query": {
     *         "neural_sparse": {
     *             "text_sparse": {
     *                 "query_tokens": {
     *                     "hello": float,
     *                     "world": float,
     *                     "a": float,
     *                     "b": float,
     *                     "c": float
     *                 },
     *                 "boost": 2
     *             }
     *         }
     *     }
     * }
     */
    @SneakyThrows
    public void testBasicQueryUsingQueryTokens() {
        initializeIndexIfNotExist(TEST_BASIC_INDEX_NAME);
        Map<String, Float> queryTokens = createRandomTokenWeightMap(TEST_TOKENS);
        NeuralSparseQueryBuilder sparseEncodingQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_1)
            .queryTokensMapSupplier(() -> queryTokens)
            .boost(2.0f);
        Map<String, Object> searchResponseAsMap = search(TEST_BASIC_INDEX_NAME, sparseEncodingQueryBuilder, 1);
        Map<String, Object> firstInnerHit = getFirstInnerHit(searchResponseAsMap);

        assertEquals("1", firstInnerHit.get("_id"));
        float expectedScore = 2 * computeExpectedScore(testRankFeaturesDoc, sparseEncodingQueryBuilder.queryTokensMapSupplier().get());
        assertEquals(expectedScore, objectToFloat(firstInnerHit.get("_score")), DELTA);
    }

    /**
     * Tests rescore query:
     * {
     *     "query" : {
     *       "match_all": {}
     *     },
     *     "rescore": {
     *         "query": {
     *              "rescore_query": {
     *                  "neural_sparse": {
     *                      "text_sparse": {
     *      *                 "query_text": "Hello world a b",
     *      *                 "model_id": "dcsdcasd"
     *      *             }
     *                  }
     *              }
     *          }
     *    }
     * }
     */
    @SneakyThrows
    public void testRescoreQuery() {
        String modelId = null;
        initializeIndexIfNotExist(TEST_BASIC_INDEX_NAME);
        modelId = prepareSparseEncodingModel();
        MatchAllQueryBuilder matchAllQueryBuilder = new MatchAllQueryBuilder();
        NeuralSparseQueryBuilder sparseEncodingQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_1)
            .queryText(TEST_QUERY_TEXT)
            .modelId(modelId);
        Map<String, Object> searchResponseAsMap = search(TEST_BASIC_INDEX_NAME, matchAllQueryBuilder, sparseEncodingQueryBuilder, 1);
        Map<String, Object> firstInnerHit = getFirstInnerHit(searchResponseAsMap);

        assertEquals("1", firstInnerHit.get("_id"));
        float expectedScore = computeExpectedScore(modelId, testRankFeaturesDoc, TEST_QUERY_TEXT);
        assertEquals(expectedScore, objectToFloat(firstInnerHit.get("_score")), DELTA);
    }

    /**
     * Tests bool should query with query text:
     * {
     *     "query": {
     *         "bool" : {
     *             "should": [
     *                "neural_sparse": {
     *                  "field1": {
     *                      "query_text": "Hello world a b",
     *                      "model_id": "dcsdcasd"
     *                    }
     *                 },
     *                "neural_sparse": {
     *                  "field2": {
     *                      "query_text": "Hello world a b",
     *                      "model_id": "dcsdcasd"
     *                    }
     *                 }
     *             ]
     *         }
     *     }
     * }
     */
    @SneakyThrows
    public void testBooleanQuery_withMultipleSparseEncodingQueries() {
        String modelId = null;
        initializeIndexIfNotExist(TEST_MULTI_NEURAL_SPARSE_FIELD_INDEX_NAME);
        modelId = prepareSparseEncodingModel();
        BoolQueryBuilder boolQueryBuilder = new BoolQueryBuilder();

        NeuralSparseQueryBuilder sparseEncodingQueryBuilder1 = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_1)
            .queryText(TEST_QUERY_TEXT)
            .modelId(modelId);
        NeuralSparseQueryBuilder sparseEncodingQueryBuilder2 = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_2)
            .queryText(TEST_QUERY_TEXT)
            .modelId(modelId);

        boolQueryBuilder.should(sparseEncodingQueryBuilder1).should(sparseEncodingQueryBuilder2);

        Map<String, Object> searchResponseAsMap = search(TEST_MULTI_NEURAL_SPARSE_FIELD_INDEX_NAME, boolQueryBuilder, 1);
        Map<String, Object> firstInnerHit = getFirstInnerHit(searchResponseAsMap);

        assertEquals("1", firstInnerHit.get("_id"));
        float expectedScore = 2 * computeExpectedScore(modelId, testRankFeaturesDoc, TEST_QUERY_TEXT);
        assertEquals(expectedScore, objectToFloat(firstInnerHit.get("_score")), DELTA);
    }

    /**
     * Tests bool should query with query text:
     * {
     *     "query": {
     *         "bool" : {
     *             "should": [
     *                "neural_sparse": {
     *                  "field1": {
     *                      "query_text": "Hello world a b",
     *                      "model_id": "dcsdcasd"
     *                    }
     *                 },
     *                "match": {
     *                  "field2": "Hello world a b",
     *                 }
     *             ]
     *         }
     *     }
     * }
     */
    @SneakyThrows
    public void testBooleanQuery_withSparseEncodingAndBM25Queries() {
        String modelId = null;
        initializeIndexIfNotExist(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME);
        modelId = prepareSparseEncodingModel();
        BoolQueryBuilder boolQueryBuilder = new BoolQueryBuilder();

        NeuralSparseQueryBuilder sparseEncodingQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_1)
            .queryText(TEST_QUERY_TEXT)
            .modelId(modelId);
        MatchQueryBuilder matchQueryBuilder = new MatchQueryBuilder(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT);
        boolQueryBuilder.should(sparseEncodingQueryBuilder).should(matchQueryBuilder);

        Map<String, Object> searchResponseAsMap = search(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME, boolQueryBuilder, 1);
        Map<String, Object> firstInnerHit = getFirstInnerHit(searchResponseAsMap);

        assertEquals("1", firstInnerHit.get("_id"));
        float minExpectedScore = computeExpectedScore(modelId, testRankFeaturesDoc, TEST_QUERY_TEXT);
        assertTrue(minExpectedScore < objectToFloat(firstInnerHit.get("_score")));
    }

    /**
     * bert-uncased has no Japanese vocabulary, so it analyzes the query text into only [UNK]. The clause then matches
     * nothing, and the other clauses of a compound query still match.
     */
    @SneakyThrows
    public void testQueryTextAndAnalyzer_whenOnlyUnknownTokens_thenMatchNothingAndKeepOtherClauses() {
        try {
            initializeIndexIfNotExist(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME);
            NeuralSparseQueryBuilder onlyUnknownTokens = new NeuralSparseQueryBuilder().fieldName(TEST_NEURAL_SPARSE_FIELD_NAME_1)
                .queryText("パソコン")
                .searchAnalyzer("bert-uncased");
            assertEquals(0, getHitCount(search(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME, onlyUnknownTokens, 1)));

            Request request = new Request("POST", "/" + TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME + "/_search");
            request.setJsonEntity(new SearchSourceBuilder().query(onlyUnknownTokens).toString());
            RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder();
            options.setWarningsHandler(WarningsHandler.PERMISSIVE);
            request.setOptions(options);
            assertEquals(
                List.of(
                    "[neural_sparse] every token of query_text was analyzed into [UNK] by analyzer [bert-uncased], so the query cannot match any document. If the sparse model is multilingual, use a matching analyzer such as [mbert-uncased]."
                ),
                client().performRequest(request).getWarnings()
            );

            BoolQueryBuilder boolQueryBuilder = new BoolQueryBuilder().should(onlyUnknownTokens)
                .should(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT));
            assertEquals(1, getHitCount(search(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME, boolQueryBuilder, 1)));
        } finally {
            wipeOfTestResources(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME, null, null, null);
        }
    }

    @SneakyThrows
    public void testBasicQueryUsingQueryText_whenQueryWrongFieldType_thenFail() {
        String modelId = null;
        initializeIndexIfNotExist(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME);
        modelId = prepareSparseEncodingModel();
        NeuralSparseQueryBuilder sparseEncodingQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_TEXT_FIELD_NAME_1)
            .queryText(TEST_QUERY_TEXT)
            .modelId(modelId);

        expectThrows(ResponseException.class, () -> search(TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME, sparseEncodingQueryBuilder, 1));
    }

    @SneakyThrows
    protected void initializeIndexIfNotExist(String indexName) {
        if (TEST_BASIC_INDEX_NAME.equals(indexName) && !indexExists(indexName)) {
            prepareSparseEncodingIndex(indexName, List.of(TEST_NEURAL_SPARSE_FIELD_NAME_1));
            addSparseEncodingDoc(indexName, "1", List.of(TEST_NEURAL_SPARSE_FIELD_NAME_1), List.of(testRankFeaturesDoc));
            assertEquals(1, getDocCount(indexName));
        }

        if (TEST_MULTI_NEURAL_SPARSE_FIELD_INDEX_NAME.equals(indexName) && !indexExists(indexName)) {
            prepareSparseEncodingIndex(indexName, List.of(TEST_NEURAL_SPARSE_FIELD_NAME_1, TEST_NEURAL_SPARSE_FIELD_NAME_2));
            addSparseEncodingDoc(
                indexName,
                "1",
                List.of(TEST_NEURAL_SPARSE_FIELD_NAME_1, TEST_NEURAL_SPARSE_FIELD_NAME_2),
                List.of(testRankFeaturesDoc, testRankFeaturesDoc)
            );
            assertEquals(1, getDocCount(indexName));
        }

        if (TEST_TEXT_AND_NEURAL_SPARSE_FIELD_INDEX_NAME.equals(indexName) && !indexExists(indexName)) {
            prepareSparseEncodingIndex(indexName, List.of(TEST_NEURAL_SPARSE_FIELD_NAME_1));
            addSparseEncodingDoc(
                indexName,
                "1",
                List.of(TEST_NEURAL_SPARSE_FIELD_NAME_1),
                List.of(testRankFeaturesDoc),
                List.of(TEST_TEXT_FIELD_NAME_1),
                List.of(TEST_QUERY_TEXT)
            );
            assertEquals(1, getDocCount(indexName));
        }

        if (TEST_NESTED_INDEX_NAME.equals(indexName) && !indexExists(indexName)) {
            prepareSparseEncodingIndex(indexName, List.of(TEST_NEURAL_SPARSE_FIELD_NAME_NESTED));
            addSparseEncodingDoc(indexName, "1", List.of(TEST_NEURAL_SPARSE_FIELD_NAME_NESTED), List.of(testRankFeaturesDoc));
            assertEquals(1, getDocCount(TEST_NESTED_INDEX_NAME));
        }
    }
}
