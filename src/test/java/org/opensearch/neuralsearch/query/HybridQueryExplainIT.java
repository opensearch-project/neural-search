/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import com.google.common.primitives.Floats;
import lombok.SneakyThrows;
import org.junit.Before;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.knn.index.query.KNNQueryBuilder;
import org.opensearch.neuralsearch.BaseNeuralSearchIT;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.opensearch.neuralsearch.util.TestUtils.DEFAULT_COMBINATION_METHOD;
import static org.opensearch.neuralsearch.util.TestUtils.DEFAULT_NORMALIZATION_METHOD;
import static org.opensearch.neuralsearch.util.TestUtils.DELTA_FOR_SCORE_ASSERTION;
import static org.opensearch.neuralsearch.util.TestUtils.PARAM_NAME_WEIGHTS;
import static org.opensearch.neuralsearch.util.TestUtils.RELATION_EQUAL_TO;
import static org.opensearch.neuralsearch.util.TestUtils.TEST_DIMENSION;
import static org.opensearch.neuralsearch.util.TestUtils.TEST_SPACE_TYPE;
import static org.opensearch.neuralsearch.util.TestUtils.assertKnnWithinTopDocsExplanation;
import static org.opensearch.neuralsearch.util.TestUtils.createRandomVector;
import static org.opensearch.neuralsearch.util.TestUtils.getMaxScore;
import static org.opensearch.neuralsearch.util.AggregationsTestUtils.getNestedHits;
import static org.opensearch.neuralsearch.util.TestUtils.getTotalHits;
import static org.opensearch.neuralsearch.util.TestUtils.getValueByKey;

public class HybridQueryExplainIT extends BaseNeuralSearchIT {
    private static final String TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME = "test-hybrid-index-explain";
    private static final String TEST_MULTI_DOC_WITH_NESTED_FIELDS_INDEX_NAME = "test-hybrid-index-explain";
    private static final String TEST_MULTI_DOC_INDEX_NAME = "test-hybrid-multi-doc-index-explain";
    private static final String TEST_LARGE_DOCS_INDEX_NAME = "test-hybrid-large-docs-index-explain";

    private static final String TEST_QUERY_TEXT3 = "hello";
    private static final String TEST_QUERY_TEXT4 = "place";
    private static final String TEST_QUERY_TEXT5 = "welcome";
    private static final String TEST_DOC_TEXT1 = "Hello world";
    private static final String TEST_DOC_TEXT2 = "Hi to this place";
    private static final String TEST_DOC_TEXT3 = "We would like to welcome everyone";
    private static final String TEST_KNN_VECTOR_FIELD_NAME_1 = "test-knn-vector-1";
    private static final String TEST_KNN_VECTOR_FIELD_NAME_2 = "test-knn-vector-2";
    private static final String TEST_TEXT_FIELD_NAME_1 = "test-text-field-1";
    private static final String TEST_TEXT_FIELD_NAME_2 = "test-text-field-2";
    private static final String TEST_NESTED_TYPE_FIELD_NAME_1 = "user";
    private static final String NORMALIZATION_TECHNIQUE_L2 = "l2";
    private static final int MAX_NUMBER_OF_DOCS_IN_LARGE_INDEX = 2_000;
    private final float[] testVector1 = createRandomVector(TEST_DIMENSION);
    private final float[] testVector2 = createRandomVector(TEST_DIMENSION);
    private final float[] testVector3 = createRandomVector(TEST_DIMENSION);
    private static final String NORMALIZATION_SEARCH_PIPELINE = "normalization-search-pipeline";
    private static final String RRF_SEARCH_PIPELINE = "rrf-search-pipeline";

    static final Supplier<float[]> TEST_VECTOR_SUPPLIER = () -> new float[768];

    @Before
    public void setUp() throws Exception {
        super.setUp();
        updateClusterSettings();
    }

    @Override
    protected boolean preserveClusterUponCompletion() {
        return true;
    }

    @SneakyThrows
    public void testExplain_whenMultipleSubqueriesAndOneShard_thenSuccessful() {
        initializeIndexIfNotExist(TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME);
        // create search pipeline with both normalization processor and explain response processor
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            DEFAULT_NORMALIZATION_METHOD,
            Map.of(),
            DEFAULT_COMBINATION_METHOD,
            Map.of(),
            true
        );

        TermQueryBuilder termQueryBuilder1 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT3);
        TermQueryBuilder termQueryBuilder2 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT4);
        TermQueryBuilder termQueryBuilder3 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT5);
        BoolQueryBuilder boolQueryBuilder = new BoolQueryBuilder();
        boolQueryBuilder.should(termQueryBuilder2).should(termQueryBuilder3);

        HybridQueryBuilder hybridQueryBuilderNeuralThenTerm = new HybridQueryBuilder();
        hybridQueryBuilderNeuralThenTerm.add(termQueryBuilder1);
        hybridQueryBuilderNeuralThenTerm.add(boolQueryBuilder);

        Map<String, Object> searchResponseAsMap1 = search(
            TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
            hybridQueryBuilderNeuralThenTerm,
            null,
            10,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null
        );
        // Assert
        // search hits
        assertEquals(3, getHitCount(searchResponseAsMap1));

        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap1);
        List<String> ids = new ArrayList<>();
        List<Double> scores = new ArrayList<>();
        for (Map<String, Object> oneHit : hitsNestedList) {
            ids.add((String) oneHit.get("_id"));
            scores.add((Double) oneHit.get("_score"));
        }

        assertTrue(IntStream.range(0, scores.size() - 1).noneMatch(idx -> scores.get(idx) < scores.get(idx + 1)));
        assertEquals(Set.copyOf(ids).size(), ids.size());

        Map<String, Object> total = getTotalHits(searchResponseAsMap1);
        assertNotNull(total.get("value"));
        assertEquals(3, total.get("value"));
        assertNotNull(total.get("relation"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // explain
        Map<String, Object> searchHit1 = hitsNestedList.get(0);
        Map<String, Object> topLevelExplanationsHit1 = getValueByKey(searchHit1, "_explanation");
        assertExplanation(topLevelExplanationsHit1, searchHit1, hitsNestedList, false);
    }

    @SneakyThrows
    public void testExplain_whenMultipleSubqueriesAndMultipleShards_thenSuccessful() {
        initializeIndexIfNotExist(TEST_MULTI_DOC_INDEX_NAME);
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            NORMALIZATION_TECHNIQUE_L2,
            Map.of(),
            DEFAULT_COMBINATION_METHOD,
            Map.of(PARAM_NAME_WEIGHTS, Arrays.toString(new float[] { 0.3f, 0.7f })),
            true
        );

        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
        KNNQueryBuilder knnQueryBuilder = KNNQueryBuilder.builder()
            .fieldName(TEST_KNN_VECTOR_FIELD_NAME_1)
            .vector(createRandomVector(TEST_DIMENSION))
            .k(10)
            .build();
        hybridQueryBuilder.add(QueryBuilders.existsQuery(TEST_TEXT_FIELD_NAME_1));
        hybridQueryBuilder.add(knnQueryBuilder);

        Map<String, Object> searchResponseAsMap = search(
            TEST_MULTI_DOC_INDEX_NAME,
            hybridQueryBuilder,
            null,
            10,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null
        );
        // Assert
        // basic sanity check for search hits
        assertEquals(4, getHitCount(searchResponseAsMap));
        assertTrue(getMaxScore(searchResponseAsMap).isPresent());
        float actualMaxScore = getMaxScore(searchResponseAsMap).get();
        assertTrue(actualMaxScore > 0);
        Map<String, Object> total = getTotalHits(searchResponseAsMap);
        assertNotNull(total.get("value"));
        assertEquals(4, total.get("value"));
        assertNotNull(total.get("relation"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // explain, hit 1
        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap);
        Map<String, Object> searchHit1 = hitsNestedList.get(0);
        Map<String, Object> explanationForHit1 = getValueByKey(searchHit1, "_explanation");
        assertNotNull(explanationForHit1);
        assertEquals((double) searchHit1.get("_score"), (double) explanationForHit1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        String expectedTopLevelDescription = "arithmetic_mean, weights [0.3, 0.7] combination of:";
        assertEquals(expectedTopLevelDescription, explanationForHit1.get("description"));
        List<Map<String, Object>> hit1Details = getListOfValues(explanationForHit1, "details");
        assertEquals(2, hit1Details.size());
        // two sub-queries meaning we do have two detail objects with separate query level details
        Map<String, Object> hit1DetailsForHit1 = hit1Details.get(0);
        assertTrue((double) hit1DetailsForHit1.get("value") > 0.5f);
        assertEquals("l2 normalization of:", hit1DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit1DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit1 = getListOfValues(hit1DetailsForHit1, "details").get(0);
        assertEquals("ConstantScore(FieldExistsQuery [field=test-text-field-1])", explanationsHit1.get("description"));
        assertTrue((double) explanationsHit1.get("value") > 0.5f);
        assertEquals(0, ((List) explanationsHit1.get("details")).size());

        Map<String, Object> hit1DetailsForHit2 = hit1Details.get(1);
        assertTrue((double) hit1DetailsForHit2.get("value") > 0.0f);
        assertEquals("l2 normalization of:", hit1DetailsForHit2.get("description"));
        assertEquals(1, ((List) hit1DetailsForHit2.get("details")).size());

        Map<String, Object> explanationsHit2 = getListOfValues(hit1DetailsForHit2, "details").get(0);
        assertKnnWithinTopDocsExplanation(3, explanationsHit2.get("description"));
        assertTrue((double) explanationsHit2.get("value") > 0.0f);
        assertEquals(0, ((List) explanationsHit2.get("details")).size());

        // hit 2
        Map<String, Object> searchHit2 = hitsNestedList.get(1);
        Map<String, Object> explanationForHit2 = getValueByKey(searchHit2, "_explanation");
        assertNotNull(explanationForHit2);
        assertEquals((double) searchHit2.get("_score"), (double) explanationForHit2.get("value"), DELTA_FOR_SCORE_ASSERTION);

        assertEquals(expectedTopLevelDescription, explanationForHit2.get("description"));
        List<Map<String, Object>> hit2Details = getListOfValues(explanationForHit2, "details");
        assertEquals(2, hit2Details.size());

        Map<String, Object> hit2DetailsForHit1 = hit2Details.get(0);
        assertTrue((double) hit2DetailsForHit1.get("value") > 0.5f);
        assertEquals("l2 normalization of:", hit2DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit2DetailsForHit1.get("details")).size());

        Map<String, Object> hit2DetailsForHit2 = hit2Details.get(1);
        assertTrue((double) hit2DetailsForHit2.get("value") > 0.0f);
        assertEquals("l2 normalization of:", hit2DetailsForHit2.get("description"));
        assertEquals(1, ((List) hit2DetailsForHit2.get("details")).size());

        // hit 3
        Map<String, Object> searchHit3 = hitsNestedList.get(2);
        Map<String, Object> explanationForHit3 = getValueByKey(searchHit3, "_explanation");
        assertNotNull(explanationForHit3);
        assertEquals((double) searchHit3.get("_score"), (double) explanationForHit3.get("value"), DELTA_FOR_SCORE_ASSERTION);

        assertEquals(expectedTopLevelDescription, explanationForHit3.get("description"));
        List<Map<String, Object>> hit3Details = getListOfValues(explanationForHit3, "details");
        assertEquals(1, hit3Details.size());

        Map<String, Object> hit3DetailsForHit1 = hit3Details.get(0);
        assertTrue((double) hit3DetailsForHit1.get("value") > 0.5f);
        assertEquals("l2 normalization of:", hit3DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit3DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit3 = getListOfValues(hit3DetailsForHit1, "details").get(0);
        assertKnnWithinTopDocsExplanation(3, explanationsHit3.get("description"));
        assertEquals(0, getListOfValues(explanationsHit3, "details").size());
        assertTrue((double) explanationsHit3.get("value") > 0.0f);

        // hit 4
        Map<String, Object> searchHit4 = hitsNestedList.get(3);
        Map<String, Object> explanationForHit4 = getValueByKey(searchHit4, "_explanation");
        assertNotNull(explanationForHit4);
        assertEquals((double) searchHit4.get("_score"), (double) explanationForHit4.get("value"), DELTA_FOR_SCORE_ASSERTION);

        assertEquals(expectedTopLevelDescription, explanationForHit4.get("description"));
        List<Map<String, Object>> hit4Details = getListOfValues(explanationForHit4, "details");
        assertEquals(1, hit4Details.size());

        Map<String, Object> hit4DetailsForHit1 = hit4Details.get(0);
        assertTrue((double) hit4DetailsForHit1.get("value") > 0.5f);
        assertEquals("l2 normalization of:", hit4DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit4DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit4 = getListOfValues(hit4DetailsForHit1, "details").get(0);
        assertEquals("ConstantScore(FieldExistsQuery [field=test-text-field-1])", explanationsHit4.get("description"));
        assertEquals(0, getListOfValues(explanationsHit4, "details").size());
        assertTrue((double) explanationsHit4.get("value") > 0.0f);
    }

    @SneakyThrows
    public void testExplanationResponseProcessor_whenProcessorIsNotConfigured_thenResponseHasQueryExplanations() {
        initializeIndexIfNotExist(TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME);
        // create search pipeline with normalization processor, no explanation response processor
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            DEFAULT_NORMALIZATION_METHOD,
            Map.of(),
            DEFAULT_COMBINATION_METHOD,
            Map.of(),
            false
        );

        TermQueryBuilder termQueryBuilder1 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT3);
        TermQueryBuilder termQueryBuilder2 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT4);
        TermQueryBuilder termQueryBuilder3 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT5);
        BoolQueryBuilder boolQueryBuilder = new BoolQueryBuilder();
        boolQueryBuilder.should(termQueryBuilder2).should(termQueryBuilder3);

        HybridQueryBuilder hybridQueryBuilderNeuralThenTerm = new HybridQueryBuilder();
        hybridQueryBuilderNeuralThenTerm.add(termQueryBuilder1);
        hybridQueryBuilderNeuralThenTerm.add(boolQueryBuilder);

        Map<String, Object> searchResponseAsMap1 = search(
            TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
            hybridQueryBuilderNeuralThenTerm,
            null,
            10,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null
        );
        // Assert
        // search hits
        assertEquals(3, getHitCount(searchResponseAsMap1));

        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap1);
        List<String> ids = new ArrayList<>();
        List<Double> scores = new ArrayList<>();
        for (Map<String, Object> oneHit : hitsNestedList) {
            ids.add((String) oneHit.get("_id"));
            scores.add((Double) oneHit.get("_score"));
        }

        assertTrue(IntStream.range(0, scores.size() - 1).noneMatch(idx -> scores.get(idx) < scores.get(idx + 1)));
        assertEquals(Set.copyOf(ids).size(), ids.size());

        Map<String, Object> total = getTotalHits(searchResponseAsMap1);
        assertNotNull(total.get("value"));
        assertEquals(3, total.get("value"));
        assertNotNull(total.get("relation"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // explain
        // Assert the per-document explanation trees keyed by _id rather than by hit position. Documents "1"
        // ("hello") and "2" ("place") both normalize to the same combined score (each is the sole/maximum match
        // of its own sub-query leg, so min_max maps both to 1.0 in-leg and they combine to an identical score),
        // so their relative rank is decided by a shard/segment tie-break and is not deterministic. Looking each
        // hit up by _id keeps every structural check while removing the ordering dependency.
        Map<String, Map<String, Object>> explanationById = new HashMap<>();
        for (Map<String, Object> oneHit : hitsNestedList) {
            explanationById.put((String) oneHit.get("_id"), getValueByKey(oneHit, "_explanation"));
        }
        String expectedTopLevelDescription = "combined score of:";

        // doc "2" ("Hi to this place"): sub-query 0 ("hello") does not match; sub-query 1 matches on "place"
        Map<String, Object> explanationDoc2 = explanationById.get("2");
        assertNotNull(explanationDoc2);
        assertEquals(0.343f, (double) explanationDoc2.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals(expectedTopLevelDescription, explanationDoc2.get("description"));
        List<Map<String, Object>> subQueriesDoc2 = getListOfValues(explanationDoc2, "details");
        assertEquals(2, subQueriesDoc2.size());

        Map<String, Object> doc2SubQuery0 = subQueriesDoc2.get(0);
        assertEquals(0.0f, (double) doc2SubQuery0.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("no matching term", doc2SubQuery0.get("description"));
        assertEquals(0, getListOfValues(doc2SubQuery0, "details").size());

        Map<String, Object> doc2SubQuery1 = subQueriesDoc2.get(1);
        assertEquals(0.343f, (double) doc2SubQuery1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("sum of:", doc2SubQuery1.get("description"));
        assertEquals(1, getListOfValues(doc2SubQuery1, "details").size());

        Map<String, Object> doc2Weight = getListOfValues(doc2SubQuery1, "details").get(0);
        assertEquals("weight(test-text-field-1:place in 0) [PerFieldSimilarity], result of:", doc2Weight.get("description"));
        assertEquals(0.343f, (double) doc2Weight.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals(1, getListOfValues(doc2Weight, "details").size());

        Map<String, Object> doc2Score = getListOfValues(doc2Weight, "details").get(0);
        assertEquals(0.343f, (double) doc2Score.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("score(freq=1.0), computed as boost * idf * tf from:", doc2Score.get("description"));
        assertEquals(2, getListOfValues(doc2Score, "details").size());

        Map<String, Object> doc2Idf = getListOfValues(doc2Score, "details").get(0);
        assertEquals(0.693f, (double) doc2Idf.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("idf, computed as log(1 + (N - n + 0.5) / (n + 0.5)) from:", doc2Idf.get("description"));
        assertFalse(getListOfValues(doc2Idf, "details").isEmpty());

        Map<String, Object> doc2Tf = getListOfValues(doc2Score, "details").get(1);
        assertEquals(0.495f, (double) doc2Tf.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("tf, computed as freq / (freq + k1 * (1 - b + b * dl / avgdl)) from:", doc2Tf.get("description"));
        assertFalse(getListOfValues(doc2Tf, "details").isEmpty());

        // doc "1" ("Hello world"): sub-query 0 matches on "hello"; sub-query 1 ("place"/"welcome") does not match
        Map<String, Object> explanationDoc1 = explanationById.get("1");
        assertNotNull(explanationDoc1);
        assertEquals(0.13f, (double) explanationDoc1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals(expectedTopLevelDescription, explanationDoc1.get("description"));
        List<Map<String, Object>> subQueriesDoc1 = getListOfValues(explanationDoc1, "details");
        assertEquals(2, subQueriesDoc1.size());

        Map<String, Object> doc1SubQuery0 = subQueriesDoc1.get(0);
        assertEquals(0.13f, (double) doc1SubQuery0.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("weight(test-text-field-1:hello in 0) [PerFieldSimilarity], result of:", doc1SubQuery0.get("description"));
        assertEquals(1, getListOfValues(doc1SubQuery0, "details").size());

        Map<String, Object> doc1Score = getListOfValues(doc1SubQuery0, "details").get(0);
        assertEquals(0.13f, (double) doc1Score.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("score(freq=1.0), computed as boost * idf * tf from:", doc1Score.get("description"));
        assertEquals(2, getListOfValues(doc1Score, "details").size());

        // sub-query 1 did not match this document; assert value and description only. The number of child
        // "no match on optional clause" entries under "No matching clauses" is a Lucene BooleanQuery rendering
        // detail (one per optional clause) and is not part of the hybrid explanation contract.
        Map<String, Object> doc1SubQuery1 = subQueriesDoc1.get(1);
        assertEquals(0.0f, (double) doc1SubQuery1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("No matching clauses", doc1SubQuery1.get("description"));

        // doc "3" ("We would like to welcome everyone"): sub-query 0 does not match; sub-query 1 matches on "welcome"
        Map<String, Object> explanationDoc3 = explanationById.get("3");
        assertNotNull(explanationDoc3);
        assertEquals(0.291f, (double) explanationDoc3.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals(expectedTopLevelDescription, explanationDoc3.get("description"));
        List<Map<String, Object>> subQueriesDoc3 = getListOfValues(explanationDoc3, "details");
        assertEquals(2, subQueriesDoc3.size());

        Map<String, Object> doc3SubQuery0 = subQueriesDoc3.get(0);
        assertEquals(0.0f, (double) doc3SubQuery0.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("no matching term", doc3SubQuery0.get("description"));
        assertEquals(0, getListOfValues(doc3SubQuery0, "details").size());

        Map<String, Object> doc3SubQuery1 = subQueriesDoc3.get(1);
        assertEquals(0.291f, (double) doc3SubQuery1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("sum of:", doc3SubQuery1.get("description"));
        assertEquals(1, getListOfValues(doc3SubQuery1, "details").size());

        Map<String, Object> doc3Weight = getListOfValues(doc3SubQuery1, "details").get(0);
        assertEquals("weight(test-text-field-1:welcome in 0) [PerFieldSimilarity], result of:", doc3Weight.get("description"));
        assertEquals(0.291f, (double) doc3Weight.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals(1, getListOfValues(doc3Weight, "details").size());

        Map<String, Object> doc3Score = getListOfValues(doc3Weight, "details").get(0);
        assertEquals(0.291f, (double) doc3Score.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("score(freq=1.0), computed as boost * idf * tf from:", doc3Score.get("description"));
        assertEquals(2, getListOfValues(doc3Score, "details").size());

        Map<String, Object> doc3Idf = getListOfValues(doc3Score, "details").get(0);
        assertEquals(0.693f, (double) doc3Idf.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("idf, computed as log(1 + (N - n + 0.5) / (n + 0.5)) from:", doc3Idf.get("description"));
        assertFalse(getListOfValues(doc3Idf, "details").isEmpty());

        Map<String, Object> doc3Tf = getListOfValues(doc3Score, "details").get(1);
        assertEquals(0.420f, (double) doc3Tf.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals("tf, computed as freq / (freq + k1 * (1 - b + b * dl / avgdl)) from:", doc3Tf.get("description"));
        assertFalse(getListOfValues(doc3Tf, "details").isEmpty());
    }

    @SneakyThrows
    public void testExplain_whenLargeNumberOfDocuments_thenSuccessful() {
        initializeIndexIfNotExist(TEST_LARGE_DOCS_INDEX_NAME);
        // create search pipeline with both normalization processor and explain response processor
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            DEFAULT_NORMALIZATION_METHOD,
            Map.of(),
            DEFAULT_COMBINATION_METHOD,
            Map.of(),
            true
        );

        TermQueryBuilder termQueryBuilder = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT3);
        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
        hybridQueryBuilder.add(termQueryBuilder);

        Map<String, Object> searchResponseAsMap = search(
            TEST_LARGE_DOCS_INDEX_NAME,
            hybridQueryBuilder,
            null,
            MAX_NUMBER_OF_DOCS_IN_LARGE_INDEX,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null
        );

        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap);
        assertNotNull(hitsNestedList);
        assertFalse(hitsNestedList.isEmpty());

        // Verify total hits
        Map<String, Object> total = getTotalHits(searchResponseAsMap);
        assertNotNull(total.get("value"));
        assertTrue((int) total.get("value") > 0);
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // Sanity checks for each hit's explanation
        for (Map<String, Object> hit : hitsNestedList) {
            // Verify score is positive
            double score = (double) hit.get("_score");
            assertTrue("Score should be positive", score > 0.0);

            // Basic explanation structure checks
            Map<String, Object> explanation = getValueByKey(hit, "_explanation");
            assertNotNull(explanation);
            assertEquals("arithmetic_mean combination of:", explanation.get("description"));
            Map<String, Object> hitDetailsForHit = getListOfValues(explanation, "details").get(0);
            assertTrue((double) hitDetailsForHit.get("value") > 0.0f);
            assertEquals("min_max normalization of:", hitDetailsForHit.get("description"));
            Map<String, Object> subQueryDetailsForHit = getListOfValues(hitDetailsForHit, "details").get(0);
            assertTrue((double) subQueryDetailsForHit.get("value") > 0.0f);
            assertFalse(subQueryDetailsForHit.get("description").toString().isEmpty());
            assertEquals(1, getListOfValues(subQueryDetailsForHit, "details").size());
        }
        // Verify scores are properly ordered
        List<Double> scores = new ArrayList<>();
        for (Map<String, Object> hit : hitsNestedList) {
            scores.add((Double) hit.get("_score"));
        }
        assertTrue(IntStream.range(0, scores.size() - 1).noneMatch(i -> scores.get(i) < scores.get(i + 1)));
    }

    @SneakyThrows
    public void testSpecificQueryTypes_whenMultiMatchAndKnn_thenSuccessful() {
        initializeIndexIfNotExist(TEST_LARGE_DOCS_INDEX_NAME);
        // create search pipeline with both normalization processor and explain response processor
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            DEFAULT_NORMALIZATION_METHOD,
            Map.of(),
            DEFAULT_COMBINATION_METHOD,
            Map.of(),
            true
        );

        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
        hybridQueryBuilder.add(QueryBuilders.multiMatchQuery(TEST_QUERY_TEXT3, TEST_TEXT_FIELD_NAME_1, TEST_TEXT_FIELD_NAME_2));
        hybridQueryBuilder.add(
            KNNQueryBuilder.builder().k(10).fieldName(TEST_KNN_VECTOR_FIELD_NAME_1).vector(TEST_VECTOR_SUPPLIER.get()).build()
        );

        Map<String, Object> searchResponseAsMap = search(
            TEST_LARGE_DOCS_INDEX_NAME,
            hybridQueryBuilder,
            null,
            MAX_NUMBER_OF_DOCS_IN_LARGE_INDEX,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null
        );

        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap);
        assertNotNull(hitsNestedList);
        assertFalse(hitsNestedList.isEmpty());

        // Verify total hits
        Map<String, Object> total = getTotalHits(searchResponseAsMap);
        assertNotNull(total.get("value"));
        assertTrue((int) total.get("value") > 0);
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // Sanity checks for each hit's explanation
        for (Map<String, Object> hit : hitsNestedList) {
            // Verify score is positive
            double score = (double) hit.get("_score");
            assertTrue("Score should be positive", score > 0.0);

            // Basic explanation structure checks
            Map<String, Object> explanation = getValueByKey(hit, "_explanation");
            assertNotNull(explanation);
            assertEquals("arithmetic_mean combination of:", explanation.get("description"));
            Map<String, Object> hitDetailsForHit = getListOfValues(explanation, "details").get(0);
            org.hamcrest.MatcherAssert.assertThat((double) hitDetailsForHit.get("value"), greaterThanOrEqualTo(0.0));
            assertEquals("min_max normalization of:", hitDetailsForHit.get("description"));
            Map<String, Object> subQueryDetailsForHit = getListOfValues(hitDetailsForHit, "details").get(0);
            org.hamcrest.MatcherAssert.assertThat((double) subQueryDetailsForHit.get("value"), greaterThanOrEqualTo(0.0));
            assertFalse(subQueryDetailsForHit.get("description").toString().isEmpty());
            assertNotNull(getListOfValues(subQueryDetailsForHit, "details"));
        }
        // Verify scores are properly ordered
        List<Double> scores = new ArrayList<>();
        for (Map<String, Object> hit : hitsNestedList) {
            scores.add((Double) hit.get("_score"));
        }
        assertTrue(IntStream.range(0, scores.size() - 1).noneMatch(i -> scores.get(i) < scores.get(i + 1)));
    }

    @SneakyThrows
    public void testExplain_whenRRFProcessor_thenSuccessful() {
        initializeIndexIfNotExist(TEST_MULTI_DOC_INDEX_NAME);
        createRRFSearchPipeline(RRF_SEARCH_PIPELINE, Arrays.asList(), true);

        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
        KNNQueryBuilder knnQueryBuilder = KNNQueryBuilder.builder()
            .fieldName(TEST_KNN_VECTOR_FIELD_NAME_1)
            .vector(createRandomVector(TEST_DIMENSION))
            .k(10)
            .build();
        hybridQueryBuilder.add(QueryBuilders.existsQuery(TEST_TEXT_FIELD_NAME_1));
        hybridQueryBuilder.add(knnQueryBuilder);

        Map<String, Object> searchResponseAsMap = search(
            TEST_MULTI_DOC_INDEX_NAME,
            hybridQueryBuilder,
            null,
            10,
            Map.of("search_pipeline", RRF_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null
        );
        // Assert
        // basic sanity check for search hits
        assertEquals(4, getHitCount(searchResponseAsMap));
        assertTrue(getMaxScore(searchResponseAsMap).isPresent());
        float actualMaxScore = getMaxScore(searchResponseAsMap).get();
        assertTrue(actualMaxScore > 0);
        Map<String, Object> total = getTotalHits(searchResponseAsMap);
        assertNotNull(total.get("value"));
        assertEquals(4, total.get("value"));
        assertNotNull(total.get("relation"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // explain, hit 1
        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap);
        Map<String, Object> searchHit1 = hitsNestedList.get(0);
        Map<String, Object> explanationForHit1 = getValueByKey(searchHit1, "_explanation");
        assertNotNull(explanationForHit1);
        assertEquals((double) searchHit1.get("_score"), (double) explanationForHit1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        String expectedTopLevelDescription = "rrf combination of:";
        assertEquals(expectedTopLevelDescription, explanationForHit1.get("description"));
        List<Map<String, Object>> hit1Details = getListOfValues(explanationForHit1, "details");
        assertEquals(2, hit1Details.size());
        // two sub-queries meaning we do have two detail objects with separate query level details
        Map<String, Object> hit1DetailsForHit1 = hit1Details.get(0);
        assertTrue((double) hit1DetailsForHit1.get("value") > DELTA_FOR_SCORE_ASSERTION);
        assertEquals("rrf, rank_constant [60] normalization of:", hit1DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit1DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit1 = getListOfValues(hit1DetailsForHit1, "details").get(0);
        assertEquals("ConstantScore(FieldExistsQuery [field=test-text-field-1])", explanationsHit1.get("description"));
        assertTrue((double) explanationsHit1.get("value") > 0.5f);
        assertEquals(0, ((List) explanationsHit1.get("details")).size());

        Map<String, Object> hit1DetailsForHit2 = hit1Details.get(1);
        assertTrue((double) hit1DetailsForHit2.get("value") > 0.0f);
        assertEquals("rrf, rank_constant [60] normalization of:", hit1DetailsForHit2.get("description"));
        assertEquals(1, ((List) hit1DetailsForHit2.get("details")).size());

        Map<String, Object> explanationsHit2 = getListOfValues(hit1DetailsForHit2, "details").get(0);
        assertKnnWithinTopDocsExplanation(3, explanationsHit2.get("description"));
        assertTrue((double) explanationsHit2.get("value") > 0.0f);
        assertEquals(0, ((List) explanationsHit2.get("details")).size());

        // hit 2
        Map<String, Object> searchHit2 = hitsNestedList.get(1);
        Map<String, Object> explanationForHit2 = getValueByKey(searchHit2, "_explanation");
        assertNotNull(explanationForHit2);
        assertEquals((double) searchHit2.get("_score"), (double) explanationForHit2.get("value"), DELTA_FOR_SCORE_ASSERTION);

        assertEquals(expectedTopLevelDescription, explanationForHit2.get("description"));
        List<Map<String, Object>> hit2Details = getListOfValues(explanationForHit2, "details");
        assertEquals(2, hit2Details.size());

        Map<String, Object> hit2DetailsForHit1 = hit2Details.get(0);
        assertTrue((double) hit2DetailsForHit1.get("value") > DELTA_FOR_SCORE_ASSERTION);
        assertEquals("rrf, rank_constant [60] normalization of:", hit2DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit2DetailsForHit1.get("details")).size());

        Map<String, Object> hit2DetailsForHit2 = hit2Details.get(1);
        assertTrue((double) hit2DetailsForHit2.get("value") > DELTA_FOR_SCORE_ASSERTION);
        assertEquals("rrf, rank_constant [60] normalization of:", hit2DetailsForHit2.get("description"));
        assertEquals(1, ((List) hit2DetailsForHit2.get("details")).size());

        // hit 3
        Map<String, Object> searchHit3 = hitsNestedList.get(2);
        Map<String, Object> explanationForHit3 = getValueByKey(searchHit3, "_explanation");
        assertNotNull(explanationForHit3);
        assertEquals((double) searchHit3.get("_score"), (double) explanationForHit3.get("value"), DELTA_FOR_SCORE_ASSERTION);

        assertEquals(expectedTopLevelDescription, explanationForHit3.get("description"));
        List<Map<String, Object>> hit3Details = getListOfValues(explanationForHit3, "details");
        assertEquals(1, hit3Details.size());

        Map<String, Object> hit3DetailsForHit1 = hit3Details.get(0);
        assertTrue((double) hit3DetailsForHit1.get("value") > .0f);
        assertEquals("rrf, rank_constant [60] normalization of:", hit3DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit3DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit3 = getListOfValues(hit3DetailsForHit1, "details").get(0);
        assertKnnWithinTopDocsExplanation(3, explanationsHit3.get("description"));
        assertEquals(0, getListOfValues(explanationsHit3, "details").size());
        assertTrue((double) explanationsHit3.get("value") > 0.0f);

        // hit 4
        Map<String, Object> searchHit4 = hitsNestedList.get(3);
        Map<String, Object> explanationForHit4 = getValueByKey(searchHit4, "_explanation");
        assertNotNull(explanationForHit4);
        assertEquals((double) searchHit4.get("_score"), (double) explanationForHit4.get("value"), DELTA_FOR_SCORE_ASSERTION);

        assertEquals(expectedTopLevelDescription, explanationForHit4.get("description"));
        List<Map<String, Object>> hit4Details = getListOfValues(explanationForHit4, "details");
        assertEquals(1, hit4Details.size());

        Map<String, Object> hit4DetailsForHit1 = hit4Details.get(0);
        assertTrue((double) hit4DetailsForHit1.get("value") > DELTA_FOR_SCORE_ASSERTION);
        assertEquals("rrf, rank_constant [60] normalization of:", hit4DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit4DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit4 = getListOfValues(hit4DetailsForHit1, "details").get(0);
        assertEquals("ConstantScore(FieldExistsQuery [field=test-text-field-1])", explanationsHit4.get("description"));
        assertEquals(0, getListOfValues(explanationsHit4, "details").size());
        assertTrue((double) explanationsHit4.get("value") > 0.0f);
    }

    @SneakyThrows
    public void testExplain_whenMinMaxNormalizationWithLowerBounds_thenSuccessful() {
        initializeIndexIfNotExist(TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME);
        // create search pipeline with both normalization processor and explain response processor
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            DEFAULT_NORMALIZATION_METHOD,
            Map.of(
                "lower_bounds",
                List.of(
                    Map.of("mode", "apply", "min_score", Float.toString(0.01f)),
                    Map.of("mode", "clip", "min_score", Float.toString(0.0f))
                )
            ),
            DEFAULT_COMBINATION_METHOD,
            Map.of(),
            true
        );

        TermQueryBuilder termQueryBuilder1 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT3);
        TermQueryBuilder termQueryBuilder2 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT4);
        TermQueryBuilder termQueryBuilder3 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT5);
        BoolQueryBuilder boolQueryBuilder = new BoolQueryBuilder();
        boolQueryBuilder.should(termQueryBuilder2).should(termQueryBuilder3);

        HybridQueryBuilder hybridQueryBuilderNeuralThenTerm = new HybridQueryBuilder();
        hybridQueryBuilderNeuralThenTerm.add(termQueryBuilder1);
        hybridQueryBuilderNeuralThenTerm.add(boolQueryBuilder);

        Map<String, Object> searchResponseAsMap1 = search(
            TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
            hybridQueryBuilderNeuralThenTerm,
            null,
            10,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", "true"),
            null
        );
        // Assert
        // search hits
        assertEquals(3, getHitCount(searchResponseAsMap1));

        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap1);
        List<String> ids = new ArrayList<>();
        List<Double> scores = new ArrayList<>();
        for (Map<String, Object> oneHit : hitsNestedList) {
            ids.add((String) oneHit.get("_id"));
            scores.add((Double) oneHit.get("_score"));
        }

        assertTrue(IntStream.range(0, scores.size() - 1).noneMatch(idx -> scores.get(idx) < scores.get(idx + 1)));
        assertEquals(Set.copyOf(ids).size(), ids.size());

        Map<String, Object> total = getTotalHits(searchResponseAsMap1);
        assertNotNull(total.get("value"));
        assertEquals(3, total.get("value"));
        assertNotNull(total.get("relation"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // explain
        Map<String, Object> searchHit1 = hitsNestedList.get(0);
        Map<String, Object> topLevelExplanationsHit1 = getValueByKey(searchHit1, "_explanation");
        assertExplanation(topLevelExplanationsHit1, searchHit1, hitsNestedList, true);
    }

    @SneakyThrows
    public void testExplain_whenEnabled_thenScoresAndOrderMatchRequestWithoutExplain() {
        // l2 only drifts on more than one shard (float rounding of the second pass), so run both layouts
        for (int shards : List.of(1, 3)) {
            String indexName = "test-hybrid-explain-scores-unchanged-" + shards;
            createIndex(
                indexName,
                String.format(
                    Locale.ROOT,
                    "{\"settings\": {\"number_of_shards\": %d, \"number_of_replicas\": 0}, \"mappings\": {\"properties\": {\"%s\": {\"type\": \"text\"}}}}",
                    shards,
                    TEST_TEXT_FIELD_NAME_1
                )
            );
            // every document matches "spindle" with a different amount of padding, every even id also matches "motor"
            List<Map<String, String>> docs = new ArrayList<>();
            for (int id = 1; id <= 20; id++) {
                String text = "spindle" + " w".repeat(id % 7) + (id % 2 == 0 ? " motor".repeat(1 + id % 3) : "");
                docs.add(Map.of("id", Integer.toString(id), "text", text));
            }
            bulkAddDocuments(indexName, TEST_TEXT_FIELD_NAME_1, "_none", docs);

            HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
            hybridQueryBuilder.add(QueryBuilders.matchQuery(TEST_TEXT_FIELD_NAME_1, "spindle"));
            hybridQueryBuilder.add(QueryBuilders.matchQuery(TEST_TEXT_FIELD_NAME_1, "motor"));

            for (String technique : List.of("min_max", "z_score", "l2", "rrf")) {
                String pipeline = "explain-scores-unchanged-" + technique;
                if ("rrf".equals(technique)) {
                    createRRFSearchPipeline(pipeline, List.of(), true);
                } else {
                    createSearchPipeline(pipeline, technique, Map.of(), DEFAULT_COMBINATION_METHOD, Map.of(), true);
                }
                String label = technique + " on " + shards + " shard(s)";
                List<Map<String, Object>> withoutExplain = searchHybridWithMinScore(indexName, hybridQueryBuilder, pipeline, false, null);
                assertExplainDoesNotChangeHits(
                    label,
                    technique,
                    withoutExplain,
                    searchHybridWithMinScore(indexName, hybridQueryBuilder, pipeline, true, null)
                );

                // min_score filters the combined scores, and the response processor pairs hits with explanations by
                // position. Before the fix the explanations were filtered on once-normalized scores and the hits on
                // twice-normalized ones: with z_score on 1 shard this min_score kept 2 explanations for 4 hits, a 500
                float minScore = (float) (((double) withoutExplain.get(1).get("_score") + (double) withoutExplain.get(2).get("_score"))
                    / 2);
                assertExplainDoesNotChangeHits(
                    label + " with min_score " + minScore,
                    technique,
                    searchHybridWithMinScore(indexName, hybridQueryBuilder, pipeline, false, minScore),
                    searchHybridWithMinScore(indexName, hybridQueryBuilder, pipeline, true, minScore)
                );
            }
        }
    }

    private List<Map<String, Object>> searchHybridWithMinScore(
        final String indexName,
        final HybridQueryBuilder hybridQueryBuilder,
        final String pipeline,
        final boolean explain,
        final Float minScore
    ) {
        return getNestedHits(
            search(
                indexName,
                hybridQueryBuilder,
                null,
                20,
                Map.of("search_pipeline", pipeline, "explain", Boolean.toString(explain)),
                null,
                null,
                null,
                false,
                null,
                0,
                null,
                null,
                null,
                null,
                null,
                null,
                minScore
            )
        );
    }

    @SuppressWarnings("unchecked")
    private void assertExplainDoesNotChangeHits(
        final String label,
        final String technique,
        final List<Map<String, Object>> withoutExplain,
        final List<Map<String, Object>> withExplain
    ) {
        assertEquals(label, withoutExplain.size(), withExplain.size());
        for (int i = 0; i < withoutExplain.size(); i++) {
            assertEquals(label + " _id at position " + i, withoutExplain.get(i).get("_id"), withExplain.get(i).get("_id"));
            double score = (double) withoutExplain.get(i).get("_score");
            assertEquals(label + " _score at position " + i, score, (double) withExplain.get(i).get("_score"), 0.0);

            // the top node is the shipped _score; its children are the normalized sub-query scores it was combined from:
            // rrf sums them, arithmetic_mean divides by both equal-weight sub-queries, matched or not
            Map<String, Object> explanation = (Map<String, Object>) withExplain.get(i).get("_explanation");
            assertEquals(label + " explanation value at position " + i, score, (double) explanation.get("value"), 0.0);
            double sumOfChildren = 0;
            for (Map<String, Object> child : (List<Map<String, Object>>) explanation.get("details")) {
                sumOfChildren += (double) child.get("value");
            }
            double combinedChildren = "rrf".equals(technique) ? sumOfChildren : sumOfChildren / 2;
            assertEquals(label + " explanation children at position " + i, score, combinedChildren, 1e-5);
        }
    }

    @SneakyThrows
    public void testExplain_whenMultipleSubqueriesAndOneShard_withMinScoreFilterNone_thenSuccessful() {
        testExplain_whenMultipleSubqueriesAndOneShard_withMinScore_thenSuccessful(0.0005f, 3, 3);
    }

    @SneakyThrows
    public void testExplain_whenMultipleSubqueriesAndOneShard_withMinScoreFilterSome_thenSuccessful() {
        testExplain_whenMultipleSubqueriesAndOneShard_withMinScore_thenSuccessful(0.5f, 2, 2);
    }

    @SneakyThrows
    private void testExplain_whenMultipleSubqueriesAndOneShard_withMinScore_thenSuccessful(
        Float minScore,
        int expectedCollectedHits,
        int expectedTotalHits
    ) {
        initializeIndexIfNotExist(TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME);
        // create search pipeline with both normalization processor and explain response processor
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            DEFAULT_NORMALIZATION_METHOD,
            Map.of(),
            DEFAULT_COMBINATION_METHOD,
            Map.of(),
            true
        );

        TermQueryBuilder termQueryBuilder1 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT3);
        TermQueryBuilder termQueryBuilder2 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT4);
        TermQueryBuilder termQueryBuilder3 = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT5);
        BoolQueryBuilder boolQueryBuilder = new BoolQueryBuilder();
        boolQueryBuilder.should(termQueryBuilder2).should(termQueryBuilder3);

        HybridQueryBuilder hybridQueryBuilderNeuralThenTerm = new HybridQueryBuilder();
        hybridQueryBuilderNeuralThenTerm.add(termQueryBuilder1);
        hybridQueryBuilderNeuralThenTerm.add(boolQueryBuilder);

        Map<String, Object> searchResponseAsMap1 = search(
            TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
            hybridQueryBuilderNeuralThenTerm,
            null,
            10,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null,
            null,
            null,
            false,
            null,
            0,
            null,
            null,
            null,
            null,
            null,
            null,
            minScore
        );
        // Assert
        // search hits
        assertEquals(expectedCollectedHits, getHitCount(searchResponseAsMap1));

        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap1);
        List<String> ids = new ArrayList<>();
        List<Double> scores = new ArrayList<>();
        for (Map<String, Object> oneHit : hitsNestedList) {
            ids.add((String) oneHit.get("_id"));
            scores.add((Double) oneHit.get("_score"));
        }

        assertTrue(IntStream.range(0, scores.size() - 1).noneMatch(idx -> scores.get(idx) < scores.get(idx + 1)));
        assertEquals(Set.copyOf(ids).size(), ids.size());

        Map<String, Object> total = getTotalHits(searchResponseAsMap1);
        assertNotNull(total.get("value"));
        assertEquals(expectedTotalHits, total.get("value"));
        assertNotNull(total.get("relation"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // explain
        Map<String, Object> searchHit1 = hitsNestedList.get(0);
        Map<String, Object> topLevelExplanationsHit1 = getValueByKey(searchHit1, "_explanation");
        assertExplanation(topLevelExplanationsHit1, searchHit1, hitsNestedList, false, minScore);
    }

    @SneakyThrows
    public void testExplain_whenMultipleSubqueriesAndMultipleShards_withMinScoreFilterNone_thenSuccessful() {
        testExplain_whenMultipleSubqueriesAndMultipleShards_withMinScore_thenSuccessful(0.2f, 4, 4);
    }

    @SneakyThrows
    public void testExplain_whenMultipleSubqueriesAndMultipleShards_withMinScoreFilterSome_thenSuccessful() {
        testExplain_whenMultipleSubqueriesAndMultipleShards_withMinScore_thenSuccessful(0.4f, 2, 2);
    }

    @SneakyThrows
    private void testExplain_whenMultipleSubqueriesAndMultipleShards_withMinScore_thenSuccessful(
        Float minScore,
        int expectedCollectedHits,
        int expectedTotalHits
    ) {
        initializeIndexIfNotExist(TEST_MULTI_DOC_INDEX_NAME);
        createSearchPipeline(
            NORMALIZATION_SEARCH_PIPELINE,
            NORMALIZATION_TECHNIQUE_L2,
            Map.of(),
            DEFAULT_COMBINATION_METHOD,
            Map.of(PARAM_NAME_WEIGHTS, Arrays.toString(new float[] { 0.3f, 0.7f })),
            true
        );

        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
        TermQueryBuilder termQueryBuilder = QueryBuilders.termQuery(TEST_TEXT_FIELD_NAME_1, TEST_QUERY_TEXT3);
        hybridQueryBuilder.add(termQueryBuilder);
        BoolQueryBuilder boolQueryBuilder = QueryBuilders.boolQuery();
        boolQueryBuilder.should(QueryBuilders.existsQuery(TEST_TEXT_FIELD_NAME_1))
            .should(QueryBuilders.existsQuery(TEST_KNN_VECTOR_FIELD_NAME_1));
        hybridQueryBuilder.add(boolQueryBuilder);

        Map<String, Object> searchResponseAsMap = search(
            TEST_MULTI_DOC_INDEX_NAME,
            hybridQueryBuilder,
            null,
            10,
            Map.of("search_pipeline", NORMALIZATION_SEARCH_PIPELINE, "explain", Boolean.TRUE.toString()),
            null,
            null,
            null,
            false,
            null,
            0,
            null,
            null,
            null,
            null,
            null,
            null,
            minScore
        );
        // Assert
        // basic sanity check for search hits
        assertEquals(expectedCollectedHits, getHitCount(searchResponseAsMap));
        assertTrue(getMaxScore(searchResponseAsMap).isPresent());
        float actualMaxScore = getMaxScore(searchResponseAsMap).get();
        assertTrue(actualMaxScore > 0);
        Map<String, Object> total = getTotalHits(searchResponseAsMap);
        assertNotNull(total.get("value"));
        assertEquals(expectedTotalHits, total.get("value"));
        assertNotNull(total.get("relation"));
        assertEquals(RELATION_EQUAL_TO, total.get("relation"));

        // explain, hit 1
        List<Map<String, Object>> hitsNestedList = getNestedHits(searchResponseAsMap);
        Map<String, Object> searchHit1 = hitsNestedList.get(0);
        Map<String, Object> explanationForHit1 = getValueByKey(searchHit1, "_explanation");
        assertNotNull(explanationForHit1);
        assertEquals((double) searchHit1.get("_score"), (double) explanationForHit1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        String expectedTopLevelDescription;
        if (minScore != null) {
            expectedTopLevelDescription = String.format(
                Locale.ROOT,
                "arithmetic_mean, weights [0.3, 0.7] combination of [filtered by min_score: %.4f]:",
                minScore
            );
        } else {
            expectedTopLevelDescription = "arithmetic_mean, weights [0.3, 0.7] combination of:";
        }
        assertEquals(expectedTopLevelDescription, explanationForHit1.get("description"));
        List<Map<String, Object>> hit1Details = getListOfValues(explanationForHit1, "details");
        assertEquals(2, hit1Details.size());
        // two sub-queries meaning we do have two detail objects with separate query level details
        Map<String, Object> hit1DetailsForHit1 = hit1Details.get(0);
        assertTrue((double) hit1DetailsForHit1.get("value") > 0.5f);
        assertEquals("l2 normalization of:", hit1DetailsForHit1.get("description"));
        assertEquals(1, ((List) hit1DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit1 = getListOfValues(hit1DetailsForHit1, "details").get(0);
        assertEquals("weight(test-text-field-1:hello in 0) [PerFieldSimilarity], result of:", explanationsHit1.get("description"));
        assertTrue((double) explanationsHit1.get("value") > 0.5f);
        assertEquals(1, ((List) explanationsHit1.get("details")).size());

        Map<String, Object> hit1DetailsForHit2 = hit1Details.get(1);
        assertTrue((double) hit1DetailsForHit2.get("value") > 0.0f);
        assertEquals("l2 normalization of:", hit1DetailsForHit2.get("description"));
        assertEquals(1, ((List) hit1DetailsForHit2.get("details")).size());

        Map<String, Object> explanationsHit2 = getListOfValues(hit1DetailsForHit2, "details").get(0);
        assertEquals("sum of:", explanationsHit2.get("description"));
        assertTrue((double) explanationsHit2.get("value") > 0.0f);
        assertEquals(2, ((List) explanationsHit2.get("details")).size());

        // hit 2
        if (minScore != null && hitsNestedList.size() > 1 && (double) hitsNestedList.get(1).get("_score") >= minScore) {
            Map<String, Object> searchHit2 = hitsNestedList.get(1);
            Map<String, Object> explanationForHit2 = getValueByKey(searchHit2, "_explanation");
            assertNotNull(explanationForHit2);
            assertEquals((double) searchHit2.get("_score"), (double) explanationForHit2.get("value"), DELTA_FOR_SCORE_ASSERTION);

            assertEquals(expectedTopLevelDescription, explanationForHit2.get("description"));
            List<Map<String, Object>> hit2Details = getListOfValues(explanationForHit2, "details");
            assertEquals(1, hit2Details.size());

            Map<String, Object> hit2DetailsForHit1 = hit2Details.get(0);
            assertTrue((double) hit2DetailsForHit1.get("value") > 0.5f);
            assertEquals("l2 normalization of:", hit2DetailsForHit1.get("description"));
            assertEquals(1, ((List) hit2DetailsForHit1.get("details")).size());
        }

        // hit 3
        if (minScore != null && hitsNestedList.size() > 2 && (double) hitsNestedList.get(2).get("_score") >= minScore) {
            Map<String, Object> searchHit3 = hitsNestedList.get(2);
            Map<String, Object> explanationForHit3 = getValueByKey(searchHit3, "_explanation");
            assertNotNull(explanationForHit3);
            assertEquals((double) searchHit3.get("_score"), (double) explanationForHit3.get("value"), DELTA_FOR_SCORE_ASSERTION);

            assertEquals(expectedTopLevelDescription, explanationForHit3.get("description"));
            List<Map<String, Object>> hit3Details = getListOfValues(explanationForHit3, "details");
            assertEquals(1, hit3Details.size());

            Map<String, Object> hit3DetailsForHit1 = hit3Details.get(0);
            assertTrue((double) hit3DetailsForHit1.get("value") > 0.0f);
            assertEquals("l2 normalization of:", hit3DetailsForHit1.get("description"));
            assertEquals(1, ((List) hit3DetailsForHit1.get("details")).size());

            Map<String, Object> explanationsHit3 = getListOfValues(hit3DetailsForHit1, "details").get(0);
            assertEquals("sum of:", explanationsHit3.get("description"));
            assertEquals(1, getListOfValues(explanationsHit3, "details").size());
            assertTrue((double) explanationsHit3.get("value") > 0.0f);

            Map<String, Object> explanationsHit3Inner = getListOfValues(explanationsHit3, "details").get(0);
            assertEquals("ConstantScore(FieldExistsQuery [field=test-knn-vector-1])", explanationsHit3Inner.get("description"));
            assertEquals(0, getListOfValues(explanationsHit3Inner, "details").size());
            assertTrue((double) explanationsHit3Inner.get("value") > 0.0f);
        }

        // hit 4
        if (minScore != null && hitsNestedList.size() > 3 && (double) hitsNestedList.get(3).get("_score") >= minScore) {
            Map<String, Object> searchHit4 = hitsNestedList.get(3);
            Map<String, Object> explanationForHit4 = getValueByKey(searchHit4, "_explanation");
            assertNotNull(explanationForHit4);
            assertEquals((double) searchHit4.get("_score"), (double) explanationForHit4.get("value"), DELTA_FOR_SCORE_ASSERTION);

            assertEquals(expectedTopLevelDescription, explanationForHit4.get("description"));
            List<Map<String, Object>> hit4Details = getListOfValues(explanationForHit4, "details");
            assertEquals(1, hit4Details.size());

            Map<String, Object> hit4DetailsForHit1 = hit4Details.get(0);
            assertTrue((double) hit4DetailsForHit1.get("value") > 0.0f);
            assertEquals("l2 normalization of:", hit4DetailsForHit1.get("description"));
            assertEquals(1, ((List) hit4DetailsForHit1.get("details")).size());

            Map<String, Object> explanationsHit4 = getListOfValues(hit4DetailsForHit1, "details").get(0);
            assertEquals("sum of:", explanationsHit4.get("description"));
            assertEquals(1, getListOfValues(explanationsHit4, "details").size());
            assertTrue((double) explanationsHit4.get("value") > 0.0f);

            Map<String, Object> explanationsHit4Inner = getListOfValues(explanationsHit4, "details").get(0);
            assertEquals("ConstantScore(FieldExistsQuery [field=test-text-field-1])", explanationsHit4Inner.get("description"));
            assertEquals(0, getListOfValues(explanationsHit4Inner, "details").size());
            assertTrue((double) explanationsHit4Inner.get("value") > 0.0f);
        }
    }

    private void assertExplanation(
        Map<String, Object> topLevelExplanationsHit1,
        Map<String, Object> searchHit1,
        List<Map<String, Object>> hitsNestedList,
        boolean withLowerBounds
    ) {
        assertExplanation(topLevelExplanationsHit1, searchHit1, hitsNestedList, withLowerBounds, null);
    }

    private void assertExplanation(
        Map<String, Object> topLevelExplanationsHit1,
        Map<String, Object> searchHit1,
        List<Map<String, Object>> hitsNestedList,
        boolean withLowerBounds,
        Float minScore
    ) {
        assertNotNull(topLevelExplanationsHit1);
        assertEquals((double) searchHit1.get("_score"), (double) topLevelExplanationsHit1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        String expectedTopLevelDescription;
        if (minScore != null) {
            expectedTopLevelDescription = String.format(
                Locale.ROOT,
                "arithmetic_mean combination of [filtered by min_score: %.4f]:",
                minScore
            );
        } else {
            expectedTopLevelDescription = "arithmetic_mean combination of:";
        }
        assertEquals(expectedTopLevelDescription, topLevelExplanationsHit1.get("description"));
        List<Map<String, Object>> normalizationExplanationHit1 = getListOfValues(topLevelExplanationsHit1, "details");
        assertEquals(1, normalizationExplanationHit1.size());
        Map<String, Object> hit1DetailsForHit1 = normalizationExplanationHit1.get(0);
        assertEquals(1.0, hit1DetailsForHit1.get("value"));
        if (withLowerBounds) {
            assertEquals("min_max, lower bounds [(apply, 0.01), (clip, 0.0)] normalization of:", hit1DetailsForHit1.get("description"));
        } else {
            assertEquals("min_max normalization of:", hit1DetailsForHit1.get("description"));
        }
        assertEquals(1, ((List) hit1DetailsForHit1.get("details")).size());

        Map<String, Object> explanationsHit1 = getListOfValues(hit1DetailsForHit1, "details").get(0);
        assertEquals("sum of:", explanationsHit1.get("description"));
        assertEquals(0.343f, (double) explanationsHit1.get("value"), DELTA_FOR_SCORE_ASSERTION);
        assertEquals(1, ((List) explanationsHit1.get("details")).size());

        // search hit 2
        if (minScore != null && hitsNestedList.size() > 1 && (double) hitsNestedList.get(1).get("_score") >= minScore) {
            Map<String, Object> searchHit2 = hitsNestedList.get(1);
            Map<String, Object> topLevelExplanationsHit2 = getValueByKey(searchHit2, "_explanation");
            assertNotNull(topLevelExplanationsHit2);
            assertEquals((double) searchHit2.get("_score"), (double) topLevelExplanationsHit2.get("value"), DELTA_FOR_SCORE_ASSERTION);

            assertEquals(expectedTopLevelDescription, topLevelExplanationsHit2.get("description"));
            List<Map<String, Object>> normalizationExplanationHit2 = getListOfValues(topLevelExplanationsHit2, "details");
            assertEquals(1, normalizationExplanationHit2.size());

            Map<String, Object> hit1DetailsForHit2 = normalizationExplanationHit2.get(0);
            assertEquals(1.0, hit1DetailsForHit2.get("value"));
            if (withLowerBounds) {
                assertEquals("min_max, lower bounds [(apply, 0.01), (clip, 0.0)] normalization of:", hit1DetailsForHit2.get("description"));
            } else {
                assertEquals("min_max normalization of:", hit1DetailsForHit2.get("description"));
            }
            assertEquals(1, getListOfValues(hit1DetailsForHit2, "details").size());

            Map<String, Object> explanationsHit2 = getListOfValues(hit1DetailsForHit2, "details").get(0);
            assertEquals(0.13f, (double) explanationsHit2.get("value"), DELTA_FOR_SCORE_ASSERTION);
            assertEquals("weight(test-text-field-1:hello in 0) [PerFieldSimilarity], result of:", explanationsHit2.get("description"));
            assertEquals(1, getListOfValues(explanationsHit2, "details").size());

            Map<String, Object> explanationsHit2Details = getListOfValues(explanationsHit2, "details").get(0);
            assertEquals(0.13f, (double) explanationsHit2Details.get("value"), DELTA_FOR_SCORE_ASSERTION);
            assertEquals("score(freq=1.0), computed as boost * idf * tf from:", explanationsHit2Details.get("description"));
            assertEquals(2, getListOfValues(explanationsHit2Details, "details").size());
        }

        // search hit 3
        if (minScore != null && hitsNestedList.size() > 2 && (double) hitsNestedList.get(2).get("_score") >= minScore) {
            Map<String, Object> searchHit3 = hitsNestedList.get(2);
            Map<String, Object> topLevelExplanationsHit3 = getValueByKey(searchHit3, "_explanation");
            assertNotNull(topLevelExplanationsHit3);
            assertEquals((double) searchHit3.get("_score"), (double) topLevelExplanationsHit3.get("value"), DELTA_FOR_SCORE_ASSERTION);

            assertEquals(expectedTopLevelDescription, topLevelExplanationsHit3.get("description"));
            List<Map<String, Object>> normalizationExplanationHit3 = getListOfValues(topLevelExplanationsHit3, "details");
            assertEquals(1, normalizationExplanationHit3.size());

            Map<String, Object> hit1DetailsForHit3 = normalizationExplanationHit3.get(0);
            assertEquals(1.0, hit1DetailsForHit3.get("value"));
            if (withLowerBounds) {
                assertEquals("min_max, lower bounds [(apply, 0.01), (clip, 0.0)] normalization of:", hit1DetailsForHit3.get("description"));
            } else {
                assertEquals("min_max normalization of:", hit1DetailsForHit3.get("description"));
            }
            assertEquals(1, getListOfValues(hit1DetailsForHit3, "details").size());

            Map<String, Object> explanationsHit3 = getListOfValues(hit1DetailsForHit3, "details").get(0);
            assertEquals(0.13f, (double) explanationsHit3.get("value"), DELTA_FOR_SCORE_ASSERTION);
            assertEquals("weight(test-text-field-1:welcome in 0) [PerFieldSimilarity], result of:", explanationsHit3.get("description"));
            assertEquals(1, getListOfValues(explanationsHit3, "details").size());

            Map<String, Object> explanationsHit3Details = getListOfValues(explanationsHit3, "details").get(0);
            assertEquals(0.13f, (double) explanationsHit3Details.get("value"), DELTA_FOR_SCORE_ASSERTION);
            assertEquals("score(freq=1.0), computed as boost * idf * tf from:", explanationsHit3Details.get("description"));
            assertEquals(2, getListOfValues(explanationsHit3Details, "details").size());
        }
    }

    @SneakyThrows
    private void initializeIndexIfNotExist(String indexName) {
        if (TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME.equals(indexName) && !indexExists(TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME)) {
            prepareKnnIndex(
                TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
                List.of(
                    new KNNFieldConfig(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_DIMENSION, TEST_SPACE_TYPE),
                    new KNNFieldConfig(TEST_KNN_VECTOR_FIELD_NAME_2, TEST_DIMENSION, TEST_SPACE_TYPE)
                )
            );
            addKnnDoc(
                TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
                "1",
                List.of(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_KNN_VECTOR_FIELD_NAME_2),
                List.of(Floats.asList(testVector1).toArray(), Floats.asList(testVector1).toArray()),
                Collections.singletonList(TEST_TEXT_FIELD_NAME_1),
                Collections.singletonList(TEST_DOC_TEXT1)
            );
            addKnnDoc(
                TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
                "2",
                List.of(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_KNN_VECTOR_FIELD_NAME_2),
                List.of(Floats.asList(testVector2).toArray(), Floats.asList(testVector2).toArray()),
                Collections.singletonList(TEST_TEXT_FIELD_NAME_1),
                Collections.singletonList(TEST_DOC_TEXT2)
            );
            addKnnDoc(
                TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME,
                "3",
                List.of(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_KNN_VECTOR_FIELD_NAME_2),
                List.of(Floats.asList(testVector3).toArray(), Floats.asList(testVector3).toArray()),
                Collections.singletonList(TEST_TEXT_FIELD_NAME_1),
                Collections.singletonList(TEST_DOC_TEXT3)
            );
            assertEquals(3, getDocCount(TEST_BASIC_VECTOR_DOC_FIELD_INDEX_NAME));
        }

        if (TEST_MULTI_DOC_WITH_NESTED_FIELDS_INDEX_NAME.equals(indexName) && !indexExists(TEST_MULTI_DOC_WITH_NESTED_FIELDS_INDEX_NAME)) {
            createIndexWithConfiguration(
                indexName,
                buildIndexConfiguration(
                    Collections.singletonList(new KNNFieldConfig(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_DIMENSION, TEST_SPACE_TYPE)),
                    Map.of(TEST_NESTED_TYPE_FIELD_NAME_1, Map.of()),
                    1
                ),
                ""
            );
            addDocsToIndex(TEST_MULTI_DOC_WITH_NESTED_FIELDS_INDEX_NAME);
        }

        if (TEST_MULTI_DOC_INDEX_NAME.equals(indexName) && !indexExists(TEST_MULTI_DOC_INDEX_NAME)) {
            createIndexWithConfiguration(
                indexName,
                buildIndexConfiguration(
                    Collections.singletonList(new KNNFieldConfig(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_DIMENSION, TEST_SPACE_TYPE)),
                    Map.of(),
                    1
                ),
                ""
            );
            addDocsToIndex(TEST_MULTI_DOC_INDEX_NAME);
        }

        if (TEST_LARGE_DOCS_INDEX_NAME.equals(indexName) && !indexExists(TEST_LARGE_DOCS_INDEX_NAME)) {
            prepareKnnIndex(
                TEST_LARGE_DOCS_INDEX_NAME,
                List.of(
                    new KNNFieldConfig(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_DIMENSION, TEST_SPACE_TYPE),
                    new KNNFieldConfig(TEST_KNN_VECTOR_FIELD_NAME_2, TEST_DIMENSION, TEST_SPACE_TYPE)
                )
            );

            // Index large number of documents
            for (int i = 0; i < MAX_NUMBER_OF_DOCS_IN_LARGE_INDEX; i++) {
                String docText;
                if (i % 5 == 0) {
                    docText = TEST_DOC_TEXT1;  // "Hello world"
                } else if (i % 7 == 0) {
                    docText = TEST_DOC_TEXT2;  // "Hi to this place"
                } else if (i % 11 == 0) {
                    docText = TEST_DOC_TEXT3;  // "We would like to welcome everyone"
                } else {
                    docText = String.format(Locale.ROOT, "Document %d with random content", i);
                }

                addKnnDoc(
                    TEST_LARGE_DOCS_INDEX_NAME,
                    String.valueOf(i),
                    List.of(TEST_KNN_VECTOR_FIELD_NAME_1, TEST_KNN_VECTOR_FIELD_NAME_2),
                    List.of(
                        Floats.asList(createRandomVector(TEST_DIMENSION)).toArray(),
                        Floats.asList(createRandomVector(TEST_DIMENSION)).toArray()
                    ),
                    Collections.singletonList(TEST_TEXT_FIELD_NAME_1),
                    Collections.singletonList(docText)
                );
            }
            assertEquals(MAX_NUMBER_OF_DOCS_IN_LARGE_INDEX, getDocCount(TEST_LARGE_DOCS_INDEX_NAME));
        }
    }

    private void addDocsToIndex(final String testMultiDocIndexName) {
        addKnnDoc(
            testMultiDocIndexName,
            "1",
            Collections.singletonList(TEST_KNN_VECTOR_FIELD_NAME_1),
            Collections.singletonList(Floats.asList(testVector1).toArray()),
            Collections.singletonList(TEST_TEXT_FIELD_NAME_1),
            Collections.singletonList(TEST_DOC_TEXT1)
        );
        addKnnDoc(
            testMultiDocIndexName,
            "2",
            Collections.singletonList(TEST_KNN_VECTOR_FIELD_NAME_1),
            Collections.singletonList(Floats.asList(testVector2).toArray())
        );
        addKnnDoc(
            testMultiDocIndexName,
            "3",
            Collections.singletonList(TEST_KNN_VECTOR_FIELD_NAME_1),
            Collections.singletonList(Floats.asList(testVector3).toArray()),
            Collections.singletonList(TEST_TEXT_FIELD_NAME_1),
            Collections.singletonList(TEST_DOC_TEXT2)
        );
        addKnnDoc(
            testMultiDocIndexName,
            "4",
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.singletonList(TEST_TEXT_FIELD_NAME_1),
            Collections.singletonList(TEST_DOC_TEXT3)
        );
        assertEquals(4, getDocCount(testMultiDocIndexName));
    }
}
