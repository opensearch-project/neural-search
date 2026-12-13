/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import lombok.SneakyThrows;
import org.apache.commons.lang3.math.NumberUtils;
import org.junit.Before;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.neuralsearch.SparseTestCommon;
import org.opensearch.neuralsearch.processor.SparseEncodingProcessor;
import org.opensearch.neuralsearch.query.NeuralSparseQueryBuilder;
import org.opensearch.neuralsearch.sparse.algorithm.SparseEngine;
import org.opensearch.neuralsearch.sparse.query.SparseAnnQueryBuilder;
import org.apache.lucene.search.join.ScoreMode;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.opensearch.neuralsearch.sparse.common.SparseConstants.SEISMIC;

/**
 * Integration tests for sparse index search feature
 */
public class SparseSearchingIT extends SparseBaseIT {

    private static final String TEST_INDEX_NAME = "test-sparse-index";
    private static final String TEST_SPARSE_FIELD_NAME = "sparse_field";
    private static final String TEST_TEXT_FIELD_NAME = "text";
    private static final String PIPELINE_NAME = "seismic_test_pipeline";

    @ParametersFactory(argumentFormatting = "engine=%s")
    public static Collection<Object[]> parameters() {
        return allEngines();
    }

    public SparseSearchingIT(SparseEngine engine) {
        super(engine);
    }

    @Before
    public void setUp() throws Exception {
        super.setUp();
    }

    public void testSearchDocumentsAllSeismicPostingPruning() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            )
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f)
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(4, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("8", "7", "6", "5"), actualIds);
    }

    /**
     * Ids on both sides of each fold boundary. At 32768, which the Lucene engine's forward index folds
     * at, 0/32768/65536, 32767/65535 and 7574/40342/105878 collide; at 65536, which the native engine
     * folds at, only 0/65536 and 40342/105878 do. Doc 4 holds two of them.
     */
    private static final List<Map<String, Float>> FOLD_BOUNDARY_CORPUS = List.of(
        Map.of("0", 0.25f),
        Map.of("32768", 0.5f),
        Map.of("65536", 0.75f),
        Map.of("0", 0.125f, "32768", 1.0f),
        Map.of("32767", 0.5f),
        Map.of("65535", 0.5f),
        Map.of("7574", 0.5f),
        Map.of("105878", 0.5f),
        Map.of("1000", 1.0f),
        Map.of("40342", 0.5f)
    );
    /** The Lucene engine seeks the raw id, so a query only reaches the documents holding exactly it. */
    private static final Map<String, Set<String>> LUCENE_FOLD_BOUNDARY_HITS = Map.of(
        "0",
        Set.of("1", "4"),
        "32768",
        Set.of("2", "4"),
        "65536",
        Set.of("3"),
        "32767",
        Set.of("5"),
        "65535",
        Set.of("6"),
        "7574",
        Set.of("7"),
        "105878",
        Set.of("8"),
        "40342",
        Set.of("10")
    );
    /** The native engine folds both sides at 65536, so only ids above 65535 reach another id's documents. */
    private static final Map<String, Set<String>> NATIVE_FOLD_BOUNDARY_HITS = Map.of(
        "0",
        Set.of("1", "3", "4"),
        "32768",
        Set.of("2", "4"),
        "65536",
        Set.of("1", "3", "4"),
        "32767",
        Set.of("5"),
        "65535",
        Set.of("6"),
        "7574",
        Set.of("7"),
        "105878",
        Set.of("8", "10"),
        "40342",
        Set.of("8", "10")
    );

    /** One segment at the approximate threshold, so its approximate index is built at flush. */
    public void testSearchTokenIdsAroundFoldBoundaries_builtAtFlush() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, FOLD_BOUNDARY_CORPUS.size());
        ingestDocumentsAndForceMergeForSingleShard(TEST_INDEX_NAME, TEST_TEXT_FIELD_NAME, TEST_SPARSE_FIELD_NAME, FOLD_BOUNDARY_CORPUS);

        assertTokenIdsAroundFoldBoundaries(true);
    }

    /** Two segments below the approximate threshold merge across it, so the approximate index is built at merge. */
    public void testSearchTokenIdsAroundFoldBoundaries_builtAtMerge() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, FOLD_BOUNDARY_CORPUS.size());
        int half = FOLD_BOUNDARY_CORPUS.size() / 2;
        ingestDocuments(TEST_INDEX_NAME, TEST_TEXT_FIELD_NAME, TEST_SPARSE_FIELD_NAME, FOLD_BOUNDARY_CORPUS.subList(0, half), null, 1);
        ingestDocuments(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            FOLD_BOUNDARY_CORPUS.subList(half, FOLD_BOUNDARY_CORPUS.size()),
            null,
            half + 1
        );
        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME);
        assertEquals(1, getSegmentCount(TEST_INDEX_NAME));

        assertTokenIdsAroundFoldBoundaries(true);
    }

    /**
     * A segment below the approximate threshold: the Lucene engine searches it with the raw
     * FeatureField fallback, the native engine with its unquantized inverted index.
     */
    public void testSearchTokenIdsAroundFoldBoundaries_belowApproximateThreshold() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, FOLD_BOUNDARY_CORPUS.size() + 1);
        ingestDocumentsAndForceMergeForSingleShard(TEST_INDEX_NAME, TEST_TEXT_FIELD_NAME, TEST_SPARSE_FIELD_NAME, FOLD_BOUNDARY_CORPUS);

        assertTokenIdsAroundFoldBoundaries(false);
    }

    /**
     * Before #2048, the query folded every id modulo 32768 for both engines: on the Lucene engine a
     * query for 32768 sought "0" and returned the documents of 0, and on the native engine ids
     * 32768-65535 were indexed raw and never matched while an id above 65535 failed the shard.
     */
    @SuppressWarnings("unchecked")
    private void assertTokenIdsAroundFoldBoundaries(boolean approximate) {
        Map<String, Set<String>> expectedHits = SparseEngine.NATIVE == engine ? NATIVE_FOLD_BOUNDARY_HITS : LUCENE_FOLD_BOUNDARY_HITS;
        for (Map.Entry<String, Set<String>> expected : expectedHits.entrySet()) {
            NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
                TEST_SPARSE_FIELD_NAME,
                1,
                1.0f,
                10,
                Map.of(expected.getKey(), 1.0f)
            );

            Map<String, Object> searchResults = searchWithExplain(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
            List<String> ids = getDocIDs(searchResults);
            assertEquals("query token " + expected.getKey() + " returned " + ids, expected.getValue().size(), ids.size());
            assertEquals("query token " + expected.getKey(), expected.getValue(), new HashSet<>(ids));
            Map<String, Object> hitsMap = (Map<String, Object>) searchResults.get("hits");
            for (Map<String, Object> hit : (List<Map<String, Object>>) hitsMap.get("hits")) {
                Map<String, Object> explanation = (Map<String, Object>) hit.get("_explanation");
                // Pins the path: only an approximate index is explained as a quantized dot product.
                assertEquals(approximate, explanation.toString().contains("raw dot product score"));
                assertExplanationScoreMatchesHit(hit);
            }
        }
    }

    public void testSearchDocumentsMixSeismicWithRankFeatures() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 4);

        ingestDocuments(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(Map.of("1000", 0.1f, "2000", 0.1f), Map.of("1000", 0.2f, "2000", 0.2f), Map.of("1000", 0.3f, "2000", 0.3f)),
            null,
            1
        );
        ingestDocuments(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            ),
            null,
            4
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f)
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(7, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("8", "7", "6", "5", "3", "2", "1"), actualIds);
    }

    public void testSearchDocumentsWithAllRankFeatures() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 100);

        ingestDocuments(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(Map.of("1000", 0.1f, "2000", 0.1f), Map.of("1000", 0.2f, "2000", 0.2f), Map.of("1000", 0.3f, "2000", 0.3f)),
            null,
            1
        );
        ingestDocuments(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(Map.of("1000", 0.4f, "2000", 0.4f), Map.of("1000", 0.5f, "2000", 0.5f)),
            null,
            4
        );

        ingestDocuments(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(Map.of("1000", 0.6f, "2000", 0.6f), Map.of("1000", 0.7f, "2000", 0.7f), Map.of("1000", 0.8f, "2000", 0.8f)),
            null,
            6
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f)
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(8, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("8", "7", "6", "5", "4", "3", "2", "1"), actualIds);
    }

    public void testSearchDocumentsAllSeismicWithCut() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f),
                Map.of("3000", 0.0001f)
            )
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f, "3000", 64.0f)
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(1, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("9"), actualIds);
    }

    public void testSearchDocumentsSeismicHeapFactor() throws Exception {
        final int docCount = 100;
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, docCount, 1.0f, 0.5f, docCount);

        List<Map<String, Float>> docs = prepareIngestDocuments(docCount);

        ingestDocumentsAndForceMergeForSingleShard(TEST_INDEX_NAME, TEST_TEXT_FIELD_NAME, TEST_SPARSE_FIELD_NAME, docs);

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            0.000001f,
            docCount,
            Map.of("1000", 0.12f, "2000", 0.64f, "3000", 0.87f, "4000", 0.53f)
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, docCount);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) <= docCount);

        neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            100000,
            docCount,
            Map.of("1000", 0.12f, "2000", 0.64f, "3000", 0.87f, "4000", 0.53f)
        );
        searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, docCount);
        assertNotNull(searchResults);
        assertEquals(docCount, getHitCount(searchResults));
    }

    public void testSearchDocumentsAllSeismicWithPreFiltering() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 8, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            ),
            List.of("apple", "tree", "apple", "tree", "apple", "tree", "apple", "tree")
        );

        // filter apple
        BoolQueryBuilder filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "apple"));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f),
            filter
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(4, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("7", "5", "3", "1"), actualIds);
        // filter tree
        filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "tree"));
        neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f),
            filter
        );

        searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(4, getHitCount(searchResults));
        actualIds = getDocIDs(searchResults);
        assertEquals(List.of("8", "6", "4", "2"), actualIds);
    }

    public void testSearchDocumentsAllSeismicWithPostFiltering() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 8, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            ),
            List.of("apple", "apple", "apple", "apple", "apple", "apple", "apple", "tree")
        );

        // filter apple
        BoolQueryBuilder filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "apple"));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            4,
            Map.of("1000", 0.1f, "2000", 0.2f),
            filter
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        List<String> actualIds = getDocIDs(searchResults);
        if (SparseEngine.NATIVE == engine) {
            // Native pushes the filter down into nsparse, so it ranks within the filtered 1..7 and
            // returns a full k = 4. Neither which 4 nor their order is fixed: nsparse seeds its k-means
            // from std::random_device, so the clustering -- and with it the approximate ranking --
            // differs per index build. What must hold is the count and that doc 8 was filtered out.
            assertEquals(4, getHitCount(searchResults));
            assertTrue("doc 8 should be filtered out, got " + actualIds, Set.of("1", "2", "3", "4", "5", "6", "7").containsAll(actualIds));
        } else {
            // The Lucene engine post-filters: results with k = 4 are 5, 6, 7, 8, filter results are
            // 1, 2, 3, 4, 5, 6, 7, and the intersection of both is 5, 6, 7.
            assertEquals(3, getHitCount(searchResults));
            assertEquals(List.of("7", "6", "5"), actualIds);
        }
    }

    public void testSearchDocumentsRankFeaturesWithFiltering() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 1, 0.4f, 0.5f, 100);

        ingestDocuments(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            ),
            List.of("apple", "tree", "apple", "tree", "apple", "tree", "apple", "tree"),
            1
        );

        // filter apple
        BoolQueryBuilder filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "apple"));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f),
            filter
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(4, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("7", "5", "3", "1"), actualIds);
    }

    public void testSearchDocumentsMultipleShards() throws Exception {
        int shards = 3;
        int replicas = getEffectiveReplicaCount(3);
        int docCount = 20;
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 5, 0.4f, 0.5f, docCount, shards, replicas);

        List<Map<String, Float>> docs = prepareIngestDocuments(docCount);
        List<String> text = new ArrayList<>();
        for (int i = 0; i < docCount; ++i) {
            if (i % 2 == 0) {
                text.add("apple");
            } else {
                text.add("tree");
            }
        }
        List<String> routingIds = SparseTestCommon.generateUniqueRoutingIds(shards);
        for (int i = 0; i < shards; ++i) {
            ingestDocuments(TEST_INDEX_NAME, TEST_TEXT_FIELD_NAME, TEST_SPARSE_FIELD_NAME, docs, text, i * docCount + 1, routingIds.get(i));
        }

        forceMerge(TEST_INDEX_NAME);
        // wait until force merge complete
        waitForSegmentMerge(TEST_INDEX_NAME, shards, replicas);
        // there are replica segments
        assertEquals(shards * (replicas + 1), getSegmentCount(TEST_INDEX_NAME));

        // filter apple
        BoolQueryBuilder filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "apple"));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            9,
            Map.of("1000", 0.1f),
            filter
        );

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 20);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) <= 15);
    }

    public void testSearchDocumentsWithTwoPhaseSearchProcessorThenThrowException() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            )
        );

        String twoPhaseSearchPipeline = "two-phase-search-pipeline";
        createNeuralSparseTwoPhaseSearchProcessor(twoPhaseSearchPipeline);
        updateIndexSettings(TEST_INDEX_NAME, Settings.builder().put("index.search.default_pipeline", twoPhaseSearchPipeline));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f)
        );

        Exception exception = assertThrows(Exception.class, () -> search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10));
        assert (exception.getMessage()
            .contains(String.format(Locale.ROOT, "Two phase search processor is not compatible with [%s] field for now", SEISMIC)));
    }

    public void testSearchSeismicWithModelInferencing() throws Exception {
        String modelId = prepareSparseEncodingModel();
        String sparseFieldName = "title_sparse"; // configured in SparseEncodingPipelineConfiguration.json
        createPipelineProcessor(modelId, PIPELINE_NAME, ProcessorType.SPARSE_ENCODING, 2);
        createSparseIndex(TEST_INDEX_NAME, sparseFieldName, 4, 0.4f, 0.5f, 8);
        String payload = prepareSparseBulkIngestPayload(
            TEST_INDEX_NAME,
            "title",
            null,
            List.of(),
            List.of("one", "two", "three", "four", "five", "six", "seven", "eight", "night", "ten"),
            1
        );
        bulkIngest(payload, PIPELINE_NAME);
        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME);

        assertEquals(10, getDocCount(TEST_INDEX_NAME));

        SparseAnnQueryBuilder annQueryBuilder = new SparseAnnQueryBuilder().queryCut(2).fieldName(sparseFieldName).heapFactor(1.0f).k(9);

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = new NeuralSparseQueryBuilder().sparseAnnQueryBuilder(annQueryBuilder)
            .fieldName(sparseFieldName)
            .modelId(modelId)
            .queryText("one two");

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(2, getHitCount(searchResults));
        Set<String> actualIds = new HashSet<>(getDocIDs(searchResults));
        assertEquals(Set.of("1", "2"), actualIds);
    }

    public void testQuerySeismicWithAnalyzer() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 1.0f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "7592", 0.7f), // "7592" is token id of "world"
                Map.of("2088", 0.8f, "2000", 0.8f)  // "2088" is token id of "hello"
            )
        );
        SparseAnnQueryBuilder annQueryBuilder = new SparseAnnQueryBuilder().queryCut(2)
            .fieldName(TEST_SPARSE_FIELD_NAME)
            .heapFactor(1.0f)
            .k(10);

        // inference result: {2088: 3.42, 7592: 6.94}, the "world" document should rank first
        NeuralSparseQueryBuilder neuralSparseQueryBuilder = new NeuralSparseQueryBuilder().sparseAnnQueryBuilder(annQueryBuilder)
            .fieldName(TEST_SPARSE_FIELD_NAME)
            .queryText("hello world")
            .searchAnalyzer("bert-uncased");

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(2, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("7", "8"), actualIds);
    }

    /**
     * Test searching across multiple seismic fields
     */
    public void testSearchWithMultipleSeismicFields() {
        String field1 = TEST_SPARSE_FIELD_NAME + "_1";
        String field2 = TEST_SPARSE_FIELD_NAME + "_2";

        createIndexWithMultipleSeismicFields(TEST_INDEX_NAME, List.of(field1, field2));

        // Index multiple documents with different token distributions
        addSparseEncodingDoc(
            TEST_INDEX_NAME,
            "1",
            List.of(field1, field2),
            List.of(Map.of("1000", 0.8f, "2000", 0.2f), Map.of("3000", 0.1f, "4000", 0.9f))
        );
        addSparseEncodingDoc(
            TEST_INDEX_NAME,
            "2",
            List.of(field1, field2),
            List.of(Map.of("1000", 0.3f, "2000", 0.7f), Map.of("3000", 0.6f, "4000", 0.4f))
        );
        addSparseEncodingDoc(
            TEST_INDEX_NAME,
            "3",
            List.of(field1, field2),
            List.of(Map.of("1000", 0.1f, "5000", 0.9f), Map.of("6000", 0.8f, "4000", 0.2f))
        );

        // Search on first field
        NeuralSparseQueryBuilder queryBuilder1 = getNeuralSparseQueryBuilder(field1, 2, 1.0f, 10, Map.of("1000", 0.5f, "2000", 0.5f));

        Map<String, Object> searchResults1 = search(TEST_INDEX_NAME, queryBuilder1, 10);
        assertNotNull(searchResults1);
        assertTrue(getHitCount(searchResults1) > 0);

        // Search on second field
        NeuralSparseQueryBuilder queryBuilder2 = getNeuralSparseQueryBuilder(field2, 2, 1.0f, 10, Map.of("3000", 0.5f, "4000", 0.5f));

        Map<String, Object> searchResults2 = search(TEST_INDEX_NAME, queryBuilder2, 10);
        assertNotNull(searchResults2);
        assertTrue(getHitCount(searchResults2) > 0);
    }

    @SneakyThrows
    public void testSearchWithCustomizedQuantizationCeil() {
        assumeLuceneEngine(QUANTIZATION_IS_LUCENE_ONLY);
        Settings indexSettings = Settings.builder()
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", 0)
            .put("index.sparse", true)
            .build();
        String indexMappings = prepareIndexMapping(1, 0.4f, 0.1f, 1, 5.0f, 6.0f, TEST_SPARSE_FIELD_NAME);

        Request request = new Request("PUT", "/" + TEST_INDEX_NAME);
        String body = String.format(
            Locale.ROOT,
            "{\n" + "  \"settings\": %s,\n" + "  \"mappings\": %s\n" + "}",
            indexSettings,
            indexMappings
        );
        request.setJsonEntity(body);
        Response response = client().performRequest(request);
        assertEquals(RestStatus.OK, RestStatus.fromCode(response.getStatusLine().getStatusCode()));

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(Map.of("1000", 4.0f, "2000", 5.0f, "3000", 6.0f))
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder1 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("1000", 5.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder2 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("1000", 6.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder3 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("1000", 7.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder4 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("2000", 5.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder5 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("2000", 6.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder6 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("2000", 7.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder7 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("3000", 5.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder8 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("3000", 6.0f)
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder9 = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            1,
            1.0f,
            1,
            Map.of("3000", 7.0f)
        );

        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder1, 20.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder2, 24.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder3, 24.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder4, 25.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder5, 30.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder6, 30.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder7, 25.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder8, 30.0f);
        verifyTopDocScoreExpected(TEST_INDEX_NAME, neuralSparseQueryBuilder9, 30.0f);
    }

    public void testSearchDocumentsWithoutMethodParametersSingleShard() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            )
        );

        // Create query without specifying method_parameters (sparseAnnQueryBuilder is null)
        NeuralSparseQueryBuilder neuralSparseQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_SPARSE_FIELD_NAME)
            .queryTokensMapSupplier(() -> Map.of("1000", 0.1f, "2000", 0.2f));

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(4, getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("8", "7", "6", "5"), actualIds);
    }

    public void testSearchDocumentsWithoutMethodParametersMultipleShard() throws Exception {
        int shards = 3;
        int replicas = getEffectiveReplicaCount(3);
        int docCount = 20;
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 5, 0.4f, 0.5f, docCount, shards, replicas);

        List<Map<String, Float>> docs = prepareIngestDocuments(docCount);
        List<String> text = new ArrayList<>();
        for (int i = 0; i < docCount; ++i) {
            if (i % 2 == 0) {
                text.add("apple");
            } else {
                text.add("tree");
            }
        }
        List<String> routingIds = SparseTestCommon.generateUniqueRoutingIds(shards);
        for (int i = 0; i < shards; ++i) {
            ingestDocuments(TEST_INDEX_NAME, TEST_TEXT_FIELD_NAME, TEST_SPARSE_FIELD_NAME, docs, text, i * docCount + 1, routingIds.get(i));
        }

        forceMerge(TEST_INDEX_NAME);
        // wait until force merge complete
        waitForSegmentMerge(TEST_INDEX_NAME, shards, replicas);
        // there are replica segments
        assertEquals(shards * (replicas + 1), getSegmentCount(TEST_INDEX_NAME));

        // filter apple
        BoolQueryBuilder filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "apple"));

        // Create query without specifying method_parameters (sparseAnnQueryBuilder is null)
        NeuralSparseQueryBuilder neuralSparseQueryBuilder = new NeuralSparseQueryBuilder().fieldName(TEST_SPARSE_FIELD_NAME)
            .queryTokensMapSupplier(() -> Map.of("1000", 0.1f));

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, neuralSparseQueryBuilder, 20);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) <= 15);
    }

    public void testSearchNestedFieldWithRawSparseVectors() throws Exception {
        String nestedFieldName = "nested_data";
        String sparseFieldName = nestedFieldName + "." + SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY;

        createNestedSparseIndex(TEST_INDEX_NAME, nestedFieldName, SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY, 4, 0.4f, 0.5f, 3);

        List<List<Map<String, Float>>> documentsWithChunks = List.of(
            List.of(Map.of("1000", 0.9f, "2000", 0.1f), Map.of("1000", 0.6f, "2000", 0.4f), Map.of("1000", 0.3f, "2000", 0.7f)),
            List.of(Map.of("1000", 0.8f, "2000", 0.2f), Map.of("1000", 0.5f, "2000", 0.5f), Map.of("1000", 0.2f, "2000", 0.8f)),
            List.of(Map.of("1000", 0.7f, "2000", 0.3f), Map.of("1000", 0.4f, "2000", 0.6f), Map.of("1000", 0.1f, "3000", 0.9f))
        );

        ingestNestedDocumentsAndForceMergeForSingleShard(TEST_INDEX_NAME, nestedFieldName, documentsWithChunks, null);

        assertEquals(3, getDocCount(TEST_INDEX_NAME));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            sparseFieldName,
            2,
            1.0f,
            10,
            Map.of("1000", 1.5f, "2000", 0.5f)
        );

        QueryBuilder nestedQuery = QueryBuilders.nestedQuery(nestedFieldName, neuralSparseQueryBuilder, ScoreMode.Max);

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, nestedQuery, 10);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) > 0);
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(List.of("1", "2", "3"), actualIds);
    }

    public void testSearchNestedFieldWithModelInferencing() throws Exception {
        String modelId = prepareSparseEncodingModel();
        String nestedFieldName = "passage_chunk_embedding";
        String sparseFieldName = nestedFieldName + "." + SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY;

        URL pipelineURLPath = classLoader.getResource("processor/PipelineForTextChunkingAndSparseEncoding.json");
        Objects.requireNonNull(pipelineURLPath);
        String pipelineConfiguration = Files.readString(Path.of(pipelineURLPath.toURI()));
        pipelineConfiguration = pipelineConfiguration.replace("${MODEL_ID}", modelId);

        createPipelineProcessor(pipelineConfiguration, PIPELINE_NAME, "", null);

        createNestedSparseIndex(TEST_INDEX_NAME, nestedFieldName, SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY, 4, 0.4f, 0.5f, 3);
        updateIndexSettings(TEST_INDEX_NAME, Settings.builder().put("index.default_pipeline", PIPELINE_NAME));

        String doc1 = "{\"passage_text\": \"hello world this is a test document for chunking\"}";
        String doc2 = "{\"passage_text\": \"machine learning models are used for neural search\"}";
        String doc3 = "{\"passage_text\": \"opensearch provides powerful search capabilities for applications\"}";

        ingestDocument(TEST_INDEX_NAME, doc1, "1");
        ingestDocument(TEST_INDEX_NAME, doc2, "2");
        ingestDocument(TEST_INDEX_NAME, doc3, "3");

        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME);

        assertEquals(3, getDocCount(TEST_INDEX_NAME));

        SparseAnnQueryBuilder annQueryBuilder = new SparseAnnQueryBuilder().queryCut(2).fieldName(sparseFieldName).heapFactor(1.0f).k(5);

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = new NeuralSparseQueryBuilder().sparseAnnQueryBuilder(annQueryBuilder)
            .fieldName(sparseFieldName)
            .modelId(modelId)
            .queryText("hello world");

        QueryBuilder nestedQuery = QueryBuilders.nestedQuery(nestedFieldName, neuralSparseQueryBuilder, ScoreMode.Max);

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, nestedQuery, 10);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) > 0);
        // Doc 1 with "hello world" should be in the results
        assertEquals("1", getDocIDs(searchResults).get(0));
    }

    public void testSearchNestedFieldWithRawSparseVectorsMultipleShard() throws Exception {
        int shards = 3;
        int replicas = getEffectiveReplicaCount(3);
        String nestedFieldName = "nested_data";
        String sparseFieldName = nestedFieldName + "." + SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY;

        createNestedSparseIndex(
            TEST_INDEX_NAME,
            nestedFieldName,
            SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY,
            4,
            0.4f,
            0.5f,
            3,
            shards,
            replicas
        );

        List<List<Map<String, Float>>> documentsWithChunks = List.of(
            List.of(Map.of("1000", 0.9f, "2000", 0.1f), Map.of("1000", 0.6f, "2000", 0.4f), Map.of("1000", 0.3f, "2000", 0.7f)),
            List.of(Map.of("1000", 0.8f, "2000", 0.2f), Map.of("1000", 0.5f, "2000", 0.5f), Map.of("1000", 0.2f, "2000", 0.8f)),
            List.of(Map.of("1000", 0.7f, "2000", 0.3f), Map.of("1000", 0.4f, "2000", 0.6f), Map.of("1000", 0.1f, "3000", 0.9f))
        );

        List<String> routingIds = SparseTestCommon.generateUniqueRoutingIds(shards);
        for (int i = 0; i < shards; ++i) {
            String payload = SparseTestCommon.prepareNestedSparseBulkIngestPayloadWithMultipleChunks(
                TEST_INDEX_NAME,
                nestedFieldName,
                documentsWithChunks,
                i * documentsWithChunks.size() + 1
            );
            bulkIngest(payload, null, routingIds.get(i));
        }

        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME, shards, replicas);
        assertEquals(shards * (replicas + 1), getSegmentCount(TEST_INDEX_NAME));

        assertEquals(shards * documentsWithChunks.size(), getDocCount(TEST_INDEX_NAME));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            sparseFieldName,
            2,
            1.0f,
            10,
            Map.of("1000", 1.5f, "2000", 0.5f)
        );

        QueryBuilder nestedQuery = QueryBuilders.nestedQuery(nestedFieldName, neuralSparseQueryBuilder, ScoreMode.Max);

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, nestedQuery, 20);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) > 0);

        // Verify search results across multiple shards
        // We ingested 3 documents per shard across 3 shards (total 9 documents)
        // Each document has 3 sparse vectors with decreasing scores for high-weighted token "1000":
        // - Doc 1,4,7 (first doc per shard)
        // - Doc 2,5,8 (second doc per shard)
        // - Doc 3,6,9 (third doc per shard)
        // Expected ranking: [1,4,7] > [2,5,8] > [3,6,9]
        List<String> actualIds = getDocIDs(searchResults);
        assertTrue(actualIds.size() >= 9);
        Set<String> topThreeIds = new HashSet<>(actualIds.subList(0, 3));
        Set<String> middleThreeIds = new HashSet<>(actualIds.subList(3, 6));
        Set<String> lastThreeIds = new HashSet<>(actualIds.subList(6, 9));
        assertEquals(Set.of("1", "4", "7"), topThreeIds);
        assertEquals(Set.of("2", "5", "8"), middleThreeIds);
        assertEquals(Set.of("3", "6", "9"), lastThreeIds);
    }

    /**
     * The index and query of {@link #testSearchNestedFieldWithRawSparseVectorsMultipleShard()}, searched right after the
     * forward-index cache is cleared. Every vector the query reads then comes from the doc values in cluster order, where
     * doc ids can go backward and parent documents have no vector. That test only reads the doc values when the cache
     * misses by chance, which is how its CI failures happened. Lucene engine only: clear_cache skips native-engine
     * indices, and a native search does not read the Java forward index.
     */
    @SuppressWarnings("unchecked")
    public void testSearchNestedFieldWithRawSparseVectorsMultipleShard_whenForwardIndexCacheIsCold() throws Exception {
        assumeLuceneEngine("clear_cache skips native-engine indices and a native search does not read the forward index");
        int shards = 3;
        int replicas = getEffectiveReplicaCount(3);
        String nestedFieldName = "nested_data";
        String sparseFieldName = nestedFieldName + "." + SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY;

        createNestedSparseIndex(
            TEST_INDEX_NAME,
            nestedFieldName,
            SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY,
            4,
            0.4f,
            0.5f,
            3,
            shards,
            replicas
        );

        List<List<Map<String, Float>>> documentsWithChunks = List.of(
            List.of(Map.of("1000", 0.9f, "2000", 0.1f), Map.of("1000", 0.6f, "2000", 0.4f), Map.of("1000", 0.3f, "2000", 0.7f)),
            List.of(Map.of("1000", 0.8f, "2000", 0.2f), Map.of("1000", 0.5f, "2000", 0.5f), Map.of("1000", 0.2f, "2000", 0.8f)),
            List.of(Map.of("1000", 0.7f, "2000", 0.3f), Map.of("1000", 0.4f, "2000", 0.6f), Map.of("1000", 0.1f, "3000", 0.9f))
        );

        List<String> routingIds = SparseTestCommon.generateUniqueRoutingIds(shards);
        for (int i = 0; i < shards; ++i) {
            String payload = SparseTestCommon.prepareNestedSparseBulkIngestPayloadWithMultipleChunks(
                TEST_INDEX_NAME,
                nestedFieldName,
                documentsWithChunks,
                i * documentsWithChunks.size() + 1
            );
            bulkIngest(payload, null, routingIds.get(i));
        }

        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME, shards, replicas);
        assertEquals(shards * (replicas + 1), getSegmentCount(TEST_INDEX_NAME));
        assertEquals(shards * documentsWithChunks.size(), getDocCount(TEST_INDEX_NAME));

        Response clearCacheResponse = client().performRequest(new Request("POST", "/_plugins/_neural/clear_cache/" + TEST_INDEX_NAME));
        assertEquals(RestStatus.OK, RestStatus.fromCode(clearCacheResponse.getStatusLine().getStatusCode()));
        // A broadcast-by-node action answers 200 even when a shard copy failed to clear, which would leave that copy warm
        Map<String, Object> clearCacheShards = (Map<String, Object>) createParser(
            XContentType.JSON.xContent(),
            clearCacheResponse.getEntity().getContent()
        ).map().get("_shards");
        assertEquals(0, clearCacheShards.get("failed"));
        assertEquals(clearCacheShards.get("total"), clearCacheShards.get("successful"));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            sparseFieldName,
            2,
            1.0f,
            10,
            Map.of("1000", 1.5f, "2000", 0.5f)
        );
        QueryBuilder nestedQuery = QueryBuilders.nestedQuery(nestedFieldName, neuralSparseQueryBuilder, ScoreMode.Max);
        Map<String, Object> searchResults = search(TEST_INDEX_NAME, nestedQuery, 20);

        // Every parent document has a chunk with token 1000, so all 9 match, ranked as in the warm-cache test
        assertEquals(shards * documentsWithChunks.size(), getHitCount(searchResults));
        List<String> actualIds = getDocIDs(searchResults);
        assertEquals(Set.of("1", "4", "7"), new HashSet<>(actualIds.subList(0, 3)));
        assertEquals(Set.of("2", "5", "8"), new HashSet<>(actualIds.subList(3, 6)));
        assertEquals(Set.of("3", "6", "9"), new HashSet<>(actualIds.subList(6, 9)));
    }

    public void testSearchNestedFieldWithModelInferencingMultipleShard() throws Exception {
        int shards = 3;
        int replicas = getEffectiveReplicaCount(3);
        String modelId = prepareSparseEncodingModel();
        String nestedFieldName = "passage_chunk_embedding";
        String sparseFieldName = nestedFieldName + "." + SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY;
        String pipelineName = "chunking-sparse-pipeline";

        URL pipelineURLPath = classLoader.getResource("processor/PipelineForTextChunkingAndSparseEncoding.json");
        Objects.requireNonNull(pipelineURLPath);
        String pipelineConfiguration = Files.readString(Path.of(pipelineURLPath.toURI()));
        pipelineConfiguration = pipelineConfiguration.replace("${MODEL_ID}", modelId);

        createPipelineProcessor(pipelineConfiguration, pipelineName, "", null);

        createNestedSparseIndex(
            TEST_INDEX_NAME,
            nestedFieldName,
            SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY,
            4,
            0.4f,
            0.5f,
            3,
            shards,
            replicas
        );
        updateIndexSettings(TEST_INDEX_NAME, Settings.builder().put("index.default_pipeline", pipelineName));

        List<String> documents = List.of(
            "{\"passage_text\": \"hello world this is a test document for chunking\"}",
            "{\"passage_text\": \"machine learning models are used for neural search\"}",
            "{\"passage_text\": \"opensearch provides powerful search capabilities for applications\"}"
        );

        List<String> routingIds = SparseTestCommon.generateUniqueRoutingIds(shards);
        int docId = 1;
        for (int i = 0; i < shards; ++i) {
            StringBuilder payloadBuilder = new StringBuilder();
            for (String doc : documents) {
                payloadBuilder.append(
                    String.format(Locale.ROOT, "{ \"index\": { \"_index\": \"%s\", \"_id\": \"%d\"} }", TEST_INDEX_NAME, docId)
                );
                payloadBuilder.append(System.lineSeparator());
                payloadBuilder.append(doc);
                payloadBuilder.append(System.lineSeparator());
                docId++;
            }
            bulkIngest(payloadBuilder.toString(), null, routingIds.get(i));
        }

        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME, shards, replicas);
        assertEquals(shards * (replicas + 1), getSegmentCount(TEST_INDEX_NAME));

        assertEquals(shards * documents.size(), getDocCount(TEST_INDEX_NAME));

        SparseAnnQueryBuilder annQueryBuilder = new SparseAnnQueryBuilder().queryCut(2).fieldName(sparseFieldName).heapFactor(1.0f).k(5);

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = new NeuralSparseQueryBuilder().sparseAnnQueryBuilder(annQueryBuilder)
            .fieldName(sparseFieldName)
            .modelId(modelId)
            .queryText("hello world");

        QueryBuilder nestedQuery = QueryBuilders.nestedQuery(nestedFieldName, neuralSparseQueryBuilder, ScoreMode.Max);

        Map<String, Object> searchResults = search(TEST_INDEX_NAME, nestedQuery, 20);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) > 0);
        // Documents with "hello world" should be in the results. The documents are with id "1", "4" and "7"
        List<String> actualIds = getDocIDs(searchResults);
        assertTrue(actualIds.size() >= 3);
        Set<String> topThreeIds = new HashSet<>(actualIds.subList(0, 3));
        assertEquals(Set.of("1", "4", "7"), topThreeIds);
    }

    public void testSearchMixedNestedFieldsWithDifferentSearchStrategies() throws Exception {
        // Tests an index with two nested parent fields:
        // 1. sparse_ann_parent_field - uses sparse ANN search with method parameters
        // 2. plain_neural_sparse_parent_field - uses plain neural sparse search
        // Both fields contain nested passage chunks with sparse encoding, processed by the same pipeline
        String modelId = prepareSparseEncodingModel();
        String sparseAnnParentField = "sparse_ann_parent_field";
        String plainNeuralSparseParentField = "plain_neural_sparse_parent_field";
        String nestedChunkField = "passage_chunk_embedding";
        String sparseFieldName = nestedChunkField + "." + SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY;
        String pipelineName = "multi-field-chunking-pipeline";

        URL pipelineURLPath = classLoader.getResource("processor/PipelineForMultiFieldTextChunkingAndSparseEncoding.json");
        Objects.requireNonNull(pipelineURLPath);
        String pipelineConfiguration = Files.readString(Path.of(pipelineURLPath.toURI()));
        pipelineConfiguration = pipelineConfiguration.replace("${MODEL_ID}", modelId);

        createPipelineProcessor(pipelineConfiguration, pipelineName, "", null);

        String indexMappings = prepareMixedNestedFieldsIndexMapping(
            sparseAnnParentField,
            plainNeuralSparseParentField,
            nestedChunkField,
            SparseEncodingProcessor.LIST_TYPE_NESTED_MAP_KEY,
            4,
            0.4f,
            0.5f,
            8
        );

        String indexSettings = prepareIndexSettings(1, 0);
        Request request = new Request("PUT", "/" + TEST_INDEX_NAME);
        String body = String.format(
            Locale.ROOT,
            "{\n" + "  \"settings\": %s,\n" + "  \"mappings\": %s\n" + "}",
            indexSettings,
            indexMappings
        );
        request.setJsonEntity(body);
        Response response = client().performRequest(request);
        assertEquals(RestStatus.OK, RestStatus.fromCode(response.getStatusLine().getStatusCode()));

        updateIndexSettings(TEST_INDEX_NAME, Settings.builder().put("index.default_pipeline", pipelineName));

        String doc1 = String.format(
            Locale.ROOT,
            "{\"%s\": {\"passage_text\": \"hello world test document\"}, \"%s\": {\"passage_text\": \"hello world test document\"}}",
            sparseAnnParentField,
            plainNeuralSparseParentField
        );
        String doc2 = String.format(
            Locale.ROOT,
            "{\"%s\": {\"passage_text\": \"machine learning neural search\"}, \"%s\": {\"passage_text\": \"machine learning neural search\"}}",
            sparseAnnParentField,
            plainNeuralSparseParentField
        );
        String doc3 = String.format(
            Locale.ROOT,
            "{\"%s\": {\"passage_text\": \"opensearch search capabilities\"}, \"%s\": {\"passage_text\": \"opensearch search capabilities\"}}",
            sparseAnnParentField,
            plainNeuralSparseParentField
        );

        StringBuilder payloadBuilder = new StringBuilder();
        int docId = 1;
        for (String doc : List.of(doc1, doc2, doc3)) {
            payloadBuilder.append(
                String.format(Locale.ROOT, "{ \"index\": { \"_index\": \"%s\", \"_id\": \"%d\"} }", TEST_INDEX_NAME, docId)
            );
            payloadBuilder.append(System.lineSeparator());
            payloadBuilder.append(doc);
            payloadBuilder.append(System.lineSeparator());
            docId++;
        }
        bulkIngest(payloadBuilder.toString(), null);

        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME);

        assertEquals(3, getDocCount(TEST_INDEX_NAME));

        // Test 1: Search using sparse ANN on first parent field
        String sparseAnnFieldPath = sparseAnnParentField + "." + sparseFieldName;
        SparseAnnQueryBuilder annQueryBuilder = new SparseAnnQueryBuilder().queryCut(2).fieldName(sparseAnnFieldPath).heapFactor(1.0f).k(5);

        NeuralSparseQueryBuilder sparseAnnQuery = new NeuralSparseQueryBuilder().sparseAnnQueryBuilder(annQueryBuilder)
            .fieldName(sparseAnnFieldPath)
            .modelId(modelId)
            .queryText("hello world");

        QueryBuilder nestedSparseAnnQuery = QueryBuilders.nestedQuery(
            sparseAnnParentField + "." + nestedChunkField,
            sparseAnnQuery,
            ScoreMode.Max
        );

        Map<String, Object> sparseAnnResults = search(TEST_INDEX_NAME, nestedSparseAnnQuery, 10);
        assertNotNull(sparseAnnResults);
        assertTrue(getHitCount(sparseAnnResults) > 0);
        assertEquals("1", getDocIDs(sparseAnnResults).get(0));

        // Test 2: Search using plain neural sparse on second parent field
        String plainFieldPath = plainNeuralSparseParentField + "." + sparseFieldName;
        NeuralSparseQueryBuilder plainQuery = new NeuralSparseQueryBuilder().fieldName(plainFieldPath)
            .modelId(modelId)
            .queryText("hello world");

        QueryBuilder nestedPlainQuery = QueryBuilders.nestedQuery(
            plainNeuralSparseParentField + "." + nestedChunkField,
            plainQuery,
            ScoreMode.Max
        );

        Map<String, Object> plainResults = search(TEST_INDEX_NAME, nestedPlainQuery, 10);
        assertNotNull(plainResults);
        assertTrue(getHitCount(plainResults) > 0);
        assertEquals("1", getDocIDs(plainResults).get(0));

        // Both field should yield the same search results
        assertEquals(getDocIDs(sparseAnnResults), getDocIDs(plainResults));
    }

    public void testSearchMixedFieldTypesWithinSingleParent() throws Exception {
        // Tests an index with a parent object containing two different field types:
        // 1. rank_features_embedding - rank_features type (no method parameters)
        // 2. sparse_ann_embedding - sparse_vector type with seismic method
        // Both fields are populated by the same sparse encoding processor from different source text fields
        String modelId = prepareSparseEncodingModel();
        String parentField = "parent";
        String rankFeaturesField = "rank_features_embedding";
        String sparseVectorField = "sparse_ann_embedding";
        String pipelineName = "mixed-field-encoding-pipeline";

        URL pipelineURLPath = classLoader.getResource("processor/PipelineForMixedFieldSparseEncoding.json");
        Objects.requireNonNull(pipelineURLPath);
        String pipelineConfiguration = Files.readString(Path.of(pipelineURLPath.toURI()));
        pipelineConfiguration = pipelineConfiguration.replace("${MODEL_ID}", modelId);

        createPipelineProcessor(pipelineConfiguration, pipelineName, "", null);

        String indexMappings = prepareMixedFieldTypeIndexMapping(parentField, rankFeaturesField, sparseVectorField, 4, 0.4f, 0.5f, 8);

        String indexSettings = prepareIndexSettings(1, 0);
        Request request = new Request("PUT", "/" + TEST_INDEX_NAME);
        String body = String.format(
            Locale.ROOT,
            "{\n" + "  \"settings\": %s,\n" + "  \"mappings\": %s\n" + "}",
            indexSettings,
            indexMappings
        );
        request.setJsonEntity(body);
        Response response = client().performRequest(request);
        assertEquals(RestStatus.OK, RestStatus.fromCode(response.getStatusLine().getStatusCode()));

        updateIndexSettings(TEST_INDEX_NAME, Settings.builder().put("index.default_pipeline", pipelineName));

        // Ingest documents with two text fields that will be encoded into different field types
        String doc1 = String.format(
            Locale.ROOT,
            "{\"%s\": {\"passage_text_1\": \"hello world test\", \"passage_text_2\": \"hello world test\"}}",
            parentField
        );
        String doc2 = String.format(
            Locale.ROOT,
            "{\"%s\": {\"passage_text_1\": \"machine learning\", \"passage_text_2\": \"machine learning\"}}",
            parentField
        );
        String doc3 = String.format(
            Locale.ROOT,
            "{\"%s\": {\"passage_text_1\": \"opensearch capabilities\", \"passage_text_2\": \"opensearch capabilities\"}}",
            parentField
        );

        StringBuilder payloadBuilder = new StringBuilder();
        int docId = 1;
        for (String doc : List.of(doc1, doc2, doc3)) {
            payloadBuilder.append(
                String.format(Locale.ROOT, "{ \"index\": { \"_index\": \"%s\", \"_id\": \"%d\"} }", TEST_INDEX_NAME, docId)
            );
            payloadBuilder.append(System.lineSeparator());
            payloadBuilder.append(doc);
            payloadBuilder.append(System.lineSeparator());
            docId++;
        }
        bulkIngest(payloadBuilder.toString(), null);

        forceMerge(TEST_INDEX_NAME);
        waitForSegmentMerge(TEST_INDEX_NAME);

        assertEquals(3, getDocCount(TEST_INDEX_NAME));

        // Test 1: Search using sparse ANN on sparse_vector field (sparse_ann_embedding)
        String sparseVectorFieldPath = parentField + "." + sparseVectorField;
        SparseAnnQueryBuilder annQueryBuilder = new SparseAnnQueryBuilder().queryCut(2)
            .fieldName(sparseVectorFieldPath)
            .heapFactor(1.0f)
            .k(5);

        NeuralSparseQueryBuilder sparseAnnQuery = new NeuralSparseQueryBuilder().sparseAnnQueryBuilder(annQueryBuilder)
            .fieldName(sparseVectorFieldPath)
            .modelId(modelId)
            .queryText("hello world");

        Map<String, Object> sparseAnnResults = search(TEST_INDEX_NAME, sparseAnnQuery, 10);
        assertNotNull(sparseAnnResults);
        assertTrue(getHitCount(sparseAnnResults) > 0);
        assertEquals("1", getDocIDs(sparseAnnResults).get(0));

        // Test 2: Search using plain neural sparse on rank_features field (rank_features_embedding)
        String rankFeaturesFieldPath = parentField + "." + rankFeaturesField;
        NeuralSparseQueryBuilder plainQuery = new NeuralSparseQueryBuilder().fieldName(rankFeaturesFieldPath)
            .modelId(modelId)
            .queryText("hello world");

        Map<String, Object> plainResults = search(TEST_INDEX_NAME, plainQuery, 10);
        assertNotNull(plainResults);
        assertTrue(getHitCount(plainResults) > 0);
        assertEquals("1", getDocIDs(plainResults).get(0));

        // Both field should yield the same search results
        assertEquals(getDocIDs(sparseAnnResults), getDocIDs(plainResults));
    }

    @SuppressWarnings("unchecked")
    private void verifyTopDocScoreExpected(String indexName, NeuralSparseQueryBuilder neuralSparseQueryBuilder, float expectedScore) {
        float deltaForScoreAssertion = 1f; // score delta needs to be bigger due to quantization
        Map<String, Object> searchResults1 = search(indexName, neuralSparseQueryBuilder, 1);
        assertNotNull(searchResults1);
        Map<String, Object> hitsMap = (Map<String, Object>) searchResults1.get("hits");
        List<Object> hitsList = (List<Object>) hitsMap.get("hits");
        for (Object hitsObject : hitsList) {
            Map<String, Object> mapObject = (Map<String, Object>) hitsObject;
            float score = NumberUtils.createFloat(mapObject.get("_score").toString());
            assertEquals(expectedScore, score, deltaForScoreAssertion);
        }
    }

    @SuppressWarnings("unchecked")
    public void testSearchWithExplain_BasicScoring() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 4);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            )
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f)
        );

        Map<String, Object> searchResults = searchWithExplain(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) > 0);

        Map<String, Object> hitsMap = (Map<String, Object>) searchResults.get("hits");
        List<Map<String, Object>> hitsList = (List<Map<String, Object>>) hitsMap.get("hits");

        for (Map<String, Object> hit : hitsList) {
            Map<String, Object> explanation = (Map<String, Object>) hit.get("_explanation");

            assertExplanationContains(explanation, "query token pruning", "raw dot product score", "quantization rescaling");
            assertExplanationScoreMatchesHit(hit);
        }
    }

    @SuppressWarnings("unchecked")
    public void testSearchWithExplain_FallBackToRankFeaturesScoring() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f)
            )
        );

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,
            Map.of("1000", 0.1f, "2000", 0.2f)
        );

        Map<String, Object> searchResults = searchWithExplain(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertTrue(getHitCount(searchResults) > 0);

        Map<String, Object> hitsMap = (Map<String, Object>) searchResults.get("hits");
        List<Map<String, Object>> hitsList = (List<Map<String, Object>>) hitsMap.get("hits");

        for (Map<String, Object> hit : hitsList) {
            Map<String, Object> explanation = (Map<String, Object>) hit.get("_explanation");
            if (SparseEngine.NATIVE == engine) {
                // Native has no rank_features to fall back to -- it never writes FeatureFields -- so it
                // explains the exact float dot product nsparse's inverted index scored the segment with.
                assertExplanationContains(explanation, "query token pruning", "dot product score (exact)");
                assertExplanationNotContains(explanation, "quantization rescaling");
                assertExplanationScoreMatchesHit(hit);
            } else {
                assertExplanationNotContains(explanation, "query token pruning", "raw dot product score", "quantization rescaling");
            }
        }
    }

    /**
     * A boost has to reach the score on both engines. The native path returns nsparse's decoded
     * score directly, so it is the one place a boost can be silently dropped -- and explain
     * recomputes the score independently, so a boost applied in only one of the two shows up as a
     * mismatch rather than as a plausible-looking number.
     */
    @SuppressWarnings("unchecked")
    public void testSearchWithExplain_BoostIsAppliedAndExplained() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 4, 0.4f, 0.5f, 4);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            )
        );

        final float boost = 3.0f;
        Map<String, Float> queryTokens = Map.of("1000", 0.1f, "2000", 0.2f);
        Map<String, Object> unboosted = searchWithExplain(
            TEST_INDEX_NAME,
            getNeuralSparseQueryBuilder(TEST_SPARSE_FIELD_NAME, 2, 1.0f, 10, queryTokens),
            10
        );
        Map<String, Object> boosted = searchWithExplain(
            TEST_INDEX_NAME,
            getNeuralSparseQueryBuilder(TEST_SPARSE_FIELD_NAME, 2, 1.0f, 10, queryTokens).boost(boost),
            10
        );

        Map<String, Float> unboostedScores = scoresByDocId(unboosted);
        List<Map<String, Object>> boostedHits = (List<Map<String, Object>>) ((Map<String, Object>) boosted.get("hits")).get("hits");
        assertFalse("expected hits to boost", boostedHits.isEmpty());

        for (Map<String, Object> hit : boostedHits) {
            String docId = hit.get("_id").toString();
            float boostedScore = Float.parseFloat(hit.get("_score").toString());
            Float unboostedScore = unboostedScores.get(docId);
            assertNotNull("doc " + docId + " should also match the unboosted query", unboostedScore);
            assertEquals(
                "boost should scale the score for doc " + docId,
                unboostedScore * boost,
                boostedScore,
                Math.max(1e-4f, unboostedScore * boost * 1e-3f)
            );
            assertExplanationScoreMatchesHit(hit);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Float> scoresByDocId(Map<String, Object> searchResults) {
        Map<String, Float> scores = new java.util.HashMap<>();
        List<Map<String, Object>> hits = (List<Map<String, Object>>) ((Map<String, Object>) searchResults.get("hits")).get("hits");
        for (Map<String, Object> hit : hits) {
            scores.put(hit.get("_id").toString(), Float.parseFloat(hit.get("_score").toString()));
        }
        return scores;
    }

    @SuppressWarnings("unchecked")
    public void testSearchWithExplain_ExactSearchMode() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 8, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            ),
            List.of("apple", "tree", "apple", "tree", "apple", "tree", "apple", "tree")
        );

        // Filter for "apple" - 4 documents match
        // k=10, P=4, so P <= k triggers exact search mode
        BoolQueryBuilder filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "apple"));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            10,  // k=10 > P=4, so exact search mode
            Map.of("1000", 0.1f, "2000", 0.2f),
            filter
        );

        Map<String, Object> searchResults = searchWithExplain(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        assertEquals(4, getHitCount(searchResults));

        // Verify explanation indicates exact search mode
        Map<String, Object> hitsMap = (Map<String, Object>) searchResults.get("hits");
        List<Map<String, Object>> hitsList = (List<Map<String, Object>>) hitsMap.get("hits");

        for (Map<String, Object> hit : hitsList) {
            Map<String, Object> explanation = (Map<String, Object>) hit.get("_explanation");
            assertExplanationContains(explanation, "exact search mode", "4 documents <= k=10");
            assertExplanationScoreMatchesHit(hit);
        }
    }

    @SuppressWarnings("unchecked")
    public void testSearchWithExplain_ApproximateSearchMode() throws Exception {
        createSparseIndex(TEST_INDEX_NAME, TEST_SPARSE_FIELD_NAME, 8, 0.4f, 0.5f, 8);

        ingestDocumentsAndForceMergeForSingleShard(
            TEST_INDEX_NAME,
            TEST_TEXT_FIELD_NAME,
            TEST_SPARSE_FIELD_NAME,
            List.of(
                Map.of("1000", 0.1f, "2000", 0.1f),
                Map.of("1000", 0.2f, "2000", 0.2f),
                Map.of("1000", 0.3f, "2000", 0.3f),
                Map.of("1000", 0.4f, "2000", 0.4f),
                Map.of("1000", 0.5f, "2000", 0.5f),
                Map.of("1000", 0.6f, "2000", 0.6f),
                Map.of("1000", 0.7f, "2000", 0.7f),
                Map.of("1000", 0.8f, "2000", 0.8f)
            ),
            List.of("apple", "apple", "apple", "apple", "apple", "apple", "apple", "tree")
        );

        // Filter for "apple" - 7 documents match
        // k=4, P=7, so P > k triggers approximate search mode with post-filtering
        BoolQueryBuilder filter = new BoolQueryBuilder();
        filter.must(new MatchQueryBuilder(TEST_TEXT_FIELD_NAME, "apple"));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder = getNeuralSparseQueryBuilder(
            TEST_SPARSE_FIELD_NAME,
            2,
            1.0f,
            4,  // k=4 < P=7, so approximate search mode
            Map.of("1000", 0.1f, "2000", 0.2f),
            filter
        );

        Map<String, Object> searchResults = searchWithExplain(TEST_INDEX_NAME, neuralSparseQueryBuilder, 10);
        assertNotNull(searchResults);
        // Results are intersection of top-k ANN results and filter results
        assertTrue(getHitCount(searchResults) > 0);

        // Verify explanation indicates approximate search mode
        Map<String, Object> hitsMap = (Map<String, Object>) searchResults.get("hits");
        List<Map<String, Object>> hitsList = (List<Map<String, Object>>) hitsMap.get("hits");

        for (Map<String, Object> hit : hitsList) {
            Map<String, Object> explanation = (Map<String, Object>) hit.get("_explanation");
            assertExplanationContains(explanation, "approximate search mode", "7 documents > k=4");
        }
    }
}
