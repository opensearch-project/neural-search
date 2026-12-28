/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.collector;

import lombok.SneakyThrows;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.grouping.CollapseTopFieldDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.opensearch.index.mapper.KeywordFieldMapper;
import org.opensearch.index.mapper.NumberFieldMapper;
import org.opensearch.neuralsearch.query.HybridBulkScorer;
import org.opensearch.neuralsearch.query.HybridQuery;
import org.opensearch.neuralsearch.query.HybridQueryContext;
import org.opensearch.neuralsearch.query.HybridQueryScorer;
import org.opensearch.neuralsearch.query.HybridSubQueryScorer;
import org.opensearch.neuralsearch.search.HitsThresholdChecker;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.mockito.Mockito.mock;

public class HybridCollapsingTopDocsCollectorTests extends HybridCollectorTestCase {

    private static final String TEXT_FIELD_NAME = "field";
    private static final String INT_FIELD_NAME = "integerField";
    private static final String COLLAPSE_FIELD_NAME = "collapseField";
    private static final int numHits = 5;
    private static final int TOTAL_HITS_UP_TO = 1001;

    public void testKeywordCollapse_whenCollectAndTopDocs_thenSuccessful() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // Add 1000 documents with keyword collapse field values
        for (int i = 0; i < 1000; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 10));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 1000).toArray();
        List<Float> scores = Stream.generate(() -> random().nextFloat()).limit(1000).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());  // One for each sub-query

        for (CollapseTopFieldDocs collapseTopFieldDocs : topDocs) {
            // With flat queue, totalHits counts all docs with score > 0 per sub-query
            // random().nextFloat() returns [0.0, 1.0), so nearly all 1000 docs have score > 0
            assertTrue(collapseTopFieldDocs.totalHits.value() >= 999);
            assertEquals(numHits, collapseTopFieldDocs.scoreDocs.length);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenHitCountEqualsThreshold_thenTotalHitsExact() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());
        addKeywordDoc(writer, 0, "text0", 100, "groupA");
        addKeywordDoc(writer, 1, "text1", 101, "groupB");
        addKeywordDoc(writer, 2, "text2", 102, "groupC");
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        // Threshold equals the number of matching docs: the count is exact, so collection must not terminate
        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(3)
        );
        collector.setWeight(mock(Weight.class));

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);
        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        float[] scores = { 0.9f, 0.8f, 0.7f };
        for (int doc = 0; doc < scores.length; doc++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[doc];
            leafCollector.collect(doc);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(TotalHits.Relation.EQUAL_TO, topDocs.get(0).totalHits.relation());
        assertEquals(3, topDocs.get(0).scoreDocs.length);
        assertEquals(3, collector.getTotalHits());

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenHitCountExceedsThreshold_thenRelationIsLowerBoundAndCollectionContinues() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());
        addKeywordDoc(writer, 0, "text0", 100, "groupA");
        addKeywordDoc(writer, 1, "text1", 101, "groupB");
        addKeywordDoc(writer, 2, "text2", 102, "groupC");
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(2)
        );
        collector.setWeight(mock(Weight.class));

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);
        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // The count lands exactly on the threshold after the second doc, which is still exact
        hybridScorer.resetScores();
        hybridScorer.getSubQueryScores()[0] = 0.9f;
        leafCollector.collect(0);
        hybridScorer.resetScores();
        hybridScorer.getSubQueryScores()[0] = 0.8f;
        leafCollector.collect(1);

        // The third doc exceeds the threshold, matching Lucene's TopScoreDocCollector
        hybridScorer.resetScores();
        hybridScorer.getSubQueryScores()[0] = 0.7f;
        leafCollector.collect(2);

        // The threshold only makes the hit count a lower bound; collection continues so later groups are still kept
        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, topDocs.get(0).totalHits.relation());
        assertEquals(3, topDocs.get(0).scoreDocs.length);
        assertEquals(3, collector.getTotalHits());

        reader.close();
        writer.close();
        directory.close();
    }

    public void testNumericCollapse_whenCollectAndTopDocs_thenSuccessful() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // Add 1000 documents with numeric collapse field values
        for (int i = 0; i < 1000; i++) {
            addNumericDoc(writer, i, "text" + i, 100 + i, i % 10);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(new SortField(INT_FIELD_NAME, SortField.Type.INT));
        NumberFieldMapper.NumberFieldType fieldType = new NumberFieldMapper.NumberFieldType(
            COLLAPSE_FIELD_NAME,
            NumberFieldMapper.NumberType.LONG
        );

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createNumeric(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 1000).toArray();
        List<Float> scores = Stream.generate(() -> random().nextFloat()).limit(1000).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());

        for (CollapseTopFieldDocs collapseTopFieldDocs : topDocs) {
            // With flat queue, totalHits counts all docs with score > 0 per sub-query
            assertTrue(collapseTopFieldDocs.totalHits.value() >= 999);
            assertEquals(numHits, collapseTopFieldDocs.scoreDocs.length);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenDefaultConfig_thenFlatQueueCollectsSuccessfully() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // Add 1000 documents with keyword collapse field values
        for (int i = 0; i < 1000; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 10));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 1000).toArray();
        List<Float> scores = Stream.generate(() -> random().nextFloat()).limit(1000).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());  // One for each sub-query

        for (CollapseTopFieldDocs collapseTopFieldDocs : topDocs) {
            // With flat queue, totalHits counts all docs with score > 0 per sub-query
            assertTrue(collapseTopFieldDocs.totalHits.value() >= 999);
            assertEquals(numHits, collapseTopFieldDocs.scoreDocs.length);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenManyDocsInSameGroup_thenFlatQueueHandlesCorrectly() throws IOException {
        /*
         * Tests that the flat per-sub-query queue correctly handles many documents
         * mapping to the same collapse group. With the flat queue approach, all docs
         * compete globally for the top-K slots regardless of group membership.
         */

        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // Add 100 documents where many documents map to the same collapse group
        // This creates the scenario where multiple documents compete for the same small queue
        for (int i = 0; i < 100; i++) {
            // Most documents map to "group0" to trigger the queue overflow scenario
            String collapseValue = (i < 50) ? "group0" : "group" + (i % 5);
            addKeywordDoc(writer, i, "text" + i, 100 + i, collapseValue);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        // CONFIGURATION: topNGroups with many docs in same group
        int topNGroups = 10;  // Want to return 10 top results

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            topNGroups,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 100).toArray();
        List<Float> scores = Stream.generate(() -> random().nextFloat()).limit(100).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // This exercises the flat queue with many docs competing for the same slots
        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());  // One for each sub-query

        for (CollapseTopFieldDocs collapseTopFieldDocs : topDocs) {
            // With flat queue, totalHits counts all docs with score > 0 per sub-query
            assertEquals(100, collapseTopFieldDocs.totalHits.value());

            // Flat queue of size topNGroups=10, so at most 10 results
            assertTrue("Should have some results", collapseTopFieldDocs.scoreDocs.length > 0);
            assertTrue("Should not exceed topNGroups", collapseTopFieldDocs.scoreDocs.length <= 10);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenAllDocsInSameGroup_thenQueueFillsCorrectly() throws IOException {
        /*
         * Tests that when ALL documents map to the same collapse group,
         * the flat queue correctly fills to capacity and evicts weaker entries.
         */

        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // Add documents where ALL documents map to the same group
        // This maximizes the pressure on the single-document queue
        for (int i = 0; i < 20; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "samegroup");
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        // Extreme case: docsPerGroupPerSubQuery = 1, all docs in same group
        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            5,  // topNGroups
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 20).toArray();
        List<Float> scores = Stream.generate(() -> random().nextFloat()).limit(20).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Before: queue not full, docs added directly
        // After queue fills to 5: subsequent docs compete via updateExistingEntry
        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());

        for (CollapseTopFieldDocs collapseTopFieldDocs : topDocs) {
            // With flat queue, totalHits counts all docs with score > 0 per sub-query
            assertEquals(20, collapseTopFieldDocs.totalHits.value());

            // Flat queue of size 5, all 20 docs are in same group "samegroup"
            // Queue holds top 5 docs globally
            assertEquals("Should have exactly 5 docs in flat queue", 5, collapseTopFieldDocs.scoreDocs.length);

            // All collapse values should be "samegroup" since all docs are in the same group
            assertEquals("Should have exactly 5 collapse values", 5, collapseTopFieldDocs.collapseValues.length);
            assertEquals("samegroup", ((BytesRef) collapseTopFieldDocs.collapseValues[0]).utf8ToString());
        }

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test sorting by score with collapse - validates HybridLeafFieldComparator wrapper
     * This is the key test case related to the bug fix in the context transfer
     */
    public void testCollapse_whenSortByScore_thenCorrectRanking() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // Add documents with known scores to verify ranking
        for (int i = 0; i < 50; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 5));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // Sort by SCORE - this triggers the HybridLeafFieldComparator wrapper
        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 50).toArray();
        // Create descending scores to verify ranking
        List<Float> scores = IntStream.range(0, 50).mapToObj(i -> 1.0f - (i * 0.01f)).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs collapseTopFieldDocs = topDocs.get(0);

        // Verify scores are in descending order (highest first)
        float previousScore = Float.MAX_VALUE;
        for (int i = 0; i < collapseTopFieldDocs.scoreDocs.length; i++) {
            float currentScore = collapseTopFieldDocs.scoreDocs[i].score;
            assertTrue("Scores should be in descending order", currentScore <= previousScore);
            previousScore = currentScore;
        }

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test sorting by field (not score) with collapse
     */
    public void testCollapse_whenSortByField_thenCorrectOrdering() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // Add documents with varying integer field values
        for (int i = 0; i < 50; i++) {
            addKeywordDoc(writer, i, "text" + i, 200 - i, "group" + (i % 5));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // Sort by integer field ascending
        Sort sort = new Sort(new SortField(INT_FIELD_NAME, SortField.Type.INT, false));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 50).toArray();
        List<Float> scores = Stream.generate(() -> random().nextFloat()).limit(50).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs collapseTopFieldDocs = topDocs.get(0);

        // Verify field values are in ascending order
        int previousValue = Integer.MIN_VALUE;
        for (int i = 0; i < collapseTopFieldDocs.scoreDocs.length; i++) {
            FieldDoc fieldDoc = (FieldDoc) collapseTopFieldDocs.scoreDocs[i];
            int currentValue = ((Number) fieldDoc.fields[0]).intValue();
            assertTrue("Field values should be in ascending order", currentValue >= previousValue);
            previousValue = currentValue;
        }

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * [_score, field] tiebreaker sort with collapse.
     *
     * <p>Sorting by {@code [_score, <field>]} (score primary, field as a tiebreaker consulted only on
     * an exact score tie) must be accepted by the collapse collector and collect without throwing.
     *
     * <p>Regression guard for the multi-key score path: the collector wraps only the SCORE sub-comparator
     * (index 0) of the {@code MultiLeafFieldComparator} in a {@code HybridLeafFieldComparator} and feeds
     * per-sub-query scores through that wrapper, so a multi-key sort never casts the composite comparator.
     */
    public void testCollapse_whenSortByScoreThenField_thenCollectsWithoutThrowing() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // 50 docs across 5 groups
        for (int i = 0; i < 50; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 5));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // [_score DESC, integerField ASC] — score primary, field as deterministic tiebreaker
        Sort sort = new Sort(SortField.FIELD_SCORE, new SortField(INT_FIELD_NAME, SortField.Type.INT));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 50).toArray();
        List<Float> scores = IntStream.range(0, 50).mapToObj(i -> 1.0f - (i * 0.01f)).toList();

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Must collect without AssertionError / ClassCastException on the multi-key comparator
        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs collapseTopFieldDocs = topDocs.get(0);
        assertEquals(numHits, collapseTopFieldDocs.scoreDocs.length);

        // Primary key is _score: results must be in descending score order
        float previousScore = Float.MAX_VALUE;
        for (int i = 0; i < collapseTopFieldDocs.scoreDocs.length; i++) {
            float currentScore = collapseTopFieldDocs.scoreDocs[i].score;
            assertTrue("Scores should be in descending order (score is the primary key)", currentScore <= previousScore);
            previousScore = currentScore;
        }

        // Each FieldDoc carries both sort values: [score, integerField]
        for (int i = 0; i < collapseTopFieldDocs.scoreDocs.length; i++) {
            FieldDoc fieldDoc = (FieldDoc) collapseTopFieldDocs.scoreDocs[i];
            assertEquals("FieldDoc should carry both sort values", 2, fieldDoc.fields.length);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * On an exact score tie, the trailing field must break the tie deterministically.
     *
     * <p>Every doc shares the same per-sub-query score, so the primary key is fully tied. The sort
     * is {@code [_score DESC, integerField ASC]}, so the collector must order the kept entries by the
     * integer field (ascending) instead of an unstable doc-id order. Each doc is its own group, so this
     * pins the tie-broken order of entries; election of a head within one group happens at the
     * coordinator and is covered in {@code CollapseDataCollectorTests}.
     */
    public void testCollapse_whenScoreTie_thenFieldBreaksTieDeterministically() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // 10 docs, each in its own group so none collapse together, with DISTINCT integerField values.
        // integerField = 200 - i, so doc 0 -> 200 (largest), doc 9 -> 191 (smallest).
        for (int i = 0; i < 10; i++) {
            addKeywordDoc(writer, i, "text" + i, 200 - i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // [_score DESC, integerField ASC] — field breaks exact score ties, ascending
        Sort sort = new Sort(SortField.FIELD_SCORE, new SortField(INT_FIELD_NAME, SortField.Type.INT, false));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 10).toArray();
        // Identical score for every doc => primary key is fully tied, tiebreak is forced onto the field
        List<Float> scores = Stream.generate(() -> 0.5f).limit(10).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);
        assertEquals(numHits, result.scoreDocs.length);

        // All scores tied => order is fully determined by integerField ASC.
        // The 5 survivors must be the 5 SMALLEST integerField values: 191, 192, 193, 194, 195.
        int previousValue = Integer.MIN_VALUE;
        for (int i = 0; i < result.scoreDocs.length; i++) {
            FieldDoc fieldDoc = (FieldDoc) result.scoreDocs[i];
            assertEquals("All scores are tied at 0.5", 0.5f, fieldDoc.score, 0.0001f);

            int currentValue = ((Number) fieldDoc.fields[1]).intValue();
            assertTrue("Tied scores must be ordered by integerField ascending", currentValue >= previousValue);
            previousValue = currentValue;
        }

        // Deterministic head: the top entry is the smallest integerField (191, from doc 9)
        FieldDoc head = (FieldDoc) result.scoreDocs[0];
        assertEquals("Head must be deterministic (smallest integerField wins the tie)", 191, ((Number) head.fields[1]).intValue());

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * With a {@code [_score, field]} sort, ranking must still use the PER-SUB-QUERY score
     * (via the hybrid-wrapped SCORE sub-comparator), not the compound sum across sub-queries.
     *
     * <p>Two sub-queries with inverted score patterns: verifying each sub-query's results are ranked
     * by that sub-query's own score confirms the SCORE child inside the multi-key comparator reads
     * the individual sub-query score.
     */
    public void testCollapse_whenSortByScoreThenFieldMultipleSubQueries_thenPerSubQueryScoresCorrect() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 40; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 8));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE, new SortField(INT_FIELD_NAME, SortField.Type.INT));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 40).toArray();

        // 2 sub-queries with distinct, non-tied score patterns per doc
        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(2);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        for (int docId : docIds) {
            // Sub-query 0: score increases with docId; Sub-query 1: score decreases with docId.
            // If ranking used the compound SUM it would be ~constant and this test could not
            // distinguish per-sub-query ordering.
            float sq0 = 0.1f + docId * 0.02f;
            float sq1 = 1.0f - docId * 0.02f;

            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = sq0;
            hybridScorer.getSubQueryScores()[1] = sq1;

            leafCollector.collect(docId);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(2, topDocs.size());

        // Each sub-query's results must be ranked by that sub-query's own score (descending),
        // proving the SCORE child reads per-sub-query score, not the compound sum.
        for (int subQuery = 0; subQuery < 2; subQuery++) {
            CollapseTopFieldDocs subQueryDocs = topDocs.get(subQuery);
            assertTrue("Sub-query " + subQuery + " should have results", subQueryDocs.scoreDocs.length > 0);

            float previousScore = Float.MAX_VALUE;
            for (int i = 0; i < subQueryDocs.scoreDocs.length; i++) {
                float currentScore = subQueryDocs.scoreDocs[i].score;
                assertTrue(
                    "Sub-query " + subQuery + " results must be in descending per-sub-query score order",
                    currentScore <= previousScore
                );
                previousScore = currentScore;
            }
        }

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test multiple sub-queries with collapse
     */
    public void testCollapse_whenMultipleSubQueries_thenEachSubQueryHasResults() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 100; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 10));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 100).toArray();

        // Create 3 sub-queries with different score patterns
        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(3);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Collect with 3 sub-queries
        for (int docId : docIds) {
            float[] subScores = new float[3];
            // Sub-query 0: high scores for even docs
            subScores[0] = (docId % 2 == 0) ? 0.9f : 0.0f;
            // Sub-query 1: high scores for odd docs
            subScores[1] = (docId % 2 == 1) ? 0.8f : 0.0f;
            // Sub-query 2: medium scores for all
            subScores[2] = 0.5f;

            hybridScorer.resetScores();
            for (int i = 0; i < 3; i++) {
                hybridScorer.getSubQueryScores()[i] = subScores[i];
            }

            leafCollector.collect(docId);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        // Should have results for all 3 sub-queries
        assertEquals(3, topDocs.size());

        // Verify each sub-query has results
        for (int i = 0; i < 3; i++) {
            CollapseTopFieldDocs subQueryDocs = topDocs.get(i);
            assertTrue("Sub-query " + i + " should have results", subQueryDocs.scoreDocs.length > 0);
            assertTrue("Sub-query " + i + " should have total hits", subQueryDocs.totalHits.value() > 0);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test empty results when no documents match
     */
    public void testCollapse_whenNoDocumentsMatch_thenEmptyResults() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 10; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        // Create scorer but don't collect any documents (all scores are 0)
        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Collect with all zero scores (no matches)
        for (int docId = 0; docId < 10; docId++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = 0.0f;  // Zero score means no match
            leafCollector.collect(docId);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs collapseTopFieldDocs = topDocs.get(0);
        assertEquals(0, collapseTopFieldDocs.totalHits.value());
        assertEquals(0, collapseTopFieldDocs.scoreDocs.length);
        assertEquals(0, collapseTopFieldDocs.collapseValues.length);

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test getTotalHits and getMaxScore methods
     */
    public void testCollapse_whenGetTotalHitsAndMaxScore_thenCorrectValues() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 50; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 5));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 50).toArray();
        List<Float> scores = IntStream.range(0, 50).mapToObj(i -> 1.0f - (i * 0.01f)).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        // Test getTotalHits
        assertEquals(50, collector.getTotalHits());

        // Test getMaxScore - should be the highest score (1.0f)
        assertEquals(1.0f, collector.getMaxScore(), 0.001f);

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test with reverse sort order (descending)
     */
    public void testCollapse_whenReverseSortOrder_thenCorrectOrdering() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 50; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 5));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // Sort by integer field descending (reverse=true)
        Sort sort = new Sort(new SortField(INT_FIELD_NAME, SortField.Type.INT, true));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        int[] docIds = IntStream.range(0, 50).toArray();
        List<Float> scores = Stream.generate(() -> random().nextFloat()).limit(50).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, docIds);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();

        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs collapseTopFieldDocs = topDocs.get(0);

        // Verify field values are in descending order
        int previousValue = Integer.MAX_VALUE;
        for (int i = 0; i < collapseTopFieldDocs.scoreDocs.length; i++) {
            FieldDoc fieldDoc = (FieldDoc) collapseTopFieldDocs.scoreDocs[i];
            int currentValue = ((Number) fieldDoc.fields[0]).intValue();
            assertTrue("Field values should be in descending order", currentValue <= previousValue);
            previousValue = currentValue;
        }

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test that when more groups than numHits exist, only the top-K groups survive in topDocs.
     */
    public void testCollapse_whenMoreGroupsThanNumHits_thenOnlyTopKGroupsSurvive() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // 20 unique groups, TOP_N_GROUPS=5, so 15 groups should be evicted
        for (int i = 0; i < 20; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        // Deterministic descending scores: group0=1.0, group1=0.95, ..., group19=0.05
        List<Float> scores = IntStream.range(0, 20).mapToObj(i -> 1.0f - (i * 0.05f)).collect(Collectors.toList());

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, IntStream.range(0, 20).toArray());

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);
        assertEquals(numHits, result.scoreDocs.length);
        assertEquals(numHits, result.collapseValues.length);

        // Verify the surviving groups are the top-5 scoring ones
        Set<String> survivingGroups = new HashSet<>();
        for (Object cv : result.collapseValues) {
            survivingGroups.add(((BytesRef) cv).utf8ToString());
        }
        for (int i = 0; i < numHits; i++) {
            assertTrue("group" + i + " should survive", survivingGroups.contains("group" + i));
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapseWithMultipleSegments_whenMoreGroupsThanNumHits_thenOnlyTopKGroupsSurvive() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, multiSegmentIndexWriterConfig());

        // Write docs in batches, flushing between to create separate segments
        for (int i = 0; i < 10; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.flush();
        writer.commit();

        for (int i = 10; i < 20; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.flush();
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);
        assertTrue("Expected multiple segments", reader.leaves().size() > 1);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        // Global score map: original doc with stored id=i gets score 1.0 - (i * 0.05)
        // We need to read each segment to find which stored IDs are in it,
        // then assign the correct score per segment-local doc.
        for (LeafReaderContext leafCtx : reader.leaves()) {
            LeafCollector leafCollector = collector.getLeafCollector(leafCtx);
            leafCollector.setScorer(hybridScorer);

            int maxDoc = leafCtx.reader().maxDoc();
            for (int segDoc = 0; segDoc < maxDoc; segDoc++) {
                // Read the stored "id" field to determine the original group index
                Document doc = leafCtx.reader().storedFields().document(segDoc);
                int originalId = doc.getField("_id").numericValue().intValue();
                float score = 1.0f - (originalId * 0.05f);

                hybridScorer.resetScores();
                hybridScorer.getSubQueryScores()[0] = score;
                leafCollector.collect(segDoc);
            }
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);
        assertEquals(numHits, result.scoreDocs.length);
        assertEquals(numHits, result.collapseValues.length);

        // Verify the surviving groups are the top-5 scoring ones
        Set<String> survivingGroups = new HashSet<>();
        for (Object cv : result.collapseValues) {
            survivingGroups.add(((BytesRef) cv).utf8ToString());
        }
        for (int i = 0; i < numHits; i++) {
            assertTrue("group" + i + " should survive", survivingGroups.contains("group" + i));
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenGroupsEvictedBeforeHitsThreshold_thenMinScoresNotPropagated() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // 10 groups, TOP_N_GROUPS=5, so evictions start after 6th group
        for (int i = 0; i < 10; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        assertEquals(0.0f, hybridScorer.getMinScores()[0], 0.0001f);

        // Ascending scores: 0.1, 0.2, 0.3, ..., 1.0
        // First 5 (0.1-0.5) fill the queue, then docs 6-10 (0.6-1.0) evict weaker entries
        for (int i = 0; i < 10; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = 0.1f + (i * 0.1f);
            leafCollector.collect(i);
        }

        // The bulk scorer must still visit every match while the hit count is exact.
        assertEquals(0.0f, hybridScorer.getMinScores()[0], 0.0f);
        assertEquals(TotalHits.Relation.EQUAL_TO, collector.topDocs().get(0).totalHits.relation());

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test that a group evicted from the live top-K can still receive new docs without NPE.
     */
    public void testCollapse_whenEvictedGroupReappears_thenNoError() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // groupA appears first with low score, then 4 other groups push it out, then groupA reappears with high score
        addKeywordDoc(writer, 0, "text0", 100, "groupA");
        addKeywordDoc(writer, 1, "text1", 101, "groupB");
        addKeywordDoc(writer, 2, "text2", 102, "groupC");
        addKeywordDoc(writer, 3, "text3", 103, "groupD");
        addKeywordDoc(writer, 4, "text4", 104, "groupE");
        addKeywordDoc(writer, 5, "text5", 105, "groupF");
        // groupA reappears
        addKeywordDoc(writer, 6, "text6", 106, "groupA");
        addKeywordDoc(writer, 7, "text7", 107, "groupA");

        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // groupA starts low, gets evicted, then comes back with higher scores
        float[] scores = new float[] { 0.1f, 0.9f, 0.8f, 0.7f, 0.6f, 0.5f, 0.95f, 0.99f };

        for (int i = 0; i < scores.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        // Should not throw NPE or any exception
        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());
        CollapseTopFieldDocs result = topDocs.get(0);
        // 6 unique groups, numHits=5, so exactly 5 groups survive
        assertEquals(numHits, result.collapseValues.length);

        // Verify groupA survived (it re-entered with 0.95 and 0.99)
        Set<String> survivingGroups = new HashSet<>();
        for (Object cv : result.collapseValues) {
            survivingGroups.add(((BytesRef) cv).utf8ToString());
        }
        assertTrue("groupA should be back in top-K after high-score re-entry", survivingGroups.contains("groupA"));

        // groupF (0.5) should have been evicted since it's the weakest among the 6 groups
        assertFalse("groupF should be evicted as the weakest group", survivingGroups.contains("groupF"));

        // Verify scores are in descending order
        float previousScore = Float.MAX_VALUE;
        for (int i = 0; i < result.scoreDocs.length; i++) {
            float currentScore = result.scoreDocs[i].score;
            assertTrue("Scores should be in descending order", currentScore <= previousScore);
            previousScore = currentScore;
        }

        // Verify the top score is from groupA's best doc (0.99)
        assertEquals(0.99f, result.scoreDocs[0].score, 0.001f);

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test that when sorting by field (not score), minScores are NOT updated on eviction.
     */
    public void testCollapse_whenSortByFieldAndGroupsEvicted_thenMinScoresNotUpdated() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // 10 groups, TOP_N_GROUPS=5, so evictions happen
        for (int i = 0; i < 10; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // Sort by INT field, NOT score
        Sort sort = new Sort(new SortField(INT_FIELD_NAME, SortField.Type.INT, false));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        List<Float> scores = IntStream.range(0, 10).mapToObj(i -> 1.0f - (i * 0.1f)).collect(Collectors.toList());
        collectDocsAndScores(hybridScorer, scores, leafCollector, 0, IntStream.range(0, 10).toArray());

        // minScores should remain 0 since we're not sorting by score
        assertEquals(0.0f, hybridScorer.getMinScores()[0], 0.0001f);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());
        assertEquals(numHits, topDocs.get(0).scoreDocs.length);

        reader.close();
        writer.close();
        directory.close();
    }

    /**
     * Test that docs with scores below the minScore threshold are skipped during collection.
     */
    public void testCollapse_whenScoreBelowThreshold_thenDocSkipped() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // 10 unique groups
        for (int i = 0; i < 10; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // First 5: high scores that fill the queue and cause evictions
        // Last 5: very low scores that should be below the evicted threshold
        float[] scores = new float[] { 0.9f, 0.8f, 0.7f, 0.6f, 0.5f, 0.4f, 0.01f, 0.01f, 0.01f, 0.01f };

        for (int i = 0; i < 10; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);
        assertEquals(numHits, result.scoreDocs.length);

        // All surviving docs should have scores above the threshold
        for (int i = 0; i < result.scoreDocs.length; i++) {
            assertTrue("Surviving doc score should be above threshold", result.scoreDocs[i].score > 0.1f);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenScoreBelowThreshold_thenDocStillCountedInTotalHits() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 10; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(numHits)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Ascending first, so each new doc evicts the queue bottom and raises
        // minScoreThresholds; the trailing 0.01f docs then fall below it.
        float[] scores = new float[] { 0.1f, 0.2f, 0.3f, 0.4f, 0.5f, 0.6f, 0.7f, 0.01f, 0.01f, 0.01f };

        for (int i = 0; i < scores.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);

        // Non-competitive docs are skipped before the queue insert, but they still matched,
        // so they must be counted. Counting below the competitiveness check undercounts.
        assertEquals(scores.length, result.totalHits.value());

        assertEquals(numHits, result.scoreDocs.length);
        for (int i = 0; i < result.scoreDocs.length; i++) {
            assertTrue("Surviving doc score should be above threshold", result.scoreDocs[i].score > 0.01f);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenSortByScoreAscending_thenMinScoresNotPropagatedToScorer() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 4; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(new SortField(null, SortField.Type.SCORE, true));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            2,
            new HitsThresholdChecker(2)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // These scores force evictions, which is what raises the threshold
        float[] scores = new float[] { 10.0f, 9.0f, 1.0f, 0.5f };
        for (int i = 0; i < scores.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        // HybridBulkScorer prunes on this shared array before the collector sees a window, so under
        // ascending sort it must stay unset an evicted (highest) score would drop the low scores
        // that ascending keeps. Not observable through topDocs() in a single window.
        assertEquals(0.0f, hybridScorer.getMinScores()[0], 0.0f);

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenSortByScoreDescending_thenMinScoresPropagatedToScorer() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 4; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            2,
            new HitsThresholdChecker(2)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Ascending input under descending sort: each doc beats the bottom and evicts it
        float[] scores = new float[] { 0.5f, 1.0f, 9.0f, 10.0f };
        for (int i = 0; i < scores.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        // Propagation is still wanted for descending sort
        assertTrue("minScores should be raised for descending sort", hybridScorer.getMinScores()[0] > 0.0f);
        CollapseTopFieldDocs result = collector.topDocs().get(0);
        assertEquals(4, collector.getTotalHits());
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, result.totalHits.relation());
        assertEquals(3, result.scoreDocs[0].doc);
        assertEquals(2, result.scoreDocs[1].doc);

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenSortByScoreDescendingThenField_thenMinScoresNotPropagatedToScorer() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 4; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // [_score desc, integerField asc]: ties on _score are competitive because the field can win them
        Sort sort = new Sort(SortField.FIELD_SCORE, new SortField(INT_FIELD_NAME, SortField.Type.INT));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            2,
            new HitsThresholdChecker(2)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Same eviction-forcing input as the single-key descending test above
        float[] scores = new float[] { 0.5f, 1.0f, 9.0f, 10.0f };
        for (int i = 0; i < scores.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        // HybridBulkScorer keeps only score > minScore, so propagating the evicted score would drop docs in
        // later windows that tie it but win on the field. Not observable through topDocs() in a single window.
        assertEquals(0.0f, hybridScorer.getMinScores()[0], 0.0f);

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenEvictionSpansBulkScorerWindows_thenHitCountRemainsExact() throws IOException {
        final int docCount = 4100;
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig())) {
            for (int i = 0; i < docCount; i++) {
                addKeywordDoc(writer, i, "text", i, "group" + i);
            }
            writer.forceMerge(1);
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                assertEquals(1, reader.leaves().size());
                // The sixth group evicts a score-1 hit. The last four hits tie that score in the next 4096-doc window.
                BooleanQuery query = new BooleanQuery.Builder().add(new MatchAllDocsQuery(), BooleanClause.Occur.MUST)
                    .add(NumericDocValuesField.newSlowExactQuery(INT_FIELD_NAME, numHits), BooleanClause.Occur.SHOULD)
                    .build();
                HybridQuery hybridQuery = new HybridQuery(List.of(query), HybridQueryContext.builder().paginationDepth(numHits).build());
                HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
                    COLLAPSE_FIELD_NAME,
                    new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME),
                    new Sort(SortField.FIELD_SCORE),
                    numHits,
                    new HitsThresholdChecker(docCount + 1)
                );
                new IndexSearcher(reader).search(hybridQuery, collector);

                CollapseTopFieldDocs result = collector.topDocs().getFirst();
                assertEquals(numHits, result.scoreDocs.length);
                assertEquals(docCount, result.totalHits.value());
                assertEquals(TotalHits.Relation.EQUAL_TO, result.totalHits.relation());
            }
        }
    }

    public void testCollapse_whenScoreTiedAcrossBulkScorerWindowsAndSortByScoreThenField_thenTopNByTiebreaker() throws IOException {
        // Drives a real HybridQuery through HybridBulkScorer, which scores in 4096-doc windows and keeps only
        // score > minScores[subQuery]. Every doc ties at score 1.0 (MatchAllDocsQuery), so the [_score desc,
        // integerField asc] order is decided by the field alone. integerField = docCount - i, so the winners are
        // the LAST docs, all in the second window. If the collector fed the evicted (tied) score back as the
        // min-competitive score, the second window would be dropped entirely and the survivors would come from the
        // end of the first window instead.
        final int docCount = 5000;
        final int topNGroups = 5;

        Directory directory = newDirectory();
        // forceMerge keeps insertion order, so the winners stay in the second window
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());
        for (int i = 0; i < docCount; i++) {
            addKeywordDoc(writer, i, "text" + i, docCount - i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);
        assertEquals("fixture must be a single segment spanning multiple windows", 1, reader.leaves().size());

        Sort sort = new Sort(SortField.FIELD_SCORE, new SortField(INT_FIELD_NAME, SortField.Type.INT));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            topNGroups,
            new HitsThresholdChecker(topNGroups)
        );

        IndexSearcher searcher = new IndexSearcher(reader);
        HybridQuery hybridQuery = new HybridQuery(
            List.of(new MatchAllDocsQuery()),
            HybridQueryContext.builder().paginationDepth(topNGroups).build()
        );
        Weight weight = hybridQuery.createWeight(searcher, ScoreMode.COMPLETE, 1.0f);
        collector.setWeight(weight);

        LeafReaderContext context = reader.leaves().getFirst();
        BulkScorer bulkScorer = weight.scorerSupplier(context).bulkScorer();
        assertTrue("expected the hybrid bulk scorer", bulkScorer instanceof HybridBulkScorer);
        bulkScorer.score(collector.getLeafCollector(context), null, 0, DocIdSetIterator.NO_MORE_DOCS);

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());
        CollapseTopFieldDocs result = topDocs.get(0);
        assertEquals(topNGroups, result.scoreDocs.length);

        // Smallest integerField values are 1..5 (docs 4999..4995), all in the second window
        Set<Integer> survivors = new HashSet<>();
        for (int i = 0; i < result.scoreDocs.length; i++) {
            FieldDoc fieldDoc = (FieldDoc) result.scoreDocs[i];
            assertEquals("all docs tie on _score", 1.0f, fieldDoc.score, 0.0f);
            survivors.add(((Number) fieldDoc.fields[1]).intValue());
        }
        assertEquals(Set.of(1, 2, 3, 4, 5), survivors);

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenSortByScoreAscendingAboveWindowSize_thenLowestGroupsSurviveAndTotalHitsExact() throws IOException {
        // More than HybridBulkScorer.WINDOW_SIZE (4096) matching docs. Note this drives the
        // collector directly, so it does not exercise HybridBulkScorer's per-window pruning --
        // it pins that the collector keeps the lowest scores and counts exactly at scale.
        final int docCount = 5000;
        final int topNGroups = 10;

        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());
        for (int i = 0; i < docCount; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(new SortField(null, SortField.Type.SCORE, true));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            topNGroups,
            new HitsThresholdChecker(Integer.MAX_VALUE)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);
        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // Descending scores on the way in, so the lowest ones arrive last -- they are the winners
        // under ascending sort and must not be pruned by a stale threshold.
        for (int i = 0; i < docCount; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = (float) (docCount - i);
            leafCollector.collect(i);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);
        assertEquals(docCount, result.totalHits.value());
        assertEquals(topNGroups, result.scoreDocs.length);

        // The lowest topNGroups scores are 1.0 .. 10.0
        Set<Float> survivors = new HashSet<>();
        for (int i = 0; i < result.scoreDocs.length; i++) {
            survivors.add(result.scoreDocs[i].score);
        }
        Set<Float> expected = new HashSet<>();
        for (int i = 1; i <= topNGroups; i++) {
            expected.add((float) i);
        }
        assertEquals(expected, survivors);

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenSortByScoreAscendingWithMultipleSubQueries_thenEachLegKeepsLowestScores() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());
        for (int i = 0; i < 6; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(new SortField(null, SortField.Type.SCORE, true));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            2,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        // The descending gate is per sub-query, so cover more than one leg
        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(2);
        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        float[] legOne = new float[] { 10.0f, 9.0f, 1.0f, 0.5f, 8.0f, 7.0f };
        float[] legTwo = new float[] { 20.0f, 19.0f, 3.0f, 2.0f, 18.0f, 17.0f };
        for (int i = 0; i < legOne.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = legOne[i];
            hybridScorer.getSubQueryScores()[1] = legTwo[i];
            leafCollector.collect(i);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(2, topDocs.size());

        // Nothing is propagated to the scorer under ascending, for either leg
        assertEquals(0.0f, hybridScorer.getMinScores()[0], 0.0f);
        assertEquals(0.0f, hybridScorer.getMinScores()[1], 0.0f);

        Set<Float> legOneSurvivors = new HashSet<>();
        for (int i = 0; i < topDocs.get(0).scoreDocs.length; i++) {
            legOneSurvivors.add(topDocs.get(0).scoreDocs[i].score);
        }
        assertEquals(Set.of(0.5f, 1.0f), legOneSurvivors);

        Set<Float> legTwoSurvivors = new HashSet<>();
        for (int i = 0; i < topDocs.get(1).scoreDocs.length; i++) {
            legTwoSurvivors.add(topDocs.get(1).scoreDocs[i].score);
        }
        assertEquals(Set.of(2.0f, 3.0f), legTwoSurvivors);

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenSortByScoreAscending_thenLowestScoresWin() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 4; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        // ascending score sort: the two LOWEST scores should survive
        Sort sort = new Sort(new SortField(null, SortField.Type.SCORE, true));
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            2,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        float[] scores = new float[] { 10.0f, 9.0f, 1.0f, 0.5f };
        for (int i = 0; i < scores.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);
        Set<Float> survivors = new HashSet<>();
        for (int i = 0; i < result.scoreDocs.length; i++) {
            survivors.add(result.scoreDocs[i].score);
        }
        assertEquals(Set.of(0.5f, 1.0f), survivors);

        reader.close();
        writer.close();
        directory.close();
    }

    public void testCollapse_whenNegativeScore_thenNotCountedAndNotQueued() throws IOException {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        for (int i = 0; i < 5; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + i);
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        HybridSubQueryScorer hybridScorer = new HybridSubQueryScorer(1);

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);
        leafCollector.setScorer(hybridScorer);

        // A negative score is treated as no-match under the `score <= 0` guard, so it is neither
        // counted nor queued.
        float[] scores = new float[] { 0.5f, 0.4f, 0.3f, 0.2f, -1.0f };

        for (int i = 0; i < scores.length; i++) {
            hybridScorer.resetScores();
            hybridScorer.getSubQueryScores()[0] = scores[i];
            leafCollector.collect(i);
        }

        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertEquals(1, topDocs.size());

        CollapseTopFieldDocs result = topDocs.get(0);

        // A non-positive score is not a match, so it is neither counted nor queued. This matches
        // HybridTopScoreDocCollector and HybridCollapsingTopGroupsCollector.
        assertEquals(scores.length - 1, result.totalHits.value());

        assertEquals(scores.length - 1, result.scoreDocs.length);
        for (int i = 0; i < result.scoreDocs.length; i++) {
            assertTrue("Queued doc score should be positive", result.scoreDocs[i].score > 0.0f);
        }

        reader.close();
        writer.close();
        directory.close();
    }

    private void addNumericDoc(IndexWriter writer, int id, String textValue, int intValue, long collapseValue) throws IOException {
        Document doc = new Document();
        // ID field
        doc.add(new NumericDocValuesField("_id", id));
        doc.add(new StoredField("_id", id));

        // Text field
        doc.add(new TextField(TEXT_FIELD_NAME, textValue, Field.Store.YES));

        // Integer field - both stored and doc values for sorting
        doc.add(new StoredField(INT_FIELD_NAME, intValue));
        doc.add(new NumericDocValuesField(INT_FIELD_NAME, intValue));

        // Numeric collapse field
        doc.add(new StoredField(COLLAPSE_FIELD_NAME, collapseValue));
        doc.add(new NumericDocValuesField(COLLAPSE_FIELD_NAME, collapseValue));

        writer.addDocument(doc);
    }

    private void addKeywordDoc(IndexWriter writer, int id, String textValue, int intValue, String collapseValue) throws IOException {
        Document doc = new Document();
        // ID field
        doc.add(new NumericDocValuesField("_id", id));
        doc.add(new StoredField("_id", id));

        // Text field
        doc.add(new TextField(TEXT_FIELD_NAME, textValue, Field.Store.YES));

        // Integer field - both stored and doc values for sorting
        doc.add(new StoredField(INT_FIELD_NAME, intValue));
        doc.add(new NumericDocValuesField(INT_FIELD_NAME, intValue));

        // Collapse field
        doc.add(new TextField(COLLAPSE_FIELD_NAME, collapseValue, Field.Store.YES));
        doc.add(new SortedDocValuesField(COLLAPSE_FIELD_NAME, new BytesRef(collapseValue)));

        writer.addDocument(doc);
    }

    @SneakyThrows
    public void testKeywordCollapse_whenProfilerMode_thenResultsNotEmpty() {
        Directory directory = newDirectory();
        IndexWriter writer = new IndexWriter(directory, orderPreservingIndexWriterConfig());

        // setup: index 20 documents across 4 groups
        for (int i = 0; i < 20; i++) {
            addKeywordDoc(writer, i, "text" + i, 100 + i, "group" + (i % 4));
        }
        writer.forceMerge(1);
        writer.commit();

        DirectoryReader reader = DirectoryReader.open(writer);

        Sort sort = new Sort(SortField.FIELD_SCORE);
        KeywordFieldMapper.KeywordFieldType fieldType = new KeywordFieldMapper.KeywordFieldType(COLLAPSE_FIELD_NAME);

        HybridCollapsingTopDocsCollector<?> collector = HybridCollapsingTopDocsCollector.createKeyword(
            COLLAPSE_FIELD_NAME,
            fieldType,
            sort,
            numHits,
            new HitsThresholdChecker(TOTAL_HITS_UP_TO)
        );

        Weight weight = mock(Weight.class);
        collector.setWeight(weight);

        // setup: profiler mode, where the leaf collector is handed a HybridQueryScorer instead of a
        // HybridSubQueryScorer and reads the per sub-query scores off it on every collect() call
        int[] docIds = IntStream.range(0, 20).toArray();
        float[] subQueryScores = new float[20];
        for (int doc = 0; doc < 20; doc++) {
            subQueryScores[doc] = 1.0f + doc * 0.05f;
        }
        HybridQueryScorer hybridQueryScorer = new HybridQueryScorer(
            java.util.Arrays.asList(scorer(docIds, subQueryScores, mock(Weight.class)))
        );

        LeafReaderContext context = reader.leaves().getFirst();
        LeafCollector leafCollector = collector.getLeafCollector(context);

        leafCollector.setScorer(hybridQueryScorer);

        // execute: collect docs while iterating the hybrid scorer, the way the default bulk scorer does
        DocIdSetIterator iterator = hybridQueryScorer.iterator();
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            leafCollector.collect(doc);
        }

        // verify: results should not be empty
        List<CollapseTopFieldDocs> topDocs = collector.topDocs();
        assertNotNull(topDocs);
        assertEquals(1, topDocs.size());
        assertTrue("profiler mode should produce non-empty results", topDocs.get(0).scoreDocs.length > 0);
        assertTrue("totalHits should be > 0", topDocs.get(0).totalHits.value() > 0);

        writer.close();
        reader.close();
        directory.close();
    }

}
