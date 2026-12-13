/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.query;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterBinaryDocValues;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.opensearch.common.lucene.Lucene;
import org.opensearch.neuralsearch.sparse.AbstractSparseTestBase;
import org.opensearch.neuralsearch.sparse.TestsPrepareUtils;
import org.opensearch.neuralsearch.sparse.accessor.SparseVectorReader;
import org.opensearch.neuralsearch.sparse.cache.CacheableSparseVectorWriter;
import org.opensearch.neuralsearch.sparse.cache.ForwardIndexCache;
import org.opensearch.neuralsearch.sparse.cache.ForwardIndexCacheItem;
import org.opensearch.neuralsearch.sparse.codec.SparseBinaryDocValuesPassThrough;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Seismic scoring through the reader OpenSearch core hands to a search: {@link ContextIndexSearcher} wraps every
 * leaf in {@code ExitableDirectoryReader.ExitableLeafReader}, which (since OpenSearch core #23852) wraps binary doc
 * values in its own query-cancellation iterator whenever cancellation is enabled, as it is for every default search.
 * The segment is written with the plugin's sparse codec, so the innermost doc values are the real
 * {@link SparseBinaryDocValuesPassThrough}. A leaf whose doc values another layer replaces, as the security plugin's
 * field masking does, must not be scored from the vectors underneath that layer.
 */
public class SparseQueryWeightQueryCancellationTests extends AbstractSparseTestBase {

    private static final String FIELD_NAME = "sparse_field";
    private static final int DOC_COUNT = 5;
    private static final String EXITABLE_LEAF_READER = "org.opensearch.search.internal.ExitableDirectoryReader$ExitableLeafReader";

    public void testExactMatchScorer_whenLeafIsWrappedForQueryCancellation_thenScoresLikeUnwrappedLeaf() throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            TestsPrepareUtils.writeSparseCodecSegment(directory, FIELD_NAME, DOC_COUNT);
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                ContextIndexSearcher searcher = new ContextIndexSearcher(
                    reader,
                    IndexSearcher.getDefaultSimilarity(),
                    IndexSearcher.getDefaultQueryCache(),
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    true,
                    null,
                    mock(SearchContext.class)
                );
                // What QueryPhase registers for every search while search.low_level_cancellation is true (the default).
                searcher.addQueryCancellation(() -> {});

                assertEquals(1, reader.leaves().size());
                LeafReaderContext unwrappedLeaf = reader.leaves().get(0);
                LeafReaderContext searchLeaf = searcher.getIndexReader().leaves().get(0);

                // Preconditions: without them this test could pass against a core that does not wrap doc values.
                assertEquals(EXITABLE_LEAF_READER, searchLeaf.reader().getClass().getName());
                BinaryDocValues outerDocValues = searchLeaf.reader().getBinaryDocValues(FIELD_NAME);
                assertNotNull(outerDocValues);
                assertFalse(
                    "core is expected to wrap the codec's doc values for query cancellation, got " + outerDocValues.getClass().getName(),
                    outerDocValues instanceof SparseBinaryDocValuesPassThrough
                );
                assertTrue(unwrappedLeaf.reader().getBinaryDocValues(FIELD_NAME) instanceof SparseBinaryDocValuesPassThrough);

                FixedBitSet allDocs = new FixedBitSet(DOC_COUNT);
                allDocs.set(0, DOC_COUNT);
                Map<Object, BitSet> filterResults = new HashMap<>();
                filterResults.put(unwrappedLeaf.id(), allDocs);
                filterResults.put(searchLeaf.id(), allDocs);
                SparseVectorQuery query = SparseVectorQuery.builder()
                    .queryVector(createVector(1, 100))
                    .queryContext(new SparseQueryContext(List.of("1"), 1.0f, 10))
                    .fieldName(FIELD_NAME)
                    .fallbackQuery(new MatchAllDocsQuery())
                    .filterResults(filterResults)
                    .build();
                SparseQueryWeight weight = new SparseQueryWeight(
                    query,
                    searcher,
                    ScoreMode.COMPLETE,
                    1.0f,
                    emptyForwardIndexCache(mock(CacheableSparseVectorWriter.class))
                );

                float[] expectedScores = scoreAllDocs(weight, query, unwrappedLeaf);
                float[] actualScores = scoreAllDocs(weight, query, searchLeaf);
                for (int doc = 0; doc < DOC_COUNT; doc++) {
                    assertTrue("doc " + doc + " must score above zero, got " + expectedScores[doc], expectedScores[doc] > 0);
                }
                assertArrayEquals(expectedScores, actualScores, 0.0f);
            }
        }
    }

    public void testExactMatchScorer_whenMaskingLayerIsWrappedForQueryCancellation_thenReadsNoVectors() throws IOException {
        assertMaskedLeafReadsNoVectors(true);
    }

    public void testExactMatchScorer_whenLeafIsMasked_thenReadsNoVectors() throws IOException {
        assertMaskedLeafReadsNoVectors(false);
    }

    /**
     * Scores through a leaf whose doc values a non-core layer replaces, optionally under core's query-cancellation
     * reader, as a search on a field-masked field sees it. Every document must score 0 and no vector may reach the
     * forward index cache, which all callers share.
     */
    private void assertMaskedLeafReadsNoVectors(boolean wrapForQueryCancellation) throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            TestsPrepareUtils.writeSparseCodecSegment(directory, FIELD_NAME, DOC_COUNT);
            try (DirectoryReader reader = new MaskingDirectoryReader(DirectoryReader.open(directory))) {
                ContextIndexSearcher searcher = new ContextIndexSearcher(
                    reader,
                    IndexSearcher.getDefaultSimilarity(),
                    IndexSearcher.getDefaultQueryCache(),
                    IndexSearcher.getDefaultQueryCachingPolicy(),
                    wrapForQueryCancellation,
                    null,
                    mock(SearchContext.class)
                );
                if (wrapForQueryCancellation) {
                    searcher.addQueryCancellation(() -> {});
                }

                assertEquals(1, reader.leaves().size());
                LeafReaderContext searchLeaf = searcher.getIndexReader().leaves().get(0);
                // Preconditions: the leaf is layered as intended and the vectors are there underneath the mask.
                if (wrapForQueryCancellation) {
                    assertEquals(EXITABLE_LEAF_READER, searchLeaf.reader().getClass().getName());
                    assertTrue(((FilterLeafReader) searchLeaf.reader()).getDelegate() instanceof MaskingLeafReader);
                } else {
                    assertTrue(searchLeaf.reader() instanceof MaskingLeafReader);
                }
                assertTrue(
                    FilterLeafReader.unwrap(searchLeaf.reader()).getBinaryDocValues(FIELD_NAME) instanceof SparseBinaryDocValuesPassThrough
                );

                FixedBitSet allDocs = new FixedBitSet(DOC_COUNT);
                allDocs.set(0, DOC_COUNT);
                SparseVectorQuery query = SparseVectorQuery.builder()
                    .queryVector(createVector(1, 100))
                    .queryContext(new SparseQueryContext(List.of("1"), 1.0f, 10))
                    .fieldName(FIELD_NAME)
                    .fallbackQuery(new MatchAllDocsQuery())
                    .filterResults(Map.of(searchLeaf.id(), allDocs))
                    .build();
                CacheableSparseVectorWriter cacheWriter = mock(CacheableSparseVectorWriter.class);
                SparseQueryWeight weight = new SparseQueryWeight(
                    query,
                    searcher,
                    ScoreMode.COMPLETE,
                    1.0f,
                    emptyForwardIndexCache(cacheWriter)
                );

                assertArrayEquals(new float[DOC_COUNT], scoreAllDocs(weight, query, searchLeaf), 0.0f);
                verifyNoInteractions(cacheWriter);
            }
        }
    }

    private static float[] scoreAllDocs(SparseQueryWeight weight, SparseVectorQuery query, LeafReaderContext leaf) throws IOException {
        Scorer scorer = weight.selectScorer(query, leaf, Lucene.segmentReader(leaf.reader()).getSegmentInfo().info);
        assertTrue(scorer instanceof ExactMatchScorer);
        float[] scores = new float[DOC_COUNT];
        DocIdSetIterator iterator = scorer.iterator();
        int matched = 0;
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            scores[doc] = scorer.score();
            matched++;
        }
        assertEquals(DOC_COUNT, matched);
        return scores;
    }

    /**
     * A forward index cache that never holds a vector, so every read goes through to the segment's doc values.
     */
    private static ForwardIndexCache emptyForwardIndexCache(CacheableSparseVectorWriter cacheWriter) {
        ForwardIndexCacheItem cacheItem = mock(ForwardIndexCacheItem.class);
        when(cacheItem.getReader()).thenReturn(SparseVectorReader.NOOP_READER);
        when(cacheItem.getWriter()).thenReturn(cacheWriter);
        ForwardIndexCache cache = mock(ForwardIndexCache.class);
        when(cache.getOrCreate(any(), anyInt())).thenReturn(cacheItem);
        return cache;
    }

    /**
     * Replaces the bytes of every binary doc values field, as the security plugin's field masking does. It is not
     * core's reader, so the weight must not read the forward index past it.
     */
    private static class MaskingLeafReader extends FilterLeafReader {
        MaskingLeafReader(LeafReader in) {
            super(in);
        }

        @Override
        public BinaryDocValues getBinaryDocValues(String field) throws IOException {
            BinaryDocValues docValues = super.getBinaryDocValues(field);
            if (docValues == null) {
                return null;
            }
            return new FilterBinaryDocValues(docValues) {
                @Override
                public BytesRef binaryValue() {
                    return new BytesRef("masked");
                }
            };
        }

        @Override
        public CacheHelper getCoreCacheHelper() {
            return null;
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return null;
        }
    }

    private static class MaskingDirectoryReader extends FilterDirectoryReader {
        MaskingDirectoryReader(DirectoryReader in) throws IOException {
            super(in, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader reader) {
                    return new MaskingLeafReader(reader);
                }
            });
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new MaskingDirectoryReader(in);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return null;
        }
    }
}
