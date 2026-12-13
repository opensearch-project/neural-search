/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.codec;

import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.opensearch.neuralsearch.sparse.AbstractSparseTestBase;
import org.opensearch.neuralsearch.sparse.accessor.SparseVectorReader;
import org.opensearch.neuralsearch.sparse.cache.CacheGatedForwardIndexReader;
import org.opensearch.neuralsearch.sparse.data.SparseVector;
import org.opensearch.neuralsearch.sparse.quantization.ByteQuantizationUtil;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Reads through {@link SparseBinaryDocValuesPassThrough} against a real Lucene90 doc values segment whose sparse field
 * is missing on some documents, so the values sit behind an {@code IndexedDISI} (the layout of a nested field, where
 * parent documents carry no vector). SEISMIC reads such a segment in cluster order, not doc id order, so successive
 * reads can go backward. Vectors have one to three tokens, so values differ in length and Lucene90 locates them through
 * its {@code DirectMonotonicReader} addresses, as it does for real sparse vectors.
 */
public class SparseBinaryDocValuesPassThroughRandomAccessTests extends AbstractSparseTestBase {

    private static final String FIELD = "sparse_field";

    /** Fewer than 4096 docs with a value per 65536-doc block: IndexedDISI encodes the block as SPARSE. */
    private static final int SPARSE_BLOCK_MAX_DOC = 64;
    /** More than 4095 docs with a value, but not all of them: IndexedDISI encodes the block as DENSE. */
    private static final int DENSE_BLOCK_MAX_DOC = 10_000;

    public void testRead_whenDocIdsGoBackwardInSparseBlock_thenReturnsEachDocsOwnVector() throws IOException {
        try (Directory directory = buildIndex(SPARSE_BLOCK_MAX_DOC); DirectoryReader reader = DirectoryReader.open(directory)) {
            LeafReader leafReader = singleLeaf(reader);
            AtomicInteger reopenCount = new AtomicInteger();
            SparseBinaryDocValuesPassThrough passThrough = passThrough(leafReader, reopenCount);

            for (int docId : new int[] { 40, 6, 22, 22, 3, 2, 63, 0 }) {
                assertVectorOf(leafReader, docId, passThrough.read(docId));
            }
            // 40 -> 6, 22 -> 3, 3 -> 2 and 63 -> 0 go backward; repeating 22 and moving forward reuse the iterator
            assertEquals(4, reopenCount.get());
        }
    }

    public void testRead_whenDocIdsGoBackwardInDenseBlock_thenReturnsEachDocsOwnVector() throws IOException {
        try (Directory directory = buildIndex(DENSE_BLOCK_MAX_DOC); DirectoryReader reader = DirectoryReader.open(directory)) {
            LeafReader leafReader = singleLeaf(reader);
            AtomicInteger reopenCount = new AtomicInteger();
            SparseBinaryDocValuesPassThrough passThrough = passThrough(leafReader, reopenCount);

            for (int docId : new int[] { 9000, 10, 5000, 4, 4, 9999, 9998, 0 }) {
                assertVectorOf(leafReader, docId, passThrough.read(docId));
            }
            // 9000 -> 10, 5000 -> 4, 9999 -> 9998 and 9998 -> 0 go backward
            assertEquals(4, reopenCount.get());
        }
    }

    public void testRead_whenForwardIndexCacheIsColdAndDocIdsGoBackward_thenCachesEachDocsOwnVector() throws IOException {
        for (int maxDoc : new int[] { SPARSE_BLOCK_MAX_DOC, DENSE_BLOCK_MAX_DOC }) {
            try (Directory directory = buildIndex(maxDoc); DirectoryReader reader = DirectoryReader.open(directory)) {
                LeafReader leafReader = singleLeaf(reader);
                Map<Integer, SparseVector> cache = new HashMap<>();
                SparseVectorReader cacheGatedReader = new CacheGatedForwardIndexReader(
                    cache::get,
                    cache::put,
                    passThrough(leafReader, new AtomicInteger())
                );

                int[] docIds = { maxDoc - 2, maxDoc / 2, 10, maxDoc - 4, 2 };
                for (int docId : docIds) {
                    assertVectorOf(leafReader, docId, cacheGatedReader.read(docId));
                }
                assertEquals(docIds.length, cache.size());
                for (Map.Entry<Integer, SparseVector> cached : cache.entrySet()) {
                    assertVectorOf(leafReader, cached.getKey(), cached.getValue());
                }
            }
        }
    }

    public void testRead_whenIteratingForwardAndReadingTheCurrentDoc_thenNeverReopens() throws IOException {
        // The forward-index warm-up pattern: nextDoc() on the doc values, then read() of the doc it landed on.
        for (int maxDoc : new int[] { SPARSE_BLOCK_MAX_DOC, DENSE_BLOCK_MAX_DOC }) {
            try (Directory directory = buildIndex(maxDoc); DirectoryReader reader = DirectoryReader.open(directory)) {
                LeafReader leafReader = singleLeaf(reader);
                AtomicInteger reopenCount = new AtomicInteger();
                SparseBinaryDocValuesPassThrough passThrough = passThrough(leafReader, reopenCount);

                int docsRead = 0;
                for (int docId = passThrough.nextDoc(); docId != DocIdSetIterator.NO_MORE_DOCS; docId = passThrough.nextDoc()) {
                    assertVectorOf(leafReader, docId, passThrough.read(docId));
                    docsRead++;
                }
                assertEquals(maxDoc / 2, docsRead);
                assertEquals(0, reopenCount.get());
            }
        }
    }

    // A doc has a vector only when its id is even; parents of a nested field look the same to doc values.
    private static boolean hasVector(int docId) {
        return docId % 2 == 0;
    }

    // 1 + docId % 3 tokens starting at the doc id, so a vector read for the wrong document can never compare equal.
    private static Map<Integer, Float> vectorOf(int docId) {
        Map<Integer, Float> vector = new LinkedHashMap<>();
        for (int i = 0; i <= docId % 3; i++) {
            vector.put(docId + i, i + 1.0f);
        }
        return vector;
    }

    private static Directory buildIndex(int maxDoc) throws IOException {
        Directory directory = new ByteBuffersDirectory();
        IndexWriterConfig config = new IndexWriterConfig().setCodec(TestUtil.alwaysDocValuesFormat(new Lucene90DocValuesFormat()))
            .setMergePolicy(NoMergePolicy.INSTANCE)
            .setRAMBufferSizeMB(256);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int docId = 0; docId < maxDoc; docId++) {
                Document document = new Document();
                document.add(new NumericDocValuesField("id", docId));
                if (hasVector(docId)) {
                    document.add(new BinaryDocValuesField(FIELD, encode(vectorOf(docId))));
                }
                writer.addDocument(document);
            }
        }
        return directory;
    }

    // Same layout BinaryVectorUtils#readToMap decodes: (int token, float weight) pairs.
    private static BytesRef encode(Map<Integer, Float> vector) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            for (Map.Entry<Integer, Float> entry : vector.entrySet()) {
                out.writeInt(entry.getKey());
                out.writeFloat(entry.getValue());
            }
        }
        return new BytesRef(bytes.toByteArray());
    }

    private static LeafReader singleLeaf(DirectoryReader reader) {
        assertEquals(1, reader.leaves().size());
        return reader.leaves().get(0).reader();
    }

    private static SparseBinaryDocValuesPassThrough passThrough(LeafReader leafReader, AtomicInteger reopenCount) throws IOException {
        FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo(FIELD);
        return new SparseBinaryDocValuesPassThrough(leafReader.getBinaryDocValues(FIELD), () -> {
            reopenCount.incrementAndGet();
            return leafReader.getBinaryDocValues(FIELD);
        }, ((SegmentReader) leafReader).getSegmentInfo().info, fieldInfo);
    }

    private static void assertVectorOf(LeafReader leafReader, int docId, SparseVector actual) {
        if (!hasVector(docId)) {
            assertNull("doc " + docId + " has no vector", actual);
            return;
        }
        FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo(FIELD);
        SparseVector expected = new SparseVector(vectorOf(docId), ByteQuantizationUtil.getByteQuantizerIngest(fieldInfo));
        assertNotNull("doc " + docId + " has a vector", actual);
        assertEquals("tokens read for doc " + docId, tokensOf(expected), tokensOf(actual));
        assertEquals("vector read for doc " + docId, expected, actual);
    }

    private static List<Integer> tokensOf(SparseVector vector) {
        List<Integer> tokens = new ArrayList<>();
        var iterator = vector.iterator();
        while (iterator.hasNext()) {
            tokens.add(iterator.next().getToken());
        }
        return tokens;
    }
}
