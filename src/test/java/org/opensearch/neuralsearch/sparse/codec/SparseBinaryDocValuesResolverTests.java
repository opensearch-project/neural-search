/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.codec;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterBinaryDocValues;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.opensearch.common.util.io.IOUtils;
import org.junit.After;
import org.junit.Before;
import org.opensearch.neuralsearch.sparse.AbstractSparseTestBase;
import org.opensearch.neuralsearch.sparse.TestsPrepareUtils;
import org.opensearch.neuralsearch.sparse.data.SparseVector;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.test.MockLogAppender;

import java.io.IOException;
import java.util.function.UnaryOperator;

import static org.mockito.Mockito.mock;
import static org.opensearch.neuralsearch.sparse.codec.SparseBinaryDocValuesResolver.QUERY_CANCELLATION_DOC_VALUES_CLASS_NAME;
import static org.opensearch.neuralsearch.sparse.codec.SparseBinaryDocValuesResolver.QUERY_CANCELLATION_LEAF_READER_CLASS_NAME;

public class SparseBinaryDocValuesResolverTests extends AbstractSparseTestBase {

    private static final String FIELD_NAME = "sparse_field";
    private static final int DOC_COUNT = 3;

    private Directory directory;
    private DirectoryReader reader;

    @Before
    public void openSparseCodecSegment() throws IOException {
        // The WARN is logged once per class pair per JVM; forget earlier tests and iterations so each test sees its own.
        SparseBinaryDocValuesResolver.clearLoggedClassPairs();
        directory = new ByteBuffersDirectory();
        TestsPrepareUtils.writeSparseCodecSegment(directory, FIELD_NAME, DOC_COUNT);
        reader = DirectoryReader.open(directory);
    }

    @After
    public void closeSparseCodecSegment() throws IOException {
        IOUtils.close(reader, directory);
    }

    public void testQueryCancellationClassNames_nameCoreFilterClasses() throws ClassNotFoundException {
        Class<?> coreLeafReaderClass = Class.forName(QUERY_CANCELLATION_LEAF_READER_CLASS_NAME, false, getClass().getClassLoader());
        assertTrue(FilterLeafReader.class.isAssignableFrom(coreLeafReaderClass));
        Class<?> coreDocValuesClass = Class.forName(QUERY_CANCELLATION_DOC_VALUES_CLASS_NAME, false, getClass().getClassLoader());
        assertTrue(FilterBinaryDocValues.class.isAssignableFrom(coreDocValuesClass));
    }

    public void testResolve_whenCodecLeaf_thenReturnsPassThrough() throws IOException {
        assertVectorsMatchCodec(SparseBinaryDocValuesResolver.resolve(codecLeaf(), FIELD_NAME));
    }

    public void testResolve_whenWrappedForQueryCancellation_thenReturnsCodecPassThrough() throws IOException {
        LeafReader searchLeaf = searchLeaf(reader, true);
        assertEquals(QUERY_CANCELLATION_LEAF_READER_CLASS_NAME, searchLeaf.getClass().getName());
        BinaryDocValues outerDocValues = searchLeaf.getBinaryDocValues(FIELD_NAME);
        assertNotNull(outerDocValues);
        assertEquals(QUERY_CANCELLATION_DOC_VALUES_CLASS_NAME, outerDocValues.getClass().getName());

        assertVectorsMatchCodec(SparseBinaryDocValuesResolver.resolve(searchLeaf, FIELD_NAME));
    }

    public void testResolve_whenQueryCancellationDisabled_thenReturnsPassThrough() throws IOException {
        LeafReader searchLeaf = searchLeaf(reader, false);
        assertEquals(QUERY_CANCELLATION_LEAF_READER_CLASS_NAME, searchLeaf.getClass().getName());
        assertTrue(searchLeaf.getBinaryDocValues(FIELD_NAME) instanceof SparseBinaryDocValuesPassThrough);

        assertVectorsMatchCodec(SparseBinaryDocValuesResolver.resolve(searchLeaf, FIELD_NAME));
    }

    public void testResolve_whenCoreLayerWrapsTransparentLayer_thenReturnsCodecPassThrough() throws IOException {
        LeafReader searchLeaf = searchLeaf(new WrappingDirectoryReader(reader, TransparentLeafReader::new), true);

        assertVectorsMatchCodec(SparseBinaryDocValuesResolver.resolve(searchLeaf, FIELD_NAME));
    }

    public void testResolve_whenFieldHasNoDocValues_thenReturnsNull() throws IOException {
        assertNull(SparseBinaryDocValuesResolver.resolve(searchLeaf(reader, true), "missing_field"));
    }

    public void testResolve_whenLayerHidesField_thenReturnsNull() throws IOException {
        assertNull(SparseBinaryDocValuesResolver.resolve(new HidingLeafReader(codecLeaf()), FIELD_NAME));
    }

    public void testResolve_whenCoreLayerWrapsHidingLayer_thenReturnsNull() throws IOException {
        LeafReader searchLeaf = searchLeaf(new WrappingDirectoryReader(reader, HidingLeafReader::new), true);

        assertNull(SparseBinaryDocValuesResolver.resolve(searchLeaf, FIELD_NAME));
    }

    public void testResolve_whenCoreLayerWrapsMaskingLayer_thenReturnsNull() throws IOException {
        LeafReader searchLeaf = searchLeaf(new WrappingDirectoryReader(reader, MaskingLeafReader::new), true);
        assertEquals(QUERY_CANCELLATION_LEAF_READER_CLASS_NAME, searchLeaf.getClass().getName());

        assertNull(SparseBinaryDocValuesResolver.resolve(searchLeaf, FIELD_NAME));
    }

    public void testResolve_whenCoreLayerReturnsOtherDocValues_thenReturnsNullAndWarnsAtCoreLayer() throws Exception {
        // With no cancellation runnable registered, core's reader returns the masking layer's doc values as they are.
        // They are not core's own wrapper, so the walk must stop at core's reader instead of stepping past it.
        LeafReader searchLeaf = searchLeaf(new WrappingDirectoryReader(reader, MaskingLeafReader::new), false);
        assertEquals(QUERY_CANCELLATION_LEAF_READER_CLASS_NAME, searchLeaf.getClass().getName());
        BinaryDocValues outerDocValues = searchLeaf.getBinaryDocValues(FIELD_NAME);
        assertTrue(outerDocValues instanceof FilterBinaryDocValues);
        assertNotEquals(QUERY_CANCELLATION_DOC_VALUES_CLASS_NAME, outerDocValues.getClass().getName());

        String loggerName = SparseBinaryDocValuesResolver.class.getName();
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(SparseBinaryDocValuesResolver.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "stops at core's reader",
                    loggerName,
                    Level.WARN,
                    "*reader ["
                        + QUERY_CANCELLATION_LEAF_READER_CLASS_NAME
                        + "] returned doc values ["
                        + outerDocValues.getClass().getName()
                        + "]*"
                )
            );
            assertNull(SparseBinaryDocValuesResolver.resolve(searchLeaf, FIELD_NAME));
            appender.assertAllExpectationsMatched();
        }
    }

    public void testResolve_whenLayerMasksDocValues_thenReturnsNullAndWarnsOncePerClassPair() throws Exception {
        LeafReader masking = new MaskingLeafReader(codecLeaf());
        String loggerName = SparseBinaryDocValuesResolver.class.getName();
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(SparseBinaryDocValuesResolver.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation("first read", loggerName, Level.WARN, "*" + masking.getClass().getName() + "*")
            );
            assertNull(SparseBinaryDocValuesResolver.resolve(masking, FIELD_NAME));
            appender.assertAllExpectationsMatched();
        }
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(SparseBinaryDocValuesResolver.class))) {
            appender.addExpectation(new MockLogAppender.UnseenEventExpectation("repeated read", loggerName, Level.WARN, "*"));
            assertNull(SparseBinaryDocValuesResolver.resolve(masking, FIELD_NAME));
            appender.assertAllExpectationsMatched();
        }
    }

    private LeafReader codecLeaf() {
        assertEquals(1, reader.leaves().size());
        return reader.leaves().get(0).reader();
    }

    /**
     * The leaf a search sees: {@link ContextIndexSearcher} wraps every leaf for query cancellation, which is enabled
     * once a cancellation check is registered, as QueryPhase does for every search by default.
     */
    private static LeafReader searchLeaf(DirectoryReader directoryReader, boolean cancellationEnabled) throws IOException {
        ContextIndexSearcher searcher = new ContextIndexSearcher(
            directoryReader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            mock(SearchContext.class)
        );
        if (cancellationEnabled) {
            searcher.addQueryCancellation(() -> {});
        }
        return searcher.getIndexReader().leaves().get(0).reader();
    }

    private void assertVectorsMatchCodec(SparseBinaryDocValuesPassThrough resolved) throws IOException {
        assertNotNull(resolved);
        SparseBinaryDocValuesPassThrough codecDocValues = (SparseBinaryDocValuesPassThrough) codecLeaf().getBinaryDocValues(FIELD_NAME);
        for (int doc = 0; doc < DOC_COUNT; doc++) {
            SparseVector expected = codecDocValues.read(doc);
            assertNotNull(expected);
            assertEquals(expected, resolved.read(doc));
        }
    }

    private abstract static class TestFilterLeafReader extends FilterLeafReader {
        TestFilterLeafReader(LeafReader in) {
            super(in);
        }

        @Override
        public CacheHelper getCoreCacheHelper() {
            return in.getCoreCacheHelper();
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }

    /**
     * Returns doc values untouched, as the security plugin does for a field that is neither hidden nor masked.
     */
    private static class TransparentLeafReader extends TestFilterLeafReader {
        TransparentLeafReader(LeafReader in) {
            super(in);
        }
    }

    /**
     * Hides the field, as field level security does for a field the caller may not see.
     */
    private static class HidingLeafReader extends TestFilterLeafReader {
        HidingLeafReader(LeafReader in) {
            super(in);
        }

        @Override
        public BinaryDocValues getBinaryDocValues(String field) throws IOException {
            return FIELD_NAME.equals(field) ? null : super.getBinaryDocValues(field);
        }
    }

    /**
     * Replaces the field's bytes, as the security plugin's field masking does.
     */
    private static class MaskingLeafReader extends TestFilterLeafReader {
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
    }

    private static class WrappingDirectoryReader extends FilterDirectoryReader {
        private final UnaryOperator<LeafReader> leafWrapper;

        WrappingDirectoryReader(DirectoryReader in, UnaryOperator<LeafReader> leafWrapper) throws IOException {
            super(in, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader leafReader) {
                    return leafWrapper.apply(leafReader);
                }
            });
            this.leafWrapper = leafWrapper;
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new WrappingDirectoryReader(in, leafWrapper);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }
}
