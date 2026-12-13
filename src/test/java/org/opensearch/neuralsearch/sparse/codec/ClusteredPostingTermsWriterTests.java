/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.codec;

import lombok.SneakyThrows;
import org.apache.lucene.codecs.BlockTermState;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.NormsProducer;
import org.apache.lucene.backward_codecs.lucene101.Lucene101PostingsFormat;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.junit.Before;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.opensearch.neuralsearch.sparse.AbstractSparseTestBase;
import org.opensearch.neuralsearch.sparse.TestsPrepareUtils;
import org.opensearch.neuralsearch.sparse.accessor.SparseVectorReader;
import org.opensearch.neuralsearch.sparse.cache.CacheKey;
import org.opensearch.neuralsearch.sparse.cache.ClusteredPostingCache;
import org.opensearch.neuralsearch.sparse.cache.ForwardIndexCache;
import org.opensearch.neuralsearch.sparse.common.ValueEncoder;
import org.opensearch.neuralsearch.sparse.data.DocWeight;
import org.opensearch.neuralsearch.sparse.data.DocumentCluster;
import org.opensearch.neuralsearch.sparse.data.PostingClusters;
import org.opensearch.neuralsearch.sparse.data.SparseVector;
import org.opensearch.neuralsearch.sparse.quantization.ByteQuantizationUtil;
import org.opensearch.neuralsearch.sparse.quantization.ByteQuantizer;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ClusteredPostingTermsWriterTests extends AbstractSparseTestBase {

    private static final int VERSION = 1;
    private static final String CODEC_NAME = "test_codec";
    private static final int FORWARD_ONLY_MAX_DOC = 80;

    private SegmentWriteState mockWriteState;
    private ClusteredPostingTermsWriter clusteredPostingTermsWriter;

    @Mock
    private Codec mockCodec;

    @Mock
    private DocValuesFormat mockDocValuesFormat;

    @Mock
    private DocValuesProducer mockDocValuesProducer;

    @Mock
    private BinaryDocValues mockBinaryDocValues;

    @Mock
    private Directory mockDirectory;

    @Mock
    private IndexOutput mockIndexOutput;

    @Mock
    private SegmentInfo mockSegmentInfo;

    @Mock
    private IndexOptions mockIndexOptions;

    @Mock
    private FieldInfo mockFieldInfo;

    @Mock
    private CodecUtilWrapper mockCodecUtilWrapper;

    @Before
    @SneakyThrows
    public void setUp() {
        super.setUp();
        MockitoAnnotations.openMocks(this);

        // configure mocks
        mockWriteState = TestsPrepareUtils.prepareSegmentWriteState(mockSegmentInfo);
        when(mockFieldInfo.attributes()).thenReturn(prepareAttributes(true, 10, 0.1f, -1, 0.4f));

        when(mockSegmentInfo.getCodec()).thenReturn(mockCodec);
        when(mockCodec.docValuesFormat()).thenReturn(mockDocValuesFormat);
        when(mockDocValuesFormat.fieldsProducer(any(SegmentReadState.class))).thenReturn(mockDocValuesProducer);
        when(mockDocValuesProducer.getBinary(any(FieldInfo.class))).thenReturn(mockBinaryDocValues);
        when(mockDirectory.createOutput(any(String.class), any())).thenReturn(mockIndexOutput);
        when(mockFieldInfo.getIndexOptions()).thenReturn(mockIndexOptions);
        clusteredPostingTermsWriter = new ClusteredPostingTermsWriter(CODEC_NAME, VERSION, mockCodecUtilWrapper);
        clusteredPostingTermsWriter.init(mockIndexOutput, mockWriteState);
    }

    @SneakyThrows
    public void test_write_withTermsEnum() {
        clusteredPostingTermsWriter = spy(clusteredPostingTermsWriter);

        TermsEnum mockTermsEnum = mock(TermsEnum.class);
        NormsProducer mockNormsProducer = mock(NormsProducer.class);

        // Mock the super.writeTerm() to return our expected state
        BytesRef testText = new BytesRef("test");
        BlockTermState expectedState = new Lucene101PostingsFormat.IntBlockTermState();
        doReturn(expectedState).when(clusteredPostingTermsWriter)
            .writeTerm(eq(testText), eq(mockTermsEnum), any(FixedBitSet.class), eq(mockNormsProducer));

        BlockTermState result = clusteredPostingTermsWriter.write(testText, mockTermsEnum, mockNormsProducer);

        assertSame("Should return the BlockTermState from writeTerm", expectedState, result);
        verify(clusteredPostingTermsWriter).writeTerm(eq(testText), eq(mockTermsEnum), any(FixedBitSet.class), eq(mockNormsProducer));
    }

    @SneakyThrows
    public void test_write_withPostingClusters() {
        BytesRef text = new BytesRef("test_term");
        PostingClusters postingClusters = mock(PostingClusters.class);
        BlockTermState result = clusteredPostingTermsWriter.write(text, postingClusters);

        // Verify that the result is non-null and writePostingClusters gets called
        assertNotNull("BlockTermState should not be null", result);
        verify(mockIndexOutput, atLeastOnce()).writeVLong(anyLong());
    }

    @SneakyThrows
    public void test_setFieldAndMaxDoc_withoutMerge() {
        clusteredPostingTermsWriter = spy(this.clusteredPostingTermsWriter);

        clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, 100, false);

        verify(clusteredPostingTermsWriter).setField(mockFieldInfo);
        verify(mockDocValuesFormat, times(1)).fieldsProducer(any(SegmentReadState.class));
    }

    @SneakyThrows
    public void test_setFieldAndMaxDoc_withoutMerge_andNPostingValue() {
        when(mockFieldInfo.attributes()).thenReturn(prepareAttributes(true, 10, 1.0f, 160, 1.0f));

        clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, 100, false);

        verify(mockFieldInfo).getIndexOptions();
        verify(mockDocValuesFormat, times(1)).fieldsProducer(any(SegmentReadState.class));
    }

    @SneakyThrows
    public void test_setFieldAndMaxDoc_withoutMerge_andFieldsProducerThrowException() {
        clusteredPostingTermsWriter = spy(this.clusteredPostingTermsWriter);

        // Mock the fields producer throw exception
        when(mockDocValuesFormat.fieldsProducer(any(SegmentReadState.class))).thenThrow(new IOException("mock_exception"));
        clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, 100, false);

        verify(clusteredPostingTermsWriter).setField(mockFieldInfo);
        verify(mockDocValuesFormat, times(1)).fieldsProducer(any(SegmentReadState.class));
    }

    @SneakyThrows
    public void test_setFieldAndMaxDoc_withMerge() {
        clusteredPostingTermsWriter = spy(clusteredPostingTermsWriter);

        // Mock the superclass setField method
        doNothing().when(clusteredPostingTermsWriter).setField(any(FieldInfo.class));
        clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, 100, true);

        verify(clusteredPostingTermsWriter).setField(mockFieldInfo);
        verify(mockDocValuesFormat, never()).fieldsProducer(any(SegmentReadState.class));
    }

    @SneakyThrows
    public void test_newTermState() {
        assertNotNull(clusteredPostingTermsWriter.newTermState());
    }

    @SneakyThrows
    public void test_finishTerm_writesPostingClusters() {
        // set up postingClusters containing a cluster with empty summary
        List<DocumentCluster> documentClusterList = prepareClusterList();
        List<DocWeight> docWeights = new ArrayList<>();
        docWeights.add(new DocWeight(3, (byte) 4));
        documentClusterList.add(new DocumentCluster(null, docWeights, false));
        PostingClusters postingClusters = new PostingClusters(documentClusterList);

        // set up for finish term
        clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, 100, false);
        clusteredPostingTermsWriter.write(new BytesRef("test_term"), postingClusters);

        // reset mockIndexOutput because write function also write posting clusters
        reset(mockIndexOutput);

        BlockTermState state = clusteredPostingTermsWriter.newTermState();
        clusteredPostingTermsWriter.finishTerm(state);

        // Verify the output was written
        verify(mockIndexOutput, atLeastOnce()).writeVLong(anyLong());
    }

    @SneakyThrows
    public void test_finishTerm_whenForwardIndexCacheIsColdAndDocIdsGoBackward_thenReadsEachDocFromAFreshIterator() {
        // On a forward-index cache miss, flush-time clustering reads each vector through the writer's pass-through. The
        // second term's posting lies below every doc the first term read, so its first read goes backward whatever
        // centers RandomClusteringAlgorithm picks.
        when(mockSegmentInfo.maxDoc()).thenReturn(FORWARD_ONLY_MAX_DOC);
        when(mockFieldInfo.getIndexOptions()).thenReturn(IndexOptions.DOCS_AND_FREQS);
        when(mockFieldInfo.attributes()).thenReturn(prepareAttributes(true, 10, 0.5f, FORWARD_ONLY_MAX_DOC, 0.4f));
        List<ForwardOnlyBinaryDocValues> opened = new ArrayList<>();
        when(mockDocValuesProducer.getBinary(mockFieldInfo)).thenAnswer(invocation -> {
            ForwardOnlyBinaryDocValues values = new ForwardOnlyBinaryDocValues();
            opened.add(values);
            return values;
        });
        CacheKey key = new CacheKey(mockSegmentInfo, mockFieldInfo);
        ForwardIndexCache.getInstance().onIndexRemoval(key);
        ClusteredPostingCache.getInstance().onIndexRemoval(key);
        try {
            // init again so that docsSeen covers the stubbed maxDoc
            clusteredPostingTermsWriter.init(mockIndexOutput, mockWriteState);
            clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, FORWARD_ONLY_MAX_DOC, false);

            Set<Integer> upperDocs = docsWithVectorIn(FORWARD_ONLY_MAX_DOC / 2, FORWARD_ONLY_MAX_DOC);
            Set<Integer> lowerDocs = docsWithVectorIn(0, FORWARD_ONLY_MAX_DOC / 2);
            writeTerm("upper", upperDocs);
            writeTerm("lower", lowerDocs);

            // A doc whose read failed would be missing from its term's clusters, so from the segment's posting list
            assertEquals(upperDocs, clusteredDocIds(key, "upper"));
            assertEquals(lowerDocs, clusteredDocIds(key, "lower"));
            SparseVectorReader forwardIndex = ForwardIndexCache.getInstance().get(key).getReader();
            ByteQuantizer byteQuantizer = ByteQuantizationUtil.getByteQuantizerIngest(mockFieldInfo);
            for (int docId = 0; docId < FORWARD_ONLY_MAX_DOC; docId++) {
                SparseVector expected = hasVector(docId) ? new SparseVector(vectorOf(docId), byteQuantizer) : null;
                assertEquals("cached vector of doc " + docId, expected, forwardIndex.read(docId));
            }
            for (ForwardOnlyBinaryDocValues values : opened) {
                assertEquals("backward advanceExact calls on one iterator", 0, values.backwardAdvances);
            }
            assertTrue("a backward read opens a fresh iterator from the producer", opened.size() > 1);
        } finally {
            ForwardIndexCache.getInstance().onIndexRemoval(key);
            ClusteredPostingCache.getInstance().onIndexRemoval(key);
        }
    }

    @SneakyThrows
    public void test_startDoc_withValidDocId() {
        clusteredPostingTermsWriter.startDoc(1, 10);
        // No assertion needed, we're just verifying it doesn't throw an exception
    }

    public void test_startDoc_withInvalidDocID() {
        expectThrows(IllegalStateException.class, () -> { clusteredPostingTermsWriter.startDoc(-1, 10); });
    }

    public void test_addPosition_thenThrownUnsupportedOperation() {
        assertThrows(UnsupportedOperationException.class, () -> clusteredPostingTermsWriter.addPosition(0, new BytesRef(), 0, 0));
    }

    @SneakyThrows
    public void test_finishDoc() {
        clusteredPostingTermsWriter.finishDoc();
    }

    @SneakyThrows
    public void test_init() {
        verify(mockCodecUtilWrapper).writeIndexHeader(
            eq(mockIndexOutput),
            eq(CODEC_NAME),
            eq(VERSION),
            any(),
            eq(mockWriteState.segmentSuffix)
        );
    }

    public void test_encodeTerm_thenThrowUnsupportedOperationException() {
        assertThrows(UnsupportedOperationException.class, () -> clusteredPostingTermsWriter.encodeTerm(null, null, null, false));
    }

    @SneakyThrows
    public void test_close_whenDocValuesProducerNull() {
        clusteredPostingTermsWriter.close();

        verify(mockDocValuesProducer, never()).close();
    }

    public void test_close_whenDocValuesProducerNonNull() throws IOException {
        clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, 100, false);
        clusteredPostingTermsWriter.close();

        verify(mockDocValuesProducer, times(1)).close();
        verify(mockCodecUtilWrapper).writeFooter(any());
    }

    @SneakyThrows
    public void test_closeWithException_whenDocValuesProducerNull() {
        clusteredPostingTermsWriter.closeWithException();

        // Verify that IOUtils.closeWhileHandlingException calls only postingOut
        verify(mockIndexOutput, times(1)).close();
        verify(mockDocValuesProducer, never()).close();
    }

    @SneakyThrows
    public void test_closeWithException_whenDocValuesProducerNonNull() {
        clusteredPostingTermsWriter.setFieldAndMaxDoc(mockFieldInfo, 100, false);
        clusteredPostingTermsWriter.closeWithException();

        // Verify that IOUtils.closeWhileHandlingException calls with both postingOut and docValuesProducer
        verify(mockIndexOutput, times(1)).close();
        verify(mockDocValuesProducer, times(1)).close();
    }

    @SneakyThrows
    public void test_close_withStartFp() {
        clusteredPostingTermsWriter = spy(clusteredPostingTermsWriter);
        clusteredPostingTermsWriter.close(100L);

        // Verify startFp was written
        verify(mockIndexOutput).writeLong(eq(100L));

        // Verify calls this.close()
        verify(clusteredPostingTermsWriter, times(1)).close();
    }

    // A doc has a vector only when its id is even; parents of a nested field look the same to doc values.
    private static boolean hasVector(int docId) {
        return docId % 2 == 0;
    }

    // Two tokens derived from the doc id, so a vector read for the wrong document can never compare equal.
    private static Map<Integer, Float> vectorOf(int docId) {
        Map<Integer, Float> vector = new LinkedHashMap<>();
        vector.put(docId, 1.0f);
        vector.put(docId + 1, 2.0f);
        return vector;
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

    private static Set<Integer> docsWithVectorIn(int fromDocId, int toDocId) {
        return IntStream.range(fromDocId, toDocId)
            .filter(ClusteredPostingTermsWriterTests::hasVector)
            .boxed()
            .collect(Collectors.toCollection(TreeSet::new));
    }

    // Writes a term the way flush does: PushPostingsWriterBase#writeTerm calls startTerm, startDoc per doc and finishTerm.
    private void writeTerm(String term, Set<Integer> docIds) throws IOException {
        int[] docs = docIds.stream().mapToInt(Integer::intValue).sorted().toArray();
        TermsEnum termsEnum = mock(TermsEnum.class);
        when(termsEnum.postings(any(), anyInt())).thenReturn(new PostingsEnum() {
            private int index = -1;

            @Override
            public int docID() {
                return index < 0 ? -1 : index < docs.length ? docs[index] : NO_MORE_DOCS;
            }

            @Override
            public int nextDoc() {
                index++;
                return docID();
            }

            @Override
            public int advance(int target) throws IOException {
                return slowAdvance(target);
            }

            @Override
            public long cost() {
                return docs.length;
            }

            @Override
            public int freq() {
                return ValueEncoder.encodeFeatureValue(1.0f);
            }

            @Override
            public int nextPosition() {
                return -1;
            }

            @Override
            public int startOffset() {
                return -1;
            }

            @Override
            public int endOffset() {
                return -1;
            }

            @Override
            public BytesRef getPayload() {
                return null;
            }
        });
        assertNotNull(clusteredPostingTermsWriter.write(new BytesRef(term), termsEnum, null));
    }

    private static Set<Integer> clusteredDocIds(CacheKey key, String term) throws IOException {
        Set<Integer> docIds = new TreeSet<>();
        for (DocumentCluster cluster : ClusteredPostingCache.getInstance().get(key).getReader().read(new BytesRef(term)).getClusters()) {
            cluster.iterator().forEachRemaining(docWeight -> docIds.add(docWeight.getDocID()));
        }
        return docIds;
    }

    /**
     * Doc values with a vector on even docs only, forward-only like Lucene's: a backward advanceExact reports the document
     * as missing, as an IndexedDISI SPARSE block does, and is counted.
     */
    private static final class ForwardOnlyBinaryDocValues extends BinaryDocValues {
        private int doc = -1;
        private int backwardAdvances;

        @Override
        public boolean advanceExact(int target) {
            if (target < doc) {
                backwardAdvances++;
                return false;
            }
            doc = target;
            return hasVector(target);
        }

        @Override
        public BytesRef binaryValue() throws IOException {
            return encode(vectorOf(doc));
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() {
            return advance(doc + 1);
        }

        @Override
        public int advance(int target) {
            doc = target;
            while (doc < FORWARD_ONLY_MAX_DOC && hasVector(doc) == false) {
                doc++;
            }
            if (doc >= FORWARD_ONLY_MAX_DOC) {
                doc = NO_MORE_DOCS;
            }
            return doc;
        }

        @Override
        public long cost() {
            return FORWARD_ONLY_MAX_DOC / 2;
        }
    }
}
