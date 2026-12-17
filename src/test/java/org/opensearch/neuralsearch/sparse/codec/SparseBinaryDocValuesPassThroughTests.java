/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.codec;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.util.BytesRef;
import org.junit.Before;
import org.opensearch.neuralsearch.sparse.AbstractSparseTestBase;
import org.opensearch.neuralsearch.sparse.TestsPrepareUtils;
import org.opensearch.neuralsearch.sparse.data.SparseVector;

import java.io.IOException;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.neuralsearch.sparse.common.SparseConstants.QUANTIZATION_CEILING_INGEST_FIELD;

public class SparseBinaryDocValuesPassThroughTests extends AbstractSparseTestBase {

    private BinaryDocValues mockDelegate;
    private BinaryDocValues mockFreshDelegate;
    private SegmentInfo mockSegmentInfo;
    private FieldInfo mockFieldInfo;
    private SparseBinaryDocValuesPassThrough sparseBinaryDocValuesPassThrough;

    @Before
    @Override
    public void setUp() {
        super.setUp();
        mockDelegate = mock(BinaryDocValues.class);
        mockFreshDelegate = mock(BinaryDocValues.class);
        mockSegmentInfo = mock(SegmentInfo.class);
        mockFieldInfo = mock(FieldInfo.class);
        when(mockFieldInfo.getAttribute(QUANTIZATION_CEILING_INGEST_FIELD)).thenReturn("5.0");

        sparseBinaryDocValuesPassThrough = new SparseBinaryDocValuesPassThrough(
            mockDelegate,
            () -> mockFreshDelegate,
            mockSegmentInfo,
            mockFieldInfo
        );
    }

    public void testConstructor_InitializesFieldsCorrectly() {
        SparseBinaryDocValuesPassThrough sparseBinaryDocValuesPassThrough = new SparseBinaryDocValuesPassThrough(
            mockDelegate,
            () -> mockFreshDelegate,
            mockSegmentInfo,
            mockFieldInfo
        );

        assertSame(mockSegmentInfo, sparseBinaryDocValuesPassThrough.getSegmentInfo());
    }

    public void testGetSegmentInfo() {
        SegmentInfo result = sparseBinaryDocValuesPassThrough.getSegmentInfo();

        assertEquals(mockSegmentInfo, result);
    }

    public void testBinaryValue() throws IOException {
        BytesRef expectedBytesRef = new BytesRef("test_binary_value");
        when(mockDelegate.binaryValue()).thenReturn(expectedBytesRef);

        BytesRef result = sparseBinaryDocValuesPassThrough.binaryValue();

        assertEquals(expectedBytesRef, result);
        verify(mockDelegate, times(1)).binaryValue();
    }

    public void testAdvanceExact() throws IOException {
        int targetDoc = 1;
        when(mockDelegate.advanceExact(targetDoc)).thenReturn(true);

        boolean result = sparseBinaryDocValuesPassThrough.advanceExact(targetDoc);

        assertTrue(result);
        verify(mockDelegate, times(1)).advanceExact(targetDoc);
    }

    public void testDocID() {
        int expectedDocId = 1;
        when(mockDelegate.docID()).thenReturn(expectedDocId);

        int result = sparseBinaryDocValuesPassThrough.docID();

        assertEquals(expectedDocId, result);
        verify(mockDelegate, times(1)).docID();
    }

    public void testNextDoc() throws IOException {
        int expectedNextDoc = 1;
        when(mockDelegate.nextDoc()).thenReturn(expectedNextDoc);

        int result = sparseBinaryDocValuesPassThrough.nextDoc();

        assertEquals(expectedNextDoc, result);
        verify(mockDelegate, times(1)).nextDoc();
    }

    public void testAdvance() throws IOException {
        int targetDoc = 1;
        int expectedAdvancedDoc = 2;
        when(mockDelegate.advance(targetDoc)).thenReturn(expectedAdvancedDoc);

        int result = sparseBinaryDocValuesPassThrough.advance(targetDoc);

        assertEquals(expectedAdvancedDoc, result);
        verify(mockDelegate, times(1)).advance(targetDoc);
    }

    public void testCost() {
        long expectedCost = 1000L;
        when(mockDelegate.cost()).thenReturn(expectedCost);

        long result = sparseBinaryDocValuesPassThrough.cost();

        assertEquals(expectedCost, result);
        verify(mockDelegate, times(1)).cost();
    }

    public void testRead_WhenAdvanceExactReturnsFalse() throws IOException {
        int docId = 1;
        when(mockDelegate.advanceExact(docId)).thenReturn(false);

        SparseVector result = sparseBinaryDocValuesPassThrough.read(docId);

        assertNull(result);
        verify(mockDelegate, times(1)).advanceExact(docId);
        verify(mockDelegate, never()).binaryValue();
    }

    public void testRead_WhenBinaryValueReturnsNull() throws IOException {
        int docId = 1;
        when(mockDelegate.advanceExact(docId)).thenReturn(true);
        when(mockDelegate.binaryValue()).thenReturn(null);

        SparseVector result = sparseBinaryDocValuesPassThrough.read(docId);

        assertNull(result);
        verify(mockDelegate, times(1)).advanceExact(docId);
        verify(mockDelegate, times(1)).binaryValue();
    }

    public void testRead_WhenBinaryValueReturnsBytesRef() throws IOException {
        int docId = 42;
        BytesRef bytesRef = TestsPrepareUtils.prepareValidSparseVectorBytes();
        when(mockDelegate.advanceExact(docId)).thenReturn(true);
        when(mockDelegate.binaryValue()).thenReturn(bytesRef);

        SparseVector result = sparseBinaryDocValuesPassThrough.read(docId);

        assertNotNull(result);
        verify(mockDelegate, times(1)).advanceExact(docId);
        verify(mockDelegate, times(1)).binaryValue();
    }

    public void testRead_WhenDocIdIsBeforeCurrentDoc_ThenReadsFromFreshDelegate() throws IOException {
        BytesRef bytesRef = TestsPrepareUtils.prepareValidSparseVectorBytes();
        when(mockDelegate.docID()).thenReturn(10);
        when(mockFreshDelegate.advanceExact(3)).thenReturn(true);
        when(mockFreshDelegate.binaryValue()).thenReturn(bytesRef);
        when(mockFreshDelegate.docID()).thenReturn(3);

        SparseVector result = sparseBinaryDocValuesPassThrough.read(3);

        assertNotNull(result);
        verify(mockDelegate, never()).advanceExact(3);
        verify(mockDelegate, never()).binaryValue();
        verify(mockFreshDelegate, times(1)).advanceExact(3);
        // The fresh iterator replaces the old one for every later call
        assertEquals(3, sparseBinaryDocValuesPassThrough.docID());
    }

    public void testRead_WhenDocIdIsCurrentDoc_ThenKeepsDelegate() throws IOException {
        BytesRef bytesRef = TestsPrepareUtils.prepareValidSparseVectorBytes();
        when(mockDelegate.docID()).thenReturn(7);
        when(mockDelegate.advanceExact(7)).thenReturn(true);
        when(mockDelegate.binaryValue()).thenReturn(bytesRef);

        SparseVector result = sparseBinaryDocValuesPassThrough.read(7);

        assertNotNull(result);
        verify(mockDelegate, times(1)).advanceExact(7);
        verify(mockFreshDelegate, never()).advanceExact(7);
    }
}
