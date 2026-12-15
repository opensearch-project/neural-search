/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.codec;

import lombok.Getter;
import lombok.NonNull;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOSupplier;
import org.opensearch.neuralsearch.sparse.accessor.SparseVectorReader;
import org.opensearch.neuralsearch.sparse.data.SparseVector;
import org.opensearch.neuralsearch.sparse.quantization.ByteQuantizer;
import org.opensearch.neuralsearch.sparse.quantization.ByteQuantizationUtil;

import java.io.IOException;

/**
 * A pass-through wrapper for BinaryDocValues that provides sparse vector reading capabilities. The {@link BinaryDocValues}
 * methods stay forward-only, but SEISMIC reads in cluster order, so {@link #read(int)} opens a fresh iterator when asked
 * for a document before the current one.
 */
public class SparseBinaryDocValuesPassThrough extends BinaryDocValues implements SparseVectorReader {

    // The underlying BinaryDocValues instance; read(int) replaces it. Not volatile: an instance is used by one thread at a time.
    private BinaryDocValues delegate;

    // Opens a new, unpositioned iterator over the same field of the same segment
    private final IOSupplier<BinaryDocValues> delegateSupplier;

    // The segment information associated with this binary doc values instance
    @Getter
    private final SegmentInfo segmentInfo;

    // The byte quantizer instance
    private final ByteQuantizer byteQuantizer;

    public SparseBinaryDocValuesPassThrough(
        BinaryDocValues delegate,
        @NonNull IOSupplier<BinaryDocValues> delegateSupplier,
        SegmentInfo segmentInfo,
        FieldInfo fieldInfo
    ) {
        this.delegate = delegate;
        this.delegateSupplier = delegateSupplier;
        this.segmentInfo = segmentInfo;
        this.byteQuantizer = ByteQuantizationUtil.getByteQuantizerIngest(fieldInfo);
    }

    @Override
    public BytesRef binaryValue() throws IOException {
        return this.delegate.binaryValue();
    }

    @Override
    public boolean advanceExact(int target) throws IOException {
        return this.delegate.advanceExact(target);
    }

    @Override
    public int docID() {
        return this.delegate.docID();
    }

    @Override
    public int nextDoc() throws IOException {
        return this.delegate.nextDoc();
    }

    @Override
    public int advance(int target) throws IOException {
        return this.delegate.advance(target);
    }

    @Override
    public long cost() {
        return this.delegate.cost();
    }

    @Override
    public synchronized SparseVector read(int docId) throws IOException {
        if (docId < delegate.docID()) {
            // Doc values iterators only move forward
            delegate = delegateSupplier.get();
        }
        if (!advanceExact(docId)) {
            return null;
        }
        BytesRef bytesRef = binaryValue();
        if (bytesRef == null) {
            return null;
        }
        return new SparseVector(bytesRef, byteQuantizer);
    }
}
