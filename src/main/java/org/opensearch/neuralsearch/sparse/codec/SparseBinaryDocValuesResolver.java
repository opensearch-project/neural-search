/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.codec;

import com.google.common.annotations.VisibleForTesting;
import lombok.extern.log4j.Log4j2;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Finds the {@link SparseBinaryDocValuesPassThrough} that {@link SparseDocValuesProducer} hands out for a field, as
 * seen through the leaf reader a search runs against.
 * <p>
 * A search does not see the codec's reader directly. While {@code search.low_level_cancellation} is {@code true}, which
 * is the default, {@code DefaultSearchContext} passes it to {@code ContextIndexSearcher} as
 * {@code wrapWithExitableDirectoryReader}, and the searcher wraps every leaf in
 * {@code ExitableDirectoryReader.ExitableLeafReader}, outside any other wrapper. Since OpenSearch core #23852 that
 * reader wraps binary doc values in its own {@code ExitableBinaryDocValues} (a
 * {@link org.apache.lucene.index.FilterBinaryDocValues}) while a cancellation runnable is registered with the searcher,
 * which {@code QueryPhase} does for every search in that mode. With no runnable registered it returns the inner doc
 * values as they are. Seismic scoring needs the pass-through itself, because it is the
 * {@link org.opensearch.neuralsearch.sparse.accessor.SparseVectorReader} behind the forward index, so this walks the
 * reader chain from the outermost layer inward and, at each layer:
 * <ul>
 *     <li>no doc values for the field: returns {@code null}. A field hidden by field level security reads as absent,
 *     so this fails closed;</li>
 *     <li>the pass-through: returns it. This includes core's reader when no cancellation runnable is registered;</li>
 *     <li>core's {@code ExitableBinaryDocValues} from core's query-cancellation reader: asks that reader's delegate.
 *     The wrapper only adds cancellation checkpoints to the doc values iterator and never changes a value, so stepping
 *     past it gives up just those checkpoints, which is how this read worked before core #23852. Core's
 *     {@code CancellableBulkScorer} still checks for cancellation between scoring windows, which for a seismic segment
 *     means before and after it;</li>
 *     <li>anything else from any layer, core's reader included: returns {@code null}. Such doc values may change what
 *     the caller is allowed to see (the security plugin's field masking returns a {@code FilterBinaryDocValues} that
 *     replaces the bytes), so reading past them would score, and cache, vectors the caller must not see. The first
 *     occurrence of each reader and doc values class pair is logged at WARN, so that a future wrapping change shows up
 *     in the logs rather than as silently empty results.</li>
 * </ul>
 * Core's reader and doc values are recognised by their exact class names: both classes are package-private in core and
 * {@code FilterBinaryDocValues} keeps its delegate in a protected field with no public accessor, so neither an
 * {@code instanceof} check nor unwrapping the doc values is possible. Requiring both names means this steps past core's
 * reader only when it returned its own value-preserving wrapper, and the exact match also rejects subclasses, which
 * could transform values.
 */
@Log4j2
public final class SparseBinaryDocValuesResolver {

    /**
     * Core's per-leaf query-cancellation wrapper. Package-private in core, hence matched by name.
     */
    static final String QUERY_CANCELLATION_LEAF_READER_CLASS_NAME =
        "org.opensearch.search.internal.ExitableDirectoryReader$ExitableLeafReader";

    /**
     * The binary doc values wrapper that core's query-cancellation reader returns while a cancellation runnable is
     * registered. Package-private in core, hence matched by name.
     */
    static final String QUERY_CANCELLATION_DOC_VALUES_CLASS_NAME =
        "org.opensearch.search.internal.ExitableDirectoryReader$ExitableBinaryDocValues";

    /**
     * Upper bound on the reader and doc values class pairs remembered as already logged.
     */
    static final int MAX_LOGGED_CLASS_PAIRS = 32;

    private static final Set<String> LOGGED_CLASS_PAIRS = ConcurrentHashMap.newKeySet();

    private SparseBinaryDocValuesResolver() {}

    /**
     * Returns the sparse codec's doc values for a field as seen through a search's leaf reader.
     *
     * @param reader the leaf reader the search runs against
     * @param field the sparse vector field
     * @return the field's {@link SparseBinaryDocValuesPassThrough}, or {@code null} when the field has no doc values or
     * they cannot be reached without stepping past a layer that may transform them
     * @throws IOException if reading the doc values fails
     */
    public static SparseBinaryDocValuesPassThrough resolve(LeafReader reader, String field) throws IOException {
        LeafReader layer = reader;
        while (true) {
            BinaryDocValues docValues = layer.getBinaryDocValues(field);
            if (docValues == null) {
                return null;
            }
            if (docValues instanceof SparseBinaryDocValuesPassThrough passThrough) {
                return passThrough;
            }
            if (isQueryCancellationWrapper(layer, docValues) == false) {
                logUnresolvable(layer, docValues, field);
                return null;
            }
            layer = ((FilterLeafReader) layer).getDelegate();
        }
    }

    /**
     * Forgets which class pairs were logged, so that a test can expect the WARN again.
     */
    @VisibleForTesting
    static void clearLoggedClassPairs() {
        LOGGED_CLASS_PAIRS.clear();
    }

    private static boolean isQueryCancellationWrapper(LeafReader reader, BinaryDocValues docValues) {
        return reader instanceof FilterLeafReader
            && QUERY_CANCELLATION_LEAF_READER_CLASS_NAME.equals(reader.getClass().getName())
            && QUERY_CANCELLATION_DOC_VALUES_CLASS_NAME.equals(docValues.getClass().getName());
    }

    private static void logUnresolvable(LeafReader layer, BinaryDocValues docValues, String field) {
        String classPair = layer.getClass().getName() + " / " + docValues.getClass().getName();
        if (LOGGED_CLASS_PAIRS.contains(classPair) || LOGGED_CLASS_PAIRS.size() >= MAX_LOGGED_CLASS_PAIRS) {
            return;
        }
        if (LOGGED_CLASS_PAIRS.add(classPair)) {
            log.warn(
                "Seismic search cannot reach the sparse vectors of field [{}]: reader [{}] returned doc values [{}], which are not "
                    + "the sparse codec's. Documents read through this reader are not scored by the seismic query. Logged once per "
                    + "reader and doc values class pair.",
                field,
                layer.getClass().getName(),
                docValues.getClass().getName()
            );
        }
    }
}
