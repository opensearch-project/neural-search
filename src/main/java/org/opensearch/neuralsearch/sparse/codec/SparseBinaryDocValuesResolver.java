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
 * Finds the {@link SparseBinaryDocValuesPassThrough} of a field behind a search's leaf reader, walking the reader chain
 * from the outermost layer inward:
 * <ul>
 *     <li>no doc values (a field hidden by field level security): returns {@code null};</li>
 *     <li>the pass-through: returns it;</li>
 *     <li>core's {@code ExitableDirectoryReader$ExitableLeafReader} returning its {@code ExitableBinaryDocValues}, which
 *     only adds query-cancellation checks: steps to the reader's delegate;</li>
 *     <li>anything else, such as security field masking, which may change values: returns {@code null} and logs a WARN
 *     once per class pair.</li>
 * </ul>
 * Core's classes are package-private and {@code FilterBinaryDocValues} hides its delegate, so they are matched by exact
 * name, which also rejects subclasses.
 */
@Log4j2
public final class SparseBinaryDocValuesResolver {

    static final String QUERY_CANCELLATION_LEAF_READER_CLASS_NAME =
        "org.opensearch.search.internal.ExitableDirectoryReader$ExitableLeafReader";

    static final String QUERY_CANCELLATION_DOC_VALUES_CLASS_NAME =
        "org.opensearch.search.internal.ExitableDirectoryReader$ExitableBinaryDocValues";

    private static final Set<String> LOGGED_CLASS_PAIRS = ConcurrentHashMap.newKeySet();

    private SparseBinaryDocValuesResolver() {}

    /**
     * Returns the sparse codec's doc values for a field as seen through a search's leaf reader.
     *
     * @param reader the leaf reader the search runs against
     * @param field the sparse vector field
     * @return the field's pass-through, or {@code null} when it has no doc values or sits behind a layer that may change them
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
        if (LOGGED_CLASS_PAIRS.add(layer.getClass().getName() + " / " + docValues.getClass().getName())) {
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
