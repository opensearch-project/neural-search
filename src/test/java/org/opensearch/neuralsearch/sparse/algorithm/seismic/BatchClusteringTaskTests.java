/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.sparse.algorithm.seismic;

import lombok.SneakyThrows;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.util.BytesRef;
import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.opensearch.neuralsearch.sparse.AbstractSparseTestBase;
import org.opensearch.neuralsearch.sparse.cache.CacheKey;
import org.opensearch.neuralsearch.sparse.codec.MergeHelper;
import org.opensearch.neuralsearch.sparse.codec.SparseBinaryDocValuesPassThrough;
import org.opensearch.neuralsearch.sparse.common.MergeStateFacade;
import org.opensearch.neuralsearch.sparse.data.DocWeight;
import org.opensearch.neuralsearch.sparse.data.PostingClusters;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BatchClusteringTaskTests extends AbstractSparseTestBase {
    private static final int DOCS_PER_TERM = 10;
    private static final int OLD_ID_OFFSET = 100;

    private List<BytesRef> terms;
    private CacheKey key;
    @Mock
    private MergeStateFacade mergeStateFacade;
    @Mock
    private MergeHelper mergeHelper;
    @Mock
    private FieldInfo fieldInfo;
    @Mock
    private SegmentInfo segmentInfo;
    @Mock
    private DocValuesProducer docValuesProducer;
    @Mock
    private SparseBinaryDocValuesPassThrough binaryDocValuesPassThrough;

    @Before
    @Override
    @SneakyThrows
    public void setUp() {
        super.setUp();
        MockitoAnnotations.openMocks(this);
        terms = Arrays.asList(new BytesRef("term1"), new BytesRef("term2"));
        when(fieldInfo.getName()).thenReturn("test_field");
        key = prepareUniqueCacheKey(segmentInfo);
        when(mergeStateFacade.getMaxDocs()).thenReturn(new int[] { 5, 6 });
        when(mergeHelper.getMergedPostingForATerm(any(), any(), any(), any(), any())).thenReturn(
            preparePostings(1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10)
        );
        when(mergeStateFacade.getDocValuesProducers()).thenReturn(new DocValuesProducer[] { docValuesProducer });
        when(docValuesProducer.getBinary(any())).thenReturn(binaryDocValuesPassThrough);
        when(binaryDocValuesPassThrough.read(anyInt())).thenReturn(createVector(1, 2, 3, 4, 5, 6))
            .thenReturn(createVector(7, 8, 9, 10, 11, 12))
            .thenReturn(null);
        when(binaryDocValuesPassThrough.getSegmentInfo()).thenReturn(segmentInfo);
    }

    public void testConstructorDeepCopiesTerms() throws Exception {
        // Setup
        List<BytesRef> originalTerms = Arrays.asList(new BytesRef("term1"), new BytesRef("term2"));

        // Execute - create task with null mergeState to test constructor
        BatchClusteringTask task = new BatchClusteringTask(originalTerms, key, 0.5f, 0.3f, 10, mergeStateFacade, null, mergeHelper);

        // Verify task is created
        assertNotNull("Task should be created successfully", task);

        List<BytesRef> taskTerms = task.getTerms();

        // Verify deep copy by checking actual content
        assertEquals("First term should be 'term1'", "term1", taskTerms.get(0).utf8ToString());

        // Modify original terms to verify deep copy
        originalTerms.get(0).bytes[0] = (byte) 'X';

        // Verify task's terms remain unchanged (proving deep copy worked)
        assertEquals("Task's first term should still be 'term1'", "term1", taskTerms.get(0).utf8ToString());
        assertNotEquals("Original term should now be different", "term1", originalTerms.get(0).utf8ToString());
    }

    public void testGetWithNullMergeStateThenThrowException() {
        assertThrows(NullPointerException.class, () -> new BatchClusteringTask(terms, key, 0.5f, 0.3f, 10, null, null, null));
    }

    @SneakyThrows
    public void testGetWithNonNullMergeState() {
        // Create BatchClusteringTask
        BatchClusteringTask task = new BatchClusteringTask(terms, key, 0.5f, 0.3f, 10, mergeStateFacade, fieldInfo, mergeHelper);

        // Execute and examine the result
        List<Pair<BytesRef, PostingClusters>> result = task.get();

        // Verify the returned clusters
        assertNotNull("Result should not be null", result);
        assertEquals("Should return clusters for each term", terms.size(), result.size());

        for (int i = 0; i < result.size(); i++) {
            Pair<BytesRef, PostingClusters> pair = result.get(i);

            // Verify term matches
            assertNotNull("Term should not be null", pair.getLeft());
            assertEquals("Term should match input", terms.get(i).utf8ToString(), pair.getLeft().utf8ToString());

            // Verify clusters
            PostingClusters clusters = pair.getRight();
            assertNotNull("PostingClusters should not be null", clusters);
            assertNotNull("Clusters list should not be null", clusters.getClusters());
        }
    }

    @SneakyThrows
    public void testGetWithNonNullMergeStateZeroMaxDocs() {
        when(mergeStateFacade.getMaxDocs()).thenReturn(new int[]{0});
        // Create BatchClusteringTask
        BatchClusteringTask task = new BatchClusteringTask(terms, key, 0.5f, 0.3f, 10, mergeStateFacade, fieldInfo, mergeHelper);

        // Execute and examine the result
        List<Pair<BytesRef, PostingClusters>> result = task.get();

        // Verify the returned clusters
        assertNotNull("Result should not be null", result);
        // Should trigger early quit schema to return an empty list
        assertEquals("Should return an empty list", 0, result.size());
    }

    public void testThrowIOException() throws IOException {
        doThrow(new IOException()).when(mergeHelper).getMergedPostingForATerm(any(), any(), any(), any(), any());
        // Create BatchClusteringTask
        BatchClusteringTask task = new BatchClusteringTask(terms, key, 0.5f, 0.3f, 10, mergeStateFacade, fieldInfo, mergeHelper);

        // Execute and examine the result
        assertThrows(RuntimeException.class, () -> task.get());
    }

    public void testNotSeismicBinaryDocValues() throws IOException {
        BinaryDocValues docValues = mock(BinaryDocValues.class);
        when(docValuesProducer.getBinary(any())).thenReturn(docValues);
        // Create BatchClusteringTask
        BatchClusteringTask task = new BatchClusteringTask(terms, key, 0.5f, 0.3f, 10, mergeStateFacade, fieldInfo, mergeHelper);

        // Execute and examine the result
        List<Pair<BytesRef, PostingClusters>> result = task.get();
        assertEquals(2, result.size());
        for (int i = 0; i < 2; ++i) {
            assertTrue(result.get(i).getRight().getClusters().isEmpty());
        }
    }

    /**
     * One pair of doc ID mapping arrays is allocated for the whole batch, and each term still resolves its own documents through
     * them: every vector read uses the segment and old doc ID that this term's posting list wrote for that new doc ID.
     */
    @SneakyThrows
    public void testGetReusesDocIdMappingArraysAcrossTerms() {
        // 20 new doc IDs, so each of the two terms can own a disjoint block of 10
        when(mergeStateFacade.getMaxDocs()).thenReturn(new int[] { 10, 10 });
        when(binaryDocValuesPassThrough.read(anyInt())).thenReturn(createVector(1, 2, 3, 4));

        // Stand in for MergeHelper: write the slots this term's documents occupy, and return a DocWeight for each slot written
        Map<String, Integer> firstNewDocIdByTerm = Map.of("term1", 0, "term2", DOCS_PER_TERM);
        when(mergeHelper.getMergedPostingForATerm(any(), any(), any(), any(), any())).thenAnswer(invocation -> {
            int firstNewDocId = firstNewDocIdByTerm.get(((BytesRef) invocation.getArgument(1)).utf8ToString());
            int[] newIdToFieldProducerIndex = invocation.getArgument(3);
            int[] newIdToOldId = invocation.getArgument(4);
            List<DocWeight> docWeights = new ArrayList<>();
            for (int newDocId = firstNewDocId; newDocId < firstNewDocId + DOCS_PER_TERM; ++newDocId) {
                newIdToFieldProducerIndex[newDocId] = 0;
                newIdToOldId[newDocId] = OLD_ID_OFFSET + newDocId;
                docWeights.add(new DocWeight(newDocId, (byte) 1));
            }
            return docWeights;
        });

        BatchClusteringTask task = new BatchClusteringTask(terms, key, 0.5f, 0.3f, DOCS_PER_TERM, mergeStateFacade, fieldInfo, mergeHelper);

        task.get();

        // Both terms were handed the same two arrays, rather than a fresh pair each
        ArgumentCaptor<int[]> producerIndexCaptor = ArgumentCaptor.forClass(int[].class);
        ArgumentCaptor<int[]> oldIdCaptor = ArgumentCaptor.forClass(int[].class);
        verify(mergeHelper, times(2)).getMergedPostingForATerm(
            any(),
            any(),
            any(),
            producerIndexCaptor.capture(),
            oldIdCaptor.capture()
        );
        assertSame(
            "Both terms should share one newIdToFieldProducerIndex array",
            producerIndexCaptor.getAllValues().get(0),
            producerIndexCaptor.getAllValues().get(1)
        );
        assertSame("Both terms should share one newIdToOldId array", oldIdCaptor.getAllValues().get(0), oldIdCaptor.getAllValues().get(1));

        // Every read resolved to the old doc ID the reading term wrote, and both terms' blocks were read
        ArgumentCaptor<Integer> readCaptor = ArgumentCaptor.forClass(Integer.class);
        verify(binaryDocValuesPassThrough, atLeastOnce()).read(readCaptor.capture());
        Set<Integer> oldIdsRead = new HashSet<>(readCaptor.getAllValues());
        for (int oldId : oldIdsRead) {
            assertTrue(
                "Read of old doc ID " + oldId + " does not match any slot the terms wrote",
                oldId >= OLD_ID_OFFSET && oldId < OLD_ID_OFFSET + 2 * DOCS_PER_TERM
            );
        }
        assertTrue(
            "First term's documents should have been read",
            oldIdsRead.stream().anyMatch(oldId -> oldId < OLD_ID_OFFSET + DOCS_PER_TERM)
        );
        assertTrue(
            "Second term's documents should have been read",
            oldIdsRead.stream().anyMatch(oldId -> oldId >= OLD_ID_OFFSET + DOCS_PER_TERM)
        );
    }

    public void testTermsDeepCopyInGet() {
        // Test that the terms are properly deep copied and used in get() method
        List<BytesRef> originalTerms = Arrays.asList(new BytesRef("original1"), new BytesRef("original2"));

        BatchClusteringTask task = new BatchClusteringTask(originalTerms, key, 0.5f, 0.3f, 10, mergeStateFacade, null, mergeHelper);

        // Modify original terms
        originalTerms.get(0).bytes[0] = (byte) 'M';

        assertNotSame(originalTerms, task.getTerms());
        assertEquals("original1", task.getTerms().get(0).utf8ToString());
    }
}
