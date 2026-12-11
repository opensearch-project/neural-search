/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.common;

import com.google.common.collect.ImmutableMap;
import org.opensearch.Version;
import org.opensearch.knn.index.util.IndexUtil;
import org.opensearch.neuralsearch.util.NeuralSearchClusterUtil;

import java.util.Map;

import static org.opensearch.knn.index.query.KNNQueryBuilder.MAX_DISTANCE_FIELD;
import static org.opensearch.knn.index.query.KNNQueryBuilder.MIN_SCORE_FIELD;
import static org.opensearch.neuralsearch.query.NeuralQueryBuilder.MODEL_ID_FIELD;
import static org.opensearch.neuralsearch.query.NeuralQueryBuilder.QUERY_IMAGE_FIELD;

/**
 * A util class which holds the logic to determine the min version supported by the request parameters
 */
public final class MinClusterVersionUtil {

    private static final Version MINIMAL_SUPPORTED_VERSION_DEFAULT_DENSE_MODEL_ID = Version.V_2_11_0;
    private static final Version MINIMAL_SUPPORTED_VERSION_RADIAL_SEARCH = Version.V_2_14_0;
    private static final Version MINIMAL_SUPPORTED_VERSION_QUERY_IMAGE_FIX = Version.V_2_19_0;
    private static final Version MINIMAL_SUPPORTED_VERSION_PAGINATION_IN_HYBRID_QUERY = Version.V_2_19_0;
    private static final Version MINIMAL_SUPPORTED_VERSION_NEURAL_ORIGINAL_QUERY_TEXT = Version.V_3_0_0;
    public static final Version MINIMAL_SUPPORTED_VERSION_SEMANTIC_FIELD = Version.V_3_1_0;
    public static final Version MINIMAL_SUPPORTED_VERSION_SEMANTIC_FIELD_SPARSE_TWO_PHASE = Version.V_3_3_0;
    public static final Version MINIMAL_SUPPORTED_VERSION_STATS_CATEGORY_FILTERING = Version.V_3_1_0;
    public static final Version MINIMAL_SUPPORTED_VERSION_METRICS_STATS = Version.V_3_3_0;
    private static final Version MINIMAL_SUPPORTED_VERSION_NEURAL_KNN_QUERY_BUILDER = Version.V_3_0_0;
    private static final Version MINIMAL_SUPPORTED_VERSION_AGENTIC_EMBEDDING_MODEL_ID = Version.V_3_6_0;
    // The release that shipped the hybrid query's fused mode. HybridQueryBuilder#doWriteTo writes the fusion presence flag
    // to every peer at this stream version or later, classic hybrid included, so it has to name a release that reads it: a
    // released 3.9 node has no fused-mode code. Frozen now that 3.10.0 is out — raising it refuses fused mode on 3.10 nodes
    // that can run it, lowering it admits nodes that cannot read the presence flag. Held to by
    // HybridQueryFusedFanOutTests#testFusedModeMinimumVersion_namesTheReleaseThatShippedFusedMode.
    public static final Version MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY = Version.V_3_10_0;
    public static final Version MINIMAL_SUPPORTED_VERSION_SPARSE_NATIVE_ENGINE = Version.V_3_9_0;
    // The release that ships a hybrid query sorted by _score and a field without collapse. A node before it neither orders such
    // a page by the combined score nor applies its search_after cursor after combination, while a data node from it collects
    // the whole window for the cursor, so a mixed cluster would page wrong both ways. Held to by
    // HybridCollectorManagerTests#testScoreAndFieldSortMinimumVersion_isNotBehindTheVersionUnderDevelopment, and across a real
    // mixed cluster by the rolling-upgrade HybridSearchWithScoreAndFieldSortIT (the restart upgrade has no mixed phase, so it
    // cannot exercise the gate).
    public static final Version MINIMAL_SUPPORTED_VERSION_SCORE_AND_FIELD_SORT_IN_HYBRID_QUERY = Version.V_3_11_0;
    // The release whose fused-mode round 2 carries each ranked document's shard number, so a shard scores only the documents
    // it holds. Under custom routing the same _id can be two documents on two shards of one index (#1952). A peer before it
    // gets the 3.10 wire form with each _index and _id once, at the better-ranked document's score, so on that peer's shards
    // the other document with that _id takes the same score. Held to by
    // HybridFusionQueryBuilderTests#testShardAddressingMinimumVersion_isNotBehindTheVersionUnderDevelopment, and across a real
    // mixed cluster by the rolling-upgrade HybridSearchFusedModeRoutingIT, which runs on a 3.10 base only.
    public static final Version MINIMAL_SUPPORTED_VERSION_FUSED_SHARD_ADDRESSING = Version.V_3_11_0;
    // The release whose shards check for a wrapped classic hybrid through Lucene's QueryVisitor instead of a list of wrapper
    // types. The two checks differ both ways: the new one refuses a hybrid in a boosting query's positive clause, which the
    // list did not reach, and a hybrid wrapped inside a sub-query of a top-level hybrid, where the earlier release looked only
    // at the sub-queries themselves; and it serves one under a nested query inside a script_score, which the list refused.
    // Until every node runs this release, an upgraded shard keeps the earlier check (LegacyWrappedHybridQueryCheck), the one
    // 3.6 to 3.10 ship: one search spans shards on nodes of both releases, and a shard that refused what another still serves
    // would answer with a 200 carrying failed shards and part of the hits. Applied by the node serving the shard; the
    // coordinating node's refusal of a hybrid in a boosting query's negative clause is not gated, since it decides the whole
    // request on one node. Held to by
    // HybridQueryPhaseSearcherTests#testWrappedHybridRefusalMinimumVersion_isNotBehindTheVersionUnderDevelopment, and across a
    // real mixed cluster by the rolling-upgrade HybridSearchWrappedHybridRefusalIT.
    public static final Version MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD = Version.V_3_11_0;

    // Constant for neural_knn_query version check
    public static final String NEURAL_KNN_QUERY = "neural_knn_query";

    // Note this minimal version will act as an override
    private static final Map<String, Version> MINIMAL_VERSION_NEURAL = ImmutableMap.<String, Version>builder()
        .put(MODEL_ID_FIELD.getPreferredName(), MINIMAL_SUPPORTED_VERSION_DEFAULT_DENSE_MODEL_ID)
        .put(MAX_DISTANCE_FIELD.getPreferredName(), MINIMAL_SUPPORTED_VERSION_RADIAL_SEARCH)
        .put(MIN_SCORE_FIELD.getPreferredName(), MINIMAL_SUPPORTED_VERSION_RADIAL_SEARCH)
        .put(QUERY_IMAGE_FIELD.getPreferredName(), MINIMAL_SUPPORTED_VERSION_QUERY_IMAGE_FIX)
        .put(NEURAL_KNN_QUERY, MINIMAL_SUPPORTED_VERSION_NEURAL_KNN_QUERY_BUILDER)
        .build();

    public static boolean isClusterOnOrAfterMinReqVersionForDefaultDenseModelIdSupport() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_DEFAULT_DENSE_MODEL_ID);
    }

    public static boolean isClusterOnOrAfterMinReqVersionForRadialSearch() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_RADIAL_SEARCH);
    }

    public static boolean isClusterOnOrAfterMinReqVersionForPaginationInHybridQuery() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_PAGINATION_IN_HYBRID_QUERY);
    }

    public static boolean isClusterOnOrAfterMinReqVersionForScoreAndFieldSortInHybridQuery() {
        return NeuralSearchClusterUtil.instance()
            .getClusterMinVersion()
            .onOrAfter(MINIMAL_SUPPORTED_VERSION_SCORE_AND_FIELD_SORT_IN_HYBRID_QUERY);
    }

    public static boolean isClusterOnOrAfterMinReqVersionForWrappedHybridRefusalOnShard() {
        return NeuralSearchClusterUtil.instance()
            .getClusterMinVersion()
            .onOrAfter(MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD);
    }

    public static boolean isClusterOnOrAfterMinReqVersionForStatCategoryFiltering() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_STATS_CATEGORY_FILTERING);
    }

    public static boolean isClusterOnOrAfterMinReqVersionForMetricStats() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_METRICS_STATS);
    }

    public static boolean isClusterOnOrAfterMinReqVersion(String key) {
        Version version;
        if (MINIMAL_VERSION_NEURAL.containsKey(key)) {
            version = MINIMAL_VERSION_NEURAL.get(key);
        } else {
            version = IndexUtil.minimalRequiredVersionMap.get(key);
        }
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(version);
    }

    /**
     * Checks if the version from StreamInput/StreamOutput is on or after the minimum required version for NeuralKNNQueryText
     *
     * @param version The version to check
     * @return true if the version is on or after the minimum required version
     */
    public static boolean isVersionOnOrAfterMinReqVersionForNeuralKNNQueryText(Version version) {
        return version.onOrAfter(MINIMAL_SUPPORTED_VERSION_NEURAL_ORIGINAL_QUERY_TEXT);
    }

    /**
     * Checks whether the given version is on or after the minimum required version for the fused (resolver) mode in the
     * hybrid query. What the caller passes in is the whole decision: for wire read/write gating pass the negotiated
     * version of the specific peer stream, never the cluster minimum — a cluster-based check reads the same for every
     * peer, so on a mixed-version cluster it writes the fused wire form to a node that cannot read it. The coordinating
     * node's rewrite-time refusal is the opposite case and passes the cluster minimum, because it decides whether a path
     * may be entered at all rather than how one known peer is addressed
     * ({@code HybridQueryBuilder#requireClusterSupportsFusedMode}).
     *
     * @param version The version to check
     * @return true if the version is on or after the minimum required version
     */
    public static boolean isVersionOnOrAfterMinReqVersionForFusedModeInHybridQuery(Version version) {
        return version.onOrAfter(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
    }

    /**
     * Checks whether a peer stream can carry the shard number of each ranked document in the fused-mode round-2 query.
     * Pass the negotiated version of the peer stream.
     *
     * @param version The version to check
     * @return true if the version is on or after the minimum required version
     */
    public static boolean isVersionOnOrAfterMinReqVersionForFusedShardAddressing(Version version) {
        return version.onOrAfter(MINIMAL_SUPPORTED_VERSION_FUSED_SHARD_ADDRESSING);
    }

    /**
     * Checks if the cluster min version is on or after the minimum required version for semantic field type
     *
     * @return true if the version is on or after the minimum required version
     */
    public static boolean isClusterOnOrAfterMinReqVersionForSemanticFieldType() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_SEMANTIC_FIELD);
    }

    /**
     * Checks if the cluster min version supports NeuralKNNQueryBuilder
     *
     * @return true if the cluster version supports NeuralKNNQueryBuilder
     */
    public static boolean isClusterOnOrAfterMinReqVersionForNeuralKNNQueryBuilder() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_NEURAL_KNN_QUERY_BUILDER);
    }

    /**
     * Checks if the cluster min version supports embedding_model_id parameter in agentic query translator
     *
     * @return true if the cluster version supports embedding_model_id parameter
     */
    public static boolean isClusterOnOrAfterMinReqVersionForAgenticEmbeddingModelId() {
        return NeuralSearchClusterUtil.instance().getClusterMinVersion().onOrAfter(MINIMAL_SUPPORTED_VERSION_AGENTIC_EMBEDDING_MODEL_ID);
    }

    /**
     * Checks whether a version understands the sparse native engine and the mapping parameters that
     * came with it.
     *
     * Mapping parsing cannot read the applied cluster state -- it runs inside a cluster state applier
     * on the node that receives the mapping -- so the caller passes the index created version, which
     * OpenSearch sets to the smallest node version in the cluster at creation time.
     *
     * @param version the version to check
     * @return true if the version supports the sparse native engine
     */
    public static boolean isVersionOnOrAfterMinReqVersionForSparseNativeEngine(Version version) {
        return version.onOrAfter(MINIMAL_SUPPORTED_VERSION_SPARSE_NATIVE_ENGINE);
    }
}
