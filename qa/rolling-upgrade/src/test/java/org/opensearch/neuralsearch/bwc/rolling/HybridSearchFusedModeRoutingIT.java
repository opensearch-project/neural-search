/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.bwc.rolling;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.Before;
import org.opensearch.Version;
import org.opensearch.client.Request;

import static org.opensearch.neuralsearch.util.TestUtils.NODES_BWC_CLUSTER;

/**
 * Rolling-upgrade coverage for {@code MINIMAL_SUPPORTED_VERSION_FUSED_SHARD_ADDRESSING}: fused mode over two documents
 * that share an {@code _id} on two shards of one index (#1952), in a cluster where 3.10 and 3.11 nodes serve the same
 * query.
 *
 * <p>From 3.11 the round-2 query carries each ranked document's shard number, so a shard scores only its own documents.
 * A 3.10 node cannot read the shard numbers, so a 3.11 coordinator sends it each {@code _index} and {@code _id} once, with
 * the better-ranked document's score. Without that, a 3.10 shard would get one clause per document, both clauses would
 * match both documents, and each document would score the sum of the two. A 3.10 coordinator still fuses the two
 * documents as one entry, and a 3.11 node reads its query in the old form.
 *
 * <p>So the mixed stage asserts what holds for any coordinator and any serving node: the query is served with no shard
 * failure, every document comes back exactly once, and no score is above 1.0, the highest score {@code min_max} with
 * {@code arithmetic_mean} can give. A summed score would be above it. Each request pins the shard copies to one node with
 * {@code preference=_only_nodes}, once with a 3.10 node and once with a 3.11 node, and the requests rotate over every
 * coordinator. The upgraded stage asserts the exact scores classic hybrid gives.
 *
 * <p>Runs only on a 3.10 base: below it there is no fused mode in the mixed stage, and from 3.11 there is no old peer.
 */
public class HybridSearchFusedModeRoutingIT extends AbstractRollingUpgradeTestCase {

    /** First version with fused mode. Spelled out, as in {@link HybridSearchFusedModeIT}, because the plugin's constants class cannot load here. */
    private static final Version FUSED_MODE_MIN_VERSION = Version.V_3_10_0;
    /** First version that sends shard numbers in the round-2 query. */
    private static final Version SHARD_ADDRESSING_MIN_VERSION = Version.V_3_11_0;

    private static final String LABEL_FIELD = "label";
    private static final String SCORE_FIELD = "s";
    private static final String SHARED_ID = "dup";
    private static final Map<String, Integer> SCORE_BY_LABEL = Map.of("dup-high", 90, "plain-1", 70, "dup-low", 40, "plain-2", 20);
    /** Classic hybrid with min_max and arithmetic_mean over {@link #SCORE_BY_LABEL}, in rank order. */
    private static final Map<String, Double> CLASSIC_SCORES = classicScores();
    private static final double MAX_FUSED_SCORE = 1.0d;
    private static final double DELTA = 1e-5d;

    @Before
    public void skipUnlessBaseClusterIsOnFusedModeBeforeShardAddressing() {
        Optional<String> baseVersion = getBWCVersion();
        assumeTrue("no configured base version", baseVersion.isPresent());
        // Version.fromString rejects a snapshot qualifier outright, so strip it the way qa/build.gradle does.
        Version base = Version.fromString(baseVersion.get().replace("-SNAPSHOT", ""));
        assumeTrue(
            String.format(
                LOCALE,
                "needs a base version from %s and below %s, got [%s]",
                FUSED_MODE_MIN_VERSION,
                SHARD_ADDRESSING_MIN_VERSION,
                base
            ),
            base.onOrAfter(FUSED_MODE_MIN_VERSION) && base.before(SHARD_ADDRESSING_MIN_VERSION)
        );
    }

    public void testFusedModeWithSameIdOnTwoShards_E2EFlow() throws Exception {
        waitForClusterHealthGreen(NODES_BWC_CLUSTER);
        switch (getClusterType()) {
            case OLD:
                createIndexWithACopyOnEveryNode();
                String[] routings = routingValuesOnTwoShards();
                indexDoc(SHARED_ID, routings[0], "dup-high");
                indexDoc(SHARED_ID, routings[1], "dup-low");
                indexDoc("p1", null, "plain-1");
                indexDoc("p2", null, "plain-2");
                // Every node is 3.10, which still merges the two documents, so only "served" is asserted here.
                assertServedWithoutShardFailure(fusedSearch(null));
                break;
            case MIXED:
                // Runs twice: one upgraded node in the first round, two in the second.
                Map<String, String> versionByNode = nodeVersions();
                List<String> servingNodes = List.of(nodeWith(versionByNode, false), nodeWith(versionByNode, true));
                for (String servingNode : servingNodes) {
                    // One request per iteration, so the client's rotation reaches a coordinator of each version.
                    for (int host = 0; host < getClusterHosts().size(); host++) {
                        assertNothingSumsOrRepeats(fusedSearch(servingNode), servingNode, versionByNode);
                    }
                }
                break;
            case UPGRADED:
                try {
                    for (int host = 0; host < getClusterHosts().size(); host++) {
                        Map<String, Object> response = fusedSearch(null);
                        assertServedWithoutShardFailure(response);
                        Map<String, Double> page = scoreByLabel(response);
                        assertEquals(
                            "same documents in classic hybrid's order: " + page,
                            List.copyOf(CLASSIC_SCORES.keySet()),
                            List.copyOf(page.keySet())
                        );
                        for (Map.Entry<String, Double> expected : CLASSIC_SCORES.entrySet()) {
                            assertEquals(
                                "score of [" + expected.getKey() + "]: " + page,
                                expected.getValue(),
                                page.get(expected.getKey()),
                                DELTA
                            );
                        }
                    }
                } finally {
                    wipeOfTestResources(getIndexNameForTest(), null, null, null);
                }
                break;
            default:
                throw new IllegalStateException("Unexpected value: " + getClusterType());
        }
    }

    private void assertNothingSumsOrRepeats(
        final Map<String, Object> response,
        final String servingNode,
        final Map<String, String> versionByNode
    ) {
        String context = "served by a " + versionByNode.get(servingNode) + " node: " + response.get("hits");
        assertServedWithoutShardFailure(response);
        Map<String, Double> page = scoreByLabel(response);
        assertEquals("every document comes back exactly once, " + context, SCORE_BY_LABEL.keySet(), page.keySet());
        for (Map.Entry<String, Double> hit : page.entrySet()) {
            assertTrue("no score is a sum of two clauses, " + context, hit.getValue() <= MAX_FUSED_SCORE + DELTA);
        }
    }

    @SuppressWarnings("unchecked")
    private void assertServedWithoutShardFailure(final Map<String, Object> response) {
        Map<String, Object> shards = (Map<String, Object>) response.get("_shards");
        assertEquals("no shard may fail: " + shards, 0, ((Number) shards.get("failed")).intValue());
        Map<String, Object> total = (Map<String, Object>) ((Map<String, Object>) response.get("hits")).get("total");
        assertEquals("every document is counted once", SCORE_BY_LABEL.size(), ((Number) total.get("value")).intValue());
    }

    /**
     * The fused query, two {@code function_score} legs over {@link #SCORE_FIELD}, so the scores do not depend on shard term
     * statistics. {@code track_total_hits: true} makes round 2 run, so the round-2 query crosses the wire. Raw JSON so the
     * body reads the same to a 3.10 and a 3.11 coordinator.
     */
    private Map<String, Object> fusedSearch(final String onlyNode) throws Exception {
        String leg = "{\"function_score\":{\"query\":{\"match_all\":{}},\"field_value_factor\":{\"field\":\""
            + SCORE_FIELD
            + "\",\"modifier\":\"none\",\"missing\":1}}}";
        Request request = new Request("POST", "/" + getIndexNameForTest() + "/_search");
        if (onlyNode != null) {
            request.addParameter("preference", "_only_nodes:" + onlyNode);
        }
        request.setJsonEntity(
            "{\"size\":10,\"track_total_hits\":true,\"query\":{\"hybrid\":{\"fusion\":{\"window_size\":10,"
                + "\"normalization\":{\"technique\":\"min_max\"},\"combination\":{\"technique\":\"arithmetic_mean\"}},"
                + "\"queries\":["
                + leg
                + ","
                + leg
                + "]}}}"
        );
        return entityAsMap(client().performRequest(request));
    }

    /**
     * Two shards, with a copy of each on every node, so {@code preference=_only_nodes:<id>} can send all the shard work to
     * any one node, as in {@link HybridSearchWithScoreAndFieldSortIT}.
     */
    private void createIndexWithACopyOnEveryNode() throws Exception {
        createIndex(
            getIndexNameForTest(),
            "{\"settings\":{\"number_of_shards\":2,\"number_of_replicas\":"
                + (Integer.parseInt(NODES_BWC_CLUSTER) - 1)
                + "},\"mappings\":{\"properties\":{\""
                + LABEL_FIELD
                + "\":{\"type\":\"keyword\"},\""
                + SCORE_FIELD
                + "\":{\"type\":\"integer\"}}}}"
        );
        waitForClusterHealthGreen(NODES_BWC_CLUSTER);
    }

    /** Two routing values that map to different shards of the index, found with the search shards API. */
    @SuppressWarnings("unchecked")
    private String[] routingValuesOnTwoShards() throws Exception {
        Map<Integer, String> routingByShard = new LinkedHashMap<>();
        for (int i = 0; i < 100 && routingByShard.size() < 2; i++) {
            String routing = "tenant-" + i;
            Request request = new Request("GET", "/" + getIndexNameForTest() + "/_search_shards");
            request.addParameter("routing", routing);
            List<List<Map<String, Object>>> shards = (List<List<Map<String, Object>>>) entityAsMap(client().performRequest(request)).get(
                "shards"
            );
            routingByShard.putIfAbsent(((Number) shards.get(0).get(0).get("shard")).intValue(), routing);
        }
        assertEquals("expected two routing values on two different shards", 2, routingByShard.size());
        return routingByShard.values().toArray(new String[0]);
    }

    private void indexDoc(final String id, final String routing, final String label) throws Exception {
        Request request = new Request("PUT", "/" + getIndexNameForTest() + "/_doc/" + id);
        request.addParameter("refresh", "true");
        if (routing != null) {
            request.addParameter("routing", routing);
        }
        request.setJsonEntity("{\"" + LABEL_FIELD + "\":\"" + label + "\",\"" + SCORE_FIELD + "\":" + SCORE_BY_LABEL.get(label) + "}");
        client().performRequest(request);
    }

    /** Label to score. A label seen twice fails, because that is one document returned twice. */
    @SuppressWarnings("unchecked")
    private static Map<String, Double> scoreByLabel(final Map<String, Object> response) {
        Map<String, Double> out = new LinkedHashMap<>();
        List<Map<String, Object>> hits = (List<Map<String, Object>>) ((Map<String, Object>) response.get("hits")).get("hits");
        for (Map<String, Object> hit : hits) {
            String label = (String) ((Map<String, Object>) hit.get("_source")).get(LABEL_FIELD);
            Double previous = out.put(label, ((Number) hit.get("_score")).doubleValue());
            assertNull("document [" + label + "] returned more than once in " + hits, previous);
        }
        return out;
    }

    /** min_max over {90, 70, 40, 20}, with the minimum raised to 0.001, averaged over two equal legs. */
    private static Map<String, Double> classicScores() {
        Map<String, Double> scores = new LinkedHashMap<>();
        scores.put("dup-high", 1.0d);
        scores.put("plain-1", 50.0d / 70.0d);
        scores.put("dup-low", 20.0d / 70.0d);
        scores.put("plain-2", 0.001d);
        return scores;
    }

    /** The first node on the oldest version present, or on the newest when {@code newest} is set. */
    private static String nodeWith(final Map<String, String> versionByNode, final boolean newest) {
        Comparator<Map.Entry<String, String>> byVersion = Comparator.comparing(node -> Version.fromString(node.getValue()));
        List<Map.Entry<String, String>> nodes = new ArrayList<>(versionByNode.entrySet());
        nodes.sort(newest ? byVersion.reversed() : byVersion);
        return nodes.get(0).getKey();
    }

    @SuppressWarnings("unchecked")
    private Map<String, String> nodeVersions() throws Exception {
        Map<String, Object> nodes = (Map<String, Object>) entityAsMap(client().performRequest(new Request("GET", "/_nodes/_all/version")))
            .get("nodes");
        Map<String, String> versionByNode = new LinkedHashMap<>();
        nodes.forEach((nodeId, node) -> versionByNode.put(nodeId, (String) ((Map<String, Object>) node).get("version")));
        assertEquals("every node reports a version", Integer.parseInt(NODES_BWC_CLUSTER), versionByNode.size());
        return versionByNode;
    }
}
