/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.bwc.rolling;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.opensearch.Version;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.rest.RestStatus;

import static org.hamcrest.Matchers.containsString;
import static org.opensearch.neuralsearch.util.TestUtils.NODES_BWC_CLUSTER;

/**
 * The rolling-upgrade contract of {@code MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD}: a classic hybrid query in
 * the positive clause of a {@code boosting} query is served while any node in the cluster predates the visitor-based shard
 * check, and refused once every node has it.
 *
 * <p>The gate is what keeps a mixed cluster from answering one search with a 200 that carries failed shards. A node from
 * before the check serves the shape, while a node with it would refuse it, so a search over shards on both would return part
 * of the hits. The gate reads the cluster-wide minimum version, so an upgraded node keeps the earlier check through both mixed
 * rounds and switches only after the last node is upgraded.
 *
 * <p>This is the case that catches the gate naming the wrong release: with the constant one release too low, the mixed rounds
 * below would refuse the shape instead of serving it.
 */
public class HybridSearchWrappedHybridRefusalIT extends AbstractRollingUpgradeTestCase {

    private static final String TEXT_FIELD = "passage_text";
    private static final List<String> TEXTS = List.of("Hello world", "Hi planet", "Hi earth", "Hi amazon", "Hi mars");
    // the 400 an upgraded shard answers with once the gate is open
    private static final String REFUSAL = "hybrid query must be a top level query and cannot be wrapped into other queries";
    // no search pipeline, so neither the classic nor the fused path is involved: only the shard check can refuse it
    private static final String BOOSTING_POSITIVE_HYBRID = """
        {
          "query": {
            "boosting": {
              "positive": {
                "hybrid": {
                  "queries": [
                    { "match": { "passage_text": "Hi" } },
                    { "match": { "passage_text": "world" } }
                  ]
                }
              },
              "negative": { "match": { "passage_text": "mars" } },
              "negative_boost": 0.5
            }
          }
        }
        """;

    public void testWrappedHybridRefusal_E2EFlow() throws Exception {
        waitForClusterHealthGreen(NODES_BWC_CLUSTER);
        switch (getClusterType()) {
            case OLD:
                createIndexWithACopyOnEveryNode(getIndexNameForTest());
                for (int docId = 0; docId < TEXTS.size(); docId++) {
                    addDocument(getIndexNameForTest(), String.valueOf(docId), TEXT_FIELD, TEXTS.get(docId), null, null);
                }
                // the baseline, not the gate: every node predates the check, so every node serves the shape by its own code
                assertBoostingPositiveHybridIsServed(anyNode());
                break;
            case MIXED:
                // the case that catches the gate naming the wrong release. Served from a node that HAS the check, so its own
                // code would refuse the request; only the gate, reading a cluster minimum that is still the old version, keeps
                // it on the earlier check. With the constant one release too low this is the assertion that fails.
                assertBoostingPositiveHybridIsServed(highestVersionNode());
                break;
            case UPGRADED:
                try {
                    // every node has the check now, so the gate is open
                    assertBoostingPositiveHybridIsRefused(highestVersionNode());
                } finally {
                    wipeOfTestResources(getIndexNameForTest(), null, null, null);
                }
                break;
            default:
                throw new IllegalStateException("Unexpected value: " + getClusterType());
        }
    }

    private void assertBoostingPositiveHybridIsServed(final String nodeId) throws Exception {
        Response response = client().performRequest(searchRequest(nodeId));
        String body = EntityUtils.toString(response.getEntity());
        assertEquals(body, RestStatus.OK.getStatus(), response.getStatusLine().getStatusCode());
        Map<String, Object> searchResponse = XContentHelper.convertToMap(XContentType.JSON.xContent(), body, false);
        assertEquals("no shard may fail while the gate is closed: " + body, 0, failedShards(searchResponse));
        assertTrue("the shape must be served with hits: " + body, getHitCount(searchResponse) > 0);
    }

    private void assertBoostingPositiveHybridIsRefused(final String nodeId) throws Exception {
        ResponseException refused = expectThrows(ResponseException.class, () -> client().performRequest(searchRequest(nodeId)));
        Response response = refused.getResponse();
        String body = EntityUtils.toString(response.getEntity());
        assertEquals(
            "a cluster where every node has the check must refuse a hybrid in a boosting positive clause: " + body,
            RestStatus.BAD_REQUEST.getStatus(),
            response.getStatusLine().getStatusCode()
        );
        assertThat("the refusal must be the shard check's: " + body, body, containsString(REFUSAL));
    }

    private Request searchRequest(final String nodeId) {
        Request request = new Request("POST", "/" + getIndexNameForTest() + "/_search");
        // the gate is applied by the node that serves the shard, so which node answers decides what the assertion proves
        request.addParameter("preference", "_only_nodes:" + nodeId);
        request.setJsonEntity(BOOSTING_POSITIVE_HYBRID);
        return request;
    }

    @SuppressWarnings("unchecked")
    private static int failedShards(final Map<String, Object> searchResponse) {
        return ((Number) ((Map<String, Object>) searchResponse.get("_shards")).get("failed")).intValue();
    }

    /**
     * One shard with a copy on every node of the upgrade cluster. The gate is applied by the node that serves the shard, so
     * the assertion is only about the gate if the serving node can be chosen: with a copy on every node,
     * {@code preference=_only_nodes:<id>} can pick any node, and that choice decides which code answers.
     */
    private void createIndexWithACopyOnEveryNode(final String index) throws Exception {
        String configuration = String.format(Locale.ROOT, """
            {
              "settings": { "number_of_shards": 1, "number_of_replicas": %d },
              "mappings": { "properties": { "%s": { "type": "text" } } }
            }
            """, Integer.parseInt(NODES_BWC_CLUSTER) - 1, TEXT_FIELD);
        createIndex(index, configuration);
        waitForClusterHealthGreen(NODES_BWC_CLUSTER);
    }

    /** A node already on the highest version present, which is an upgraded one in any round that has upgraded a node. */
    private String highestVersionNode() throws Exception {
        Map<String, String> versionByNode = nodeVersions();
        String highest = versionByNode.values().stream().max(Comparator.comparing(Version::fromString)).orElseThrow();
        return versionByNode.entrySet()
            .stream()
            .filter(node -> node.getValue().equals(highest))
            .map(Map.Entry::getKey)
            .findFirst()
            .orElseThrow();
    }

    /** Any node, for a round where every node is the same version and the choice carries no meaning. */
    private String anyNode() throws Exception {
        return nodeVersions().keySet().iterator().next();
    }

    @SuppressWarnings("unchecked")
    private Map<String, String> nodeVersions() throws Exception {
        Request request = new Request("GET", "/_nodes/_all/version");
        Map<String, Object> response = entityAsMap(client().performRequest(request));
        Map<String, Object> nodes = (Map<String, Object>) response.get("nodes");
        Map<String, String> versionByNode = new LinkedHashMap<>();
        nodes.forEach((nodeId, node) -> versionByNode.put(nodeId, (String) ((Map<String, Object>) node).get("version")));
        assertEquals(
            "the upgrade cluster must have every node reporting a version",
            Integer.parseInt(NODES_BWC_CLUSTER),
            versionByNode.size()
        );
        return versionByNode;
    }
}
