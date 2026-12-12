/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search;

import static org.opensearch.neuralsearch.search.BoostingNegativeHybridFinder.containsClassicHybridInBoostingNegative;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import org.apache.lucene.search.join.ScoreMode;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.TemplateQueryBuilder;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.index.query.functionscore.ScriptScoreQueryBuilder;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
import org.opensearch.script.Script;
import org.opensearch.test.OpenSearchTestCase;

public class BoostingNegativeHybridFinderTests extends OpenSearchTestCase {

    private static final String CLASSIC_HYBRID_JSON = "{\"hybrid\":{\"queries\":[{\"match\":{\"field\":\"value\"}}]}}";
    private static final String FUSED_HYBRID_JSON = "{\"hybrid\":{\"fusion\":{},\"queries\":[{\"match\":{\"field\":\"value\"}}]}}";

    public void testFind_whenQueryIsNullOrLeaf_thenNotFound() {
        assertFalse(containsClassicHybridInBoostingNegative(null));
        assertFalse(containsClassicHybridInBoostingNegative(QueryBuilders.matchQuery("field", "value")));
    }

    public void testFind_whenClassicHybridInBoostingNegative_thenFound() {
        assertTrue(containsClassicHybridInBoostingNegative(boostingWithNegative(classicHybrid())));
    }

    public void testFind_whenClassicHybridInBoostingPositive_thenNotFound() {
        // Left to the shard-side check, which sees the positive query.
        assertFalse(
            containsClassicHybridInBoostingNegative(
                QueryBuilders.boostingQuery(classicHybrid(), new MatchAllQueryBuilder()).negativeBoost(0.5f)
            )
        );
    }

    public void testFind_whenClassicHybridDeepInsideBoostingNegative_thenFound() {
        // boosting > bool > hybrid
        assertTrue(containsClassicHybridInBoostingNegative(boostingWithNegative(QueryBuilders.boolQuery().should(classicHybrid()))));
        // boosting > nested > hybrid: the negative clause is hidden from the shard whatever holds the hybrid in it
        assertTrue(
            containsClassicHybridInBoostingNegative(
                boostingWithNegative(QueryBuilders.nestedQuery("chapters", classicHybrid(), ScoreMode.Max))
            )
        );
    }

    public void testFind_whenBoostingNegativeHybridIsDeepInTheTree_thenFound() {
        QueryBuilder boosting = boostingWithNegative(classicHybrid());
        // bool > boosting
        assertTrue(containsClassicHybridInBoostingNegative(QueryBuilders.boolQuery().must(QueryBuilders.matchAllQuery()).should(boosting)));
        // function_score recurses through visit, nested and dis_max too
        assertTrue(containsClassicHybridInBoostingNegative(QueryBuilders.functionScoreQuery(boostingWithNegative(classicHybrid()))));
        assertTrue(
            containsClassicHybridInBoostingNegative(
                QueryBuilders.nestedQuery("chapters", boostingWithNegative(classicHybrid()), ScoreMode.Max)
            )
        );
        assertTrue(containsClassicHybridInBoostingNegative(QueryBuilders.disMaxQuery().add(boostingWithNegative(classicHybrid()))));
        // script_score only hands its query to accept, so the walk has to descend into it itself
        assertTrue(
            containsClassicHybridInBoostingNegative(new ScriptScoreQueryBuilder(boostingWithNegative(classicHybrid()), new Script("1")))
        );
        // boosting inside a boosting positive clause
        assertTrue(
            containsClassicHybridInBoostingNegative(
                QueryBuilders.boostingQuery(boostingWithNegative(classicHybrid()), new MatchAllQueryBuilder()).negativeBoost(0.5f)
            )
        );
    }

    public void testFind_whenRootIsClassicHybridWithBoostingNegativeHybrid_thenFound() {
        HybridQueryBuilder root = new HybridQueryBuilder();
        root.add(boostingWithNegative(classicHybrid()));
        root.add(QueryBuilders.matchQuery("field", "other"));
        assertTrue(containsClassicHybridInBoostingNegative(root));
    }

    public void testFind_whenClassicHybridIsNotInANegativeClause_thenNotFound() {
        // The shapes the shard-side check owns, collapse inner hits and nested included.
        assertFalse(containsClassicHybridInBoostingNegative(classicHybrid()));
        assertFalse(
            containsClassicHybridInBoostingNegative(
                QueryBuilders.boolQuery().must(classicHybrid()).filter(QueryBuilders.termQuery("group", "a"))
            )
        );
        assertFalse(containsClassicHybridInBoostingNegative(QueryBuilders.functionScoreQuery(classicHybrid())));
        assertFalse(containsClassicHybridInBoostingNegative(QueryBuilders.constantScoreQuery(classicHybrid())));
        assertFalse(containsClassicHybridInBoostingNegative(QueryBuilders.nestedQuery("chapters", classicHybrid(), ScoreMode.Max)));
    }

    public void testFind_whenNegativeHoldsFusedHybrid_thenNotFound() {
        // A fused hybrid's legs are sub-searches of their own, which come through the filter again.
        assertFalse(containsClassicHybridInBoostingNegative(boostingWithNegative(fusedHybrid(classicHybrid()))));
    }

    public void testFind_whenFusedHybridHoldsBoostingNegativeHybrid_thenNotFound() {
        // Left to the fused rewrite, which refuses a classic hybrid nested in a fused one with the mixed-nesting message.
        assertFalse(containsClassicHybridInBoostingNegative(fusedHybrid(boostingWithNegative(classicHybrid()))));
        assertFalse(
            containsClassicHybridInBoostingNegative(QueryBuilders.boolQuery().must(fusedHybrid(boostingWithNegative(classicHybrid()))))
        );
    }

    public void testFind_whenWrapperHoldsTheHybrid_thenFound() {
        assertTrue(containsClassicHybridInBoostingNegative(boostingWithNegative(new WrapperQueryBuilder(CLASSIC_HYBRID_JSON))));
        assertTrue(containsClassicHybridInBoostingNegative(new WrapperQueryBuilder(boostingJson(CLASSIC_HYBRID_JSON))));
        // a wrapper inside a wrapper
        String innerWrapper = "{\"wrapper\":{\"query\":\"" + base64(CLASSIC_HYBRID_JSON) + "\"}}";
        assertTrue(containsClassicHybridInBoostingNegative(new WrapperQueryBuilder(boostingJson(innerWrapper))));
    }

    public void testFind_whenWrapperHoldsNoClassicHybridInANegativeClause_thenNotFound() {
        assertFalse(containsClassicHybridInBoostingNegative(new WrapperQueryBuilder(CLASSIC_HYBRID_JSON)));
        assertFalse(containsClassicHybridInBoostingNegative(boostingWithNegative(new WrapperQueryBuilder(FUSED_HYBRID_JSON))));
        // a field named hybrid is not a hybrid query
        assertFalse(containsClassicHybridInBoostingNegative(new WrapperQueryBuilder(boostingJson("{\"term\":{\"hybrid\":\"value\"}}"))));
        // a source that cannot be parsed is left to the wrapper's own rewrite
        assertFalse(containsClassicHybridInBoostingNegative(boostingWithNegative(new WrapperQueryBuilder("{not json"))));
    }

    public void testFind_whenTemplateHoldsTheHybrid_thenFound() {
        // Read before the template's variables are substituted.
        Map<String, Object> hybrid = Map.of("hybrid", Map.of("queries", List.of(Map.of("match", Map.of("field", "${query_text}")))));
        Map<String, Object> boosting = Map.of(
            "boosting",
            Map.of("positive", Map.of("match_all", Map.of()), "negative", hybrid, "negative_boost", 0.5)
        );
        assertTrue(containsClassicHybridInBoostingNegative(new TemplateQueryBuilder(boosting)));
        assertTrue(containsClassicHybridInBoostingNegative(boostingWithNegative(new TemplateQueryBuilder(hybrid))));
        Map<String, Object> wrapperInTemplate = Map.of("wrapper", Map.of("query", base64(CLASSIC_HYBRID_JSON)));
        assertTrue(containsClassicHybridInBoostingNegative(boostingWithNegative(new TemplateQueryBuilder(wrapperInTemplate))));
    }

    public void testFind_whenTemplateHoldsNoClassicHybridInANegativeClause_thenNotFound() {
        Map<String, Object> hybrid = Map.of("hybrid", Map.of("queries", List.of(Map.of("match_all", Map.of()))));
        assertFalse(containsClassicHybridInBoostingNegative(new TemplateQueryBuilder(hybrid)));
        Map<String, Object> fused = Map.of("hybrid", Map.of("fusion", Map.of(), "queries", List.of(Map.of("match_all", Map.of()))));
        assertFalse(containsClassicHybridInBoostingNegative(boostingWithNegative(new TemplateQueryBuilder(fused))));
    }

    public void testFind_whenBoostingNegativeHybridIsBelowTheDepthLimit_thenNotFound() {
        assertTrue(
            containsClassicHybridInBoostingNegative(
                chainOfBools(boostingWithNegative(classicHybrid()), BoostingNegativeHybridFinder.MAX_DEPTH - 2)
            )
        );
        assertFalse(
            containsClassicHybridInBoostingNegative(
                chainOfBools(boostingWithNegative(classicHybrid()), BoostingNegativeHybridFinder.MAX_DEPTH + 1)
            )
        );
    }

    /**
     * Each builder is visited a bounded number of times however deep it sits. A walk that runs every accepted builder's
     * visit would reach the leaf once per enclosing bool.
     */
    public void testFind_whenQueryIsADeepChain_thenEachBuilderIsVisitedAtMostTwice() {
        int depth = 50;
        CountingLeaf leaf = new CountingLeaf();
        assertFalse(containsClassicHybridInBoostingNegative(chainOfBools(leaf, depth)));
        assertTrue("leaf visited " + leaf.visits + " times", leaf.visits <= 2);

        CountingLeaf hybridLeaf = new CountingLeaf();
        HybridQueryBuilder hybrid = new HybridQueryBuilder();
        hybrid.add(chainOfBools(hybridLeaf, depth));
        assertFalse(containsClassicHybridInBoostingNegative(hybrid));
        assertTrue("leaf visited " + hybridLeaf.visits + " times", hybridLeaf.visits <= 2);
    }

    private static HybridQueryBuilder classicHybrid() {
        HybridQueryBuilder hybrid = new HybridQueryBuilder();
        hybrid.add(QueryBuilders.matchQuery("field", "value"));
        hybrid.add(QueryBuilders.matchQuery("field", "other"));
        return hybrid;
    }

    private static HybridQueryBuilder fusedHybrid(final QueryBuilder subQuery) {
        HybridQueryBuilder hybrid = new HybridQueryBuilder();
        hybrid.add(subQuery);
        hybrid.add(QueryBuilders.matchQuery("field", "other"));
        hybrid.fusion(Map.of());
        return hybrid;
    }

    private static QueryBuilder boostingWithNegative(final QueryBuilder negative) {
        return QueryBuilders.boostingQuery(QueryBuilders.matchAllQuery(), negative).negativeBoost(0.5f);
    }

    private static String boostingJson(final String negativeJson) {
        return "{\"boosting\":{\"positive\":{\"match_all\":{}},\"negative\":" + negativeJson + ",\"negative_boost\":0.5}}";
    }

    private static String base64(final String json) {
        return Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));
    }

    private static QueryBuilder chainOfBools(final QueryBuilder innermost, final int levels) {
        QueryBuilder query = innermost;
        for (int i = 0; i < levels; i++) {
            query = QueryBuilders.boolQuery().must(query);
        }
        return query;
    }

    private static final class CountingLeaf extends MatchAllQueryBuilder {
        private int visits;

        @Override
        public void visit(final QueryBuilderVisitor visitor) {
            visits++;
            super.visit(visitor);
        }
    }
}
