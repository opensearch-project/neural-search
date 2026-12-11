/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntSupplier;

import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.Query;
import org.opensearch.common.lucene.search.function.FunctionScoreQuery;
import org.opensearch.common.lucene.search.function.ScriptScoreQuery;
import org.opensearch.neuralsearch.query.HybridQuery;

import lombok.extern.log4j.Log4j2;

/**
 * The shard-side check for a wrapped hybrid query that shards ran before
 * {@code MinClusterVersionUtil#MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD}, kept as it was until every node runs
 * that release. Its logic is the one 3.6 through 3.10 ship (#1791), so in a rolling upgrade from those releases an upgraded
 * shard refuses exactly what an older shard in the same search refuses. A release before 3.6 ran a narrower check, so an
 * upgrade from one already changed what a shard refuses before this gate existed, and the gate does not change that. Only the
 * depth limit is passed as a supplier, read when the check reaches a compound query as before.
 *
 * <p>Known to differ from the visitor-based check in both directions: it does not descend into Lucene's
 * {@code FunctionScoreQuery}, which a {@code boosting} query builds, so a hybrid in a {@code boosting} positive clause is not
 * found; and below a {@link ScriptScoreQuery} it walks every query a visitor reaches, so a hybrid under a {@code nested}
 * query there is found. The same gate also keeps a top-level hybrid's sub-queries unchecked below their own type, as before
 * (see {@code HybridQueryPhaseSearcher#containsHybridWrappedInSubQuery}).
 *
 * <p>Delete it, with the gate, once no supported rolling upgrade starts from a release before the gate's.
 */
@Log4j2
final class LegacyWrappedHybridQueryCheck {

    private LegacyWrappedHybridQueryCheck() {}

    /**
     * Whether a hybrid query sits below this query, as the check before the gate's release decided it.
     *
     * @param query the query the shard is about to run, not itself a top-level hybrid
     * @param maxDepth the index's nested query depth limit
     */
    static boolean containsHybridQuery(final Query query, final IntSupplier maxDepth) {
        // Only check for nested hybrid if the query is a compound type that could contain one.
        // Simple leaf queries (term, match, etc.) cannot contain hybrid queries.
        return isCompoundQuery(query) && containsHybridQuery(query, maxDepth.getAsInt());
    }

    /**
     * Check if a query is a compound type that could potentially contain a nested HybridQuery.
     */
    private static boolean isCompoundQuery(final Query query) {
        return query instanceof BooleanQuery
            || query instanceof DisjunctionMaxQuery
            || query instanceof FunctionScoreQuery
            || query instanceof ConstantScoreQuery
            || query instanceof BoostQuery
            || query instanceof ScriptScoreQuery;
    }

    /**
     * Recursively check if a query tree contains a HybridQuery at any depth.
     * Traverses all compound query types uniformly: BooleanQuery, DisjunctionMaxQuery,
     * FunctionScoreQuery, ConstantScoreQuery, BoostQuery, and ScriptScoreQuery.
     */
    private static boolean containsHybridQuery(final Query query, final int depth) {
        if (query instanceof HybridQuery) {
            return true;
        }
        if (depth <= 0) {
            log.error("reached max nested query limit while checking for hybrid query");
            return false;
        }
        if (query instanceof BooleanQuery booleanQuery) {
            for (BooleanClause clause : booleanQuery.clauses()) {
                if (containsHybridQuery(clause.query(), depth - 1)) {
                    return true;
                }
            }
        } else if (query instanceof DisjunctionMaxQuery disjunctionMaxQuery) {
            for (Query disjunct : disjunctionMaxQuery) {
                if (containsHybridQuery(disjunct, depth - 1)) {
                    return true;
                }
            }
        } else if (query instanceof FunctionScoreQuery functionScoreQuery) {
            return containsHybridQuery(functionScoreQuery.getSubQuery(), depth - 1);
        } else if (query instanceof ConstantScoreQuery constantScoreQuery) {
            return containsHybridQuery(constantScoreQuery.getQuery(), depth - 1);
        } else if (query instanceof BoostQuery boostQuery) {
            return containsHybridQuery(boostQuery.getQuery(), depth - 1);
        } else if (query instanceof ScriptScoreQuery) {
            // ScriptScoreQuery has no public getter for its inner query, use QueryVisitor
            AtomicBoolean found = new AtomicBoolean(false);
            query.visit(new org.apache.lucene.search.QueryVisitor() {
                @Override
                public org.apache.lucene.search.QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
                    if (parent instanceof HybridQuery) {
                        found.set(true);
                    }
                    return this;
                }
            });
            return found.get();
        }

        return false;
    }
}
