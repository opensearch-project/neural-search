/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import java.io.IOException;
import java.util.LinkedList;
import java.util.List;
import java.util.function.IntSupplier;

import com.google.common.annotations.VisibleForTesting;
import lombok.NoArgsConstructor;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.opensearch.common.lucene.search.function.ScriptScoreQuery;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.search.OpenSearchToParentBlockJoinQuery;
import org.opensearch.neuralsearch.common.MinClusterVersionUtil;
import org.opensearch.neuralsearch.query.HybridQuery;
import org.opensearch.neuralsearch.sparse.query.SparseVectorQuery;
import org.opensearch.search.aggregations.AggregationProcessor;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.search.query.QueryCollectorContext;
import org.opensearch.search.query.QueryPhase;
import org.opensearch.search.query.QueryPhaseSearcherWrapper;

import lombok.extern.log4j.Log4j2;

import static org.opensearch.neuralsearch.util.HybridQueryUtil.extractHybridQuery;
import static org.opensearch.neuralsearch.util.HybridQueryUtil.HYBRID_QUERY_MUST_BE_TOP_LEVEL_MESSAGE;
import static org.opensearch.neuralsearch.util.HybridQueryUtil.isHybridQuery;
import static org.opensearch.neuralsearch.util.HybridQueryUtil.validateHybridQuery;
import static org.opensearch.neuralsearch.util.HybridQueryUtil.validateHybridQuerySearchType;
import static org.opensearch.neuralsearch.util.HybridQueryUtil.transformHybridQueryWrappedInBooleanMustQuery;

/**
 * Custom search implementation to be used at {@link QueryPhase} for Hybrid Query search. For queries other than Hybrid the
 * upstream standard implementation of searcher is called.
 */
@Log4j2
@NoArgsConstructor
public class HybridQueryPhaseSearcher extends QueryPhaseSearcherWrapper {

    /**
     * This method is called from the QueryPhase. Depending on the query we delegate the call to the hybrid query.
     * @param searchContext      search context
     * @param searcher           context index searcher
     * @param query              query
     * @param collectors         list of collectors
     * @param hasFilterCollector boolean flag for filterCollector
     * @param hasTimeout         "true" if timeout was set, "false" otherwise
     * @return
     * @throws IOException
     */
    public boolean searchWith(
        final SearchContext searchContext,
        final ContextIndexSearcher searcher,
        final Query query,
        final LinkedList<QueryCollectorContext> collectors,
        final boolean hasFilterCollector,
        final boolean hasTimeout
    ) throws IOException {
        Query phaseQuery;
        if (isHybridQuery(query, searchContext) == false) {
            phaseQuery = validateAndTransformQuery(searchContext, query);
        } else {
            validateHybridQuerySearchType(searchContext.searchType());
            phaseQuery = extractHybridQuery(searchContext, query);
            validateHybridQuery((HybridQuery) phaseQuery);
            if (containsHybridWrappedInSubQuery((HybridQuery) phaseQuery, () -> getMaxDepthLimit(searchContext))) {
                throw new IllegalArgumentException(HYBRID_QUERY_MUST_BE_TOP_LEVEL_MESSAGE);
            }
        }
        return super.searchWith(searchContext, searcher, phaseQuery, collectors, hasFilterCollector, hasTimeout);
    }

    /**
     * Validate the query from neural-search plugin point of view. Current main goal for validation is to block cases
     * when hybrid query is wrapped into other compound queries.
     * For example, if we have Bool query like below we need to throw an error
     * bool: {
     *   should: [
     *      match: {},
     *      hybrid: {
     *        sub_query1 {}
     *        sub_query2 {}
     *      }
     *   ]
     * }
     * @param searchContext search context
     * @param query query to validate
     */
    private Query validateAndTransformQuery(final SearchContext searchContext, final Query query) {
        if (query instanceof BooleanQuery) {
            List<BooleanClause> booleanClauses = ((BooleanQuery) query).clauses();
            // If Collapse with Inner hits is applied with HybridQuery then it for each collapsed group,
            // opensearch will fan out new query in the form of HybridQuery wrapped under Boolean Query with filters.
            // if the field is not present in the document, then it will contain a must_not clause for the inner_hits condition. Either of
            // filter clause or must not clause can exist.
            // In this case, the bulkScorer will be DefaultBulkScorer and the scorer will be hybridQueryScorer.
            // Therefore, we need to create a new Boolean query by removing hybrid query and add it subqueries in should clause to bring
            // docIdIterator and BulkScorer in sync.
            Query transformedBooleanQuery = transformHybridQueryWrappedInBooleanMustQuery(booleanClauses);
            if (transformedBooleanQuery != null) {
                return transformedBooleanQuery;
            }
        }

        if (containsWrappedHybridQuery(query, () -> getMaxDepthLimit(searchContext))) {
            throw new IllegalArgumentException(HYBRID_QUERY_MUST_BE_TOP_LEVEL_MESSAGE);
        }
        return query;
    }

    /**
     * Whether a {@link HybridQuery} sits below this query, decided by the visitor-based check once every node in the cluster
     * runs the release that ships it, and by the check before it ({@link LegacyWrappedHybridQueryCheck}) until then. One
     * search spans shards on nodes of both releases during a rolling upgrade, so a shard that refused what an older shard
     * still serves would answer with a 200 carrying failed shards and part of the hits. See
     * {@link MinClusterVersionUtil#MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD}.
     */
    @VisibleForTesting
    static boolean containsWrappedHybridQuery(final Query query, final IntSupplier maxDepth) {
        if (MinClusterVersionUtil.isClusterOnOrAfterMinReqVersionForWrappedHybridRefusalOnShard()) {
            return containsHybridQuery(query, maxDepth);
        }
        return LegacyWrappedHybridQueryCheck.containsHybridQuery(query, maxDepth);
    }

    /**
     * Whether a sub-query of a top-level hybrid query holds another {@link HybridQuery} inside a wrapper, such as
     * {@code hybrid{queries: [function_score{hybrid}]}} or {@code hybrid{queries: [boosting{positive: hybrid}]}}. The inner
     * hybrid would run as a plain disjunction of its sub-queries, without normalization. A hybrid that is itself a sub-query is
     * refused before this by {@code HybridQueryUtil#validateHybridQuery}, with its own message.
     *
     * <p>Each sub-query is checked with {@link #containsHybridQuery}, so the same wrappers are and are not looked into as for
     * a query that is not a hybrid: a hybrid under a {@code nested} sub-query is left alone. Only once every node in the
     * cluster runs the release that ships this check
     * ({@link MinClusterVersionUtil#MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD}): a shard of an earlier release
     * checks only the sub-queries themselves and serves these shapes, so refusing them on an upgraded shard of the same search
     * would answer with a 200 carrying failed shards and part of the hits.
     */
    @VisibleForTesting
    static boolean containsHybridWrappedInSubQuery(final HybridQuery hybridQuery, final IntSupplier maxDepth) {
        if (MinClusterVersionUtil.isClusterOnOrAfterMinReqVersionForWrappedHybridRefusalOnShard() == false) {
            return false;
        }
        for (Query subQuery : hybridQuery.getSubQueries()) {
            if (containsHybridQuery(subQuery, maxDepth)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a {@link HybridQuery} sits below this query, at most {@code maxDepth} levels down. Found through
     * {@link Query#visit}, so every wrapper that hands its sub-queries to a {@link QueryVisitor} is covered without being
     * listed here: {@link BooleanQuery}, {@code DisjunctionMaxQuery}, both {@code FunctionScoreQuery} classes,
     * {@code ConstantScoreQuery}, {@code BoostQuery} and {@code ScriptScoreQuery} among them. The depth limit is read only
     * when the walk reaches a wrapper below the query itself, so a leaf query or a bool of leaves does not pay for it.
     *
     * <p>The walk ignores the clause's occur, so a hybrid that only filters is found too. Once every node runs 3.11, a hybrid
     * used only as a filter under a {@code boosting} query's positive clause, or inside a sub-query of a top-level hybrid,
     * is refused where it was served before, the same way the 3.6 to 3.10 check refuses {@code bool.filter: hybrid}.
     *
     * <p>Below a {@code script_score} query everything a visitor reaches is looked into, without a depth limit, as the 3.6 to
     * 3.10 check does, so nothing it refuses there is served now. Elsewhere, not found here:
     * <ul>
     *   <li>A hybrid under a {@code nested} query: {@link OpenSearchToParentBlockJoinQuery} is not descended into, because a
     *       hybrid under a nested query is a supported scorer path (#1946). Lucene's own block-join queries are leaves to a
     *       visitor.</li>
     *   <li>A hybrid in a {@code neural_sparse} query's filter: {@link SparseVectorQuery} is not descended into. A filter only
     *       selects documents, and a {@code knn} or {@code neural_knn} query does not hand its filter to a visitor either.
     *       The 3.6 to 3.10 check does not look into either of these outside a {@code script_score}.</li>
     *   <li>A hybrid in the {@code negative} clause of a {@code boosting} query, served on purpose. {@code boosting} only
     *       checks whether that clause matches a document and never reads its score, so the request scores the same as with
     *       a {@code bool} of {@code should} clauses there. Lucene's
     *       {@link org.apache.lucene.queries.function.FunctionScoreQuery}, which {@code boosting} builds, visits only the
     *       positive query anyway: the negative one is held in a {@code DoubleValuesSource}.</li>
     *   <li>A hybrid below a query that a visitor sees as a leaf, such as the {@code LateParsingQuery} of {@code has_child}
     *       and {@code has_parent}.</li>
     * </ul>
     */
    private static boolean containsHybridQuery(final Query query, final IntSupplier maxDepth) {
        HybridQueryFinder finder = new HybridQueryFinder(maxDepth);
        query.visit(finder.visitorBelow(query, 1));
        return finder.found;
    }

    private static final class HybridQueryFinder {
        private final IntSupplier maxDepthSupplier;
        private int maxDepth = -1;
        private boolean found;

        private HybridQueryFinder(final IntSupplier maxDepthSupplier) {
            this.maxDepthSupplier = maxDepthSupplier;
        }

        private int maxDepth() {
            if (maxDepth < 0) {
                maxDepth = maxDepthSupplier.getAsInt();
            }
            return maxDepth;
        }

        /**
         * The visitor for the sub-queries of {@code parent}, which sit {@code level} levels below the query being checked.
         * A query can ask for several sub-visitors for itself, as {@link BooleanQuery} does for each kind of clause, so a
         * wrapper costs one level however many it asks for.
         */
        private QueryVisitor visitorBelow(final Query parent, final int level) {
            return new QueryVisitor() {
                @Override
                public QueryVisitor getSubVisitor(final BooleanClause.Occur occur, final Query subParent) {
                    if (found) {
                        return EMPTY_VISITOR;
                    }
                    if (subParent instanceof HybridQuery) {
                        found = true;
                        return EMPTY_VISITOR;
                    }
                    if (subParent instanceof ScriptScoreQuery) {
                        if (subParent != parent && level + 1 > maxDepth()) {
                            log.error("reached max nested query limit while checking for hybrid query");
                            return EMPTY_VISITOR;
                        }
                        return everythingBelowScriptScore;
                    }
                    if (subParent instanceof OpenSearchToParentBlockJoinQuery || subParent instanceof SparseVectorQuery) {
                        return EMPTY_VISITOR;
                    }
                    if (subParent == parent) {
                        return this;
                    }
                    if (level + 1 > maxDepth()) {
                        log.error("reached max nested query limit while checking for hybrid query");
                        return EMPTY_VISITOR;
                    }
                    return visitorBelow(subParent, level + 1);
                }
            };
        }

        /**
         * Below a {@link ScriptScoreQuery}, every query a visitor reaches is looked into, {@code nested} and
         * {@code neural_sparse} filters included, and without a depth limit. That is what the 3.6 to 3.10 check does there
         * ({@link LegacyWrappedHybridQueryCheck}), so a hybrid it refuses below a {@code script_score}, such as
         * {@code script_score > nested > hybrid}, stays refused rather than being served once every node runs this release.
         */
        private final QueryVisitor everythingBelowScriptScore = new QueryVisitor() {
            @Override
            public QueryVisitor getSubVisitor(final BooleanClause.Occur occur, final Query subParent) {
                if (found) {
                    return EMPTY_VISITOR;
                }
                if (subParent instanceof HybridQuery) {
                    found = true;
                    return EMPTY_VISITOR;
                }
                return this;
            }
        };
    }

    private int getMaxDepthLimit(final SearchContext searchContext) {
        Settings indexSettings = searchContext.getQueryShardContext().getIndexSettings().getSettings();
        return MapperService.INDEX_MAPPING_DEPTH_LIMIT_SETTING.get(indexSettings).intValue();
    }

    @Override
    public AggregationProcessor aggregationProcessor(SearchContext searchContext) {
        AggregationProcessor coreAggProcessor = super.aggregationProcessor(searchContext);
        return new HybridAggregationProcessor(coreAggProcessor);
    }
}
