/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.util;

import com.google.common.annotations.VisibleForTesting;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.ToChildBlockJoinQuery;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchType;
import org.opensearch.index.search.NestedHelper;
import org.opensearch.neuralsearch.query.HybridQuery;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.SearchContext;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Utility class for anything related to hybrid query
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
@Log4j2
public class HybridQueryUtil {
    public static final String HYBRID_QUERY_DFS_SEARCH_TYPE_NOT_SUPPORTED_MESSAGE =
        "hybrid query does not support search_type [dfs_query_then_fetch]";
    public static final String HYBRID_QUERY_MUST_BE_TOP_LEVEL_MESSAGE =
        "hybrid query must be a top level query and cannot be wrapped into other queries."
            + " To use scoring wrapper queries (function_score, script_score, etc.) with hybrid sub-queries,"
            + " replace the hybrid clause with a bool query using should clauses containing the same sub-queries";

    /**
     * Top-level {@code hybrid.weights} of a classic hybrid request: the request's query is a {@link HybridQueryBuilder}
     * without a {@code fusion} block and it carries weights. For the phase-results processors, which read the weights
     * without depending on the builder beyond this one accessor. Empty for every other request — a fused hybrid self-erases
     * at the coordinator and keeps its weights in its own {@code FusionSpec}, and a wrapped or absent hybrid has none to
     * read — and for a request without a source.
     */
    public static Optional<List<Float>> classicRequestWeights(final SearchRequest searchRequest) {
        if (Objects.isNull(searchRequest) || Objects.isNull(searchRequest.source())) {
            return Optional.empty();
        }
        SearchSourceBuilder source = searchRequest.source();
        if ((source.query() instanceof HybridQueryBuilder) == false) {
            return Optional.empty();
        }
        HybridQueryBuilder hybridQuery = (HybridQueryBuilder) source.query();
        if (Objects.nonNull(hybridQuery.fusion())) {
            return Optional.empty();
        }
        return Optional.ofNullable(hybridQuery.weights());
    }

    /**
     * This method validates whether the query object is an instance of hybrid query
     */
    public static boolean isHybridQuery(final Query query, final SearchContext searchContext) {
        if (query instanceof HybridQuery
            || (Objects.nonNull(searchContext.parsedQuery()) && searchContext.parsedQuery().query() instanceof HybridQuery)) {
            return true;
        }
        return isHybridQueryExtendedWithDlsRules(query, searchContext)
            || (Objects.nonNull(searchContext.parsedQuery())
                && isHybridQueryExtendedWithDlsRules(searchContext.parsedQuery().query(), searchContext));
    }

    /**
     * This method checks whether hybrid query is wrapped under boolean query object
     */
    public static boolean isHybridQueryWrappedInBooleanQuery(final SearchContext searchContext, final Query query) {
        if (query instanceof BooleanQuery == false) {
            return false;
        }

        BooleanQuery boolQuery = (BooleanQuery) query;
        return ((hasAliasFilter(searchContext)
            || hasNestedFieldOrNestedDocs(query, searchContext)
            || isFilteredBySearchContext(searchContext, boolQuery))
            && isWrappedHybridQuery(query)
            && boolQuery.clauses().isEmpty() == false);
    }

    /**
     * This method checks if the hybrid query is in a MUST clause with additional FILTER or MUST_NOT clauses and convert it into new boolean query
     * This format is used when inner hits are passed within the collapse parameter
     * @param booleanClauses list of clauses from the main query
     * @return query if the clauses represent a hybrid query wrapped in a boolean must clause with the rest of the clause being a filter or must_not
     */
    public static Query transformHybridQueryWrappedInBooleanMustQuery(List<BooleanClause> booleanClauses) {
        if (booleanClauses.isEmpty()) {
            return null;
        }
        HybridQuery hybridQuery = (booleanClauses.getFirst().occur() == BooleanClause.Occur.MUST
            && booleanClauses.getFirst().query() instanceof HybridQuery) ? (HybridQuery) booleanClauses.getFirst().query() : null;

        // Either the boolean query will contain a filter clause or must_not clause depending on the field present in the hit.
        // SourceCode:
        // https://github.com/opensearch-project/OpenSearch/blob/3.2/server/src/main/java/org/opensearch/action/search/ExpandSearchPhase.java#L94
        BooleanClause filterOrMustNotClause = null;
        for (BooleanClause booleanClause : booleanClauses.stream().skip(1).toList()) {
            if (booleanClause.occur() == BooleanClause.Occur.FILTER || booleanClause.occur() == BooleanClause.Occur.MUST_NOT) {
                filterOrMustNotClause = booleanClause;
                break;
            }
        }

        return createBoolQueryFromHybridQuery(hybridQuery, filterOrMustNotClause);
    }

    /**
     * This method creates bool query from the the hybrid query
     * This format is used when inner hits are passed within the collapse parameter
     * @param hybridQuery HQ from which subqueries need to be extracted
     * @param filterOrMustNotClause boolean clause which can be either filter or must_not
     * @return true if the clauses represent a hybrid query wrapped in a boolean must clause with the rest of the clauses being filters
     * {
     *     "bool": {
     *         "must": [
     *             {
     *                 "bool": {
     *                     "should" :[
     *                        //subqueries that were present in hybrid clause.
     *                     ]
     *                 }
     *             }
     *         ],
     *         "filter": [
     *             ...
     *         ]
     *     }
     * }
     */
    private static Query createBoolQueryFromHybridQuery(HybridQuery hybridQuery, BooleanClause filterOrMustNotClause) {
        if (hybridQuery != null && filterOrMustNotClause != null) {
            Collection<Query> subQueries = hybridQuery.getSubQueries();
            List<BooleanClause> clauses = new ArrayList<>();
            subQueries.forEach(subQuery -> {
                BooleanClause booleanClause = new BooleanClause(subQuery, BooleanClause.Occur.SHOULD);
                clauses.add(booleanClause);
            });
            BooleanQuery innerBooleanQuery = new BooleanQuery.Builder().add(clauses).build();
            return new BooleanQuery.Builder().add(innerBooleanQuery, BooleanClause.Occur.MUST).add(filterOrMustNotClause).build();
        }
        return null;
    }

    /**
     * This method checks whether the query object is an instance of a HybridQuery extended with DLS rules by the
     * security plugin. The security plugin returns a boolean query where the user-submitted query is preceded by
     * ConstantScoreQuery clauses.
     */
    public static boolean isHybridQueryExtendedWithDlsRules(final Query query, final SearchContext searchContext) {
        if (query instanceof BooleanQuery booleanQuery) {
            List<BooleanClause> booleanClauses = booleanQuery.clauses();
            int hybridQueryIndex = IntStream.range(0, booleanClauses.size())
                .filter(i -> booleanClauses.get(i).query() instanceof HybridQuery)
                .findFirst()
                .orElse(-1);

            if (hybridQueryIndex == -1 || booleanClauses.get(hybridQueryIndex).occur() != BooleanClause.Occur.MUST) {
                return false;
            }

            List<BooleanClause> dlsClauses = booleanClauses.subList(0, hybridQueryIndex);

            return !dlsClauses.isEmpty() && dlsClauses.stream().allMatch(clause -> {
                if (clause.query() instanceof ConstantScoreQuery && clause.occur() == BooleanClause.Occur.SHOULD) {
                    return true;
                } else if (searchContext.mapperService().hasNested()
                    && clause.query() instanceof ToChildBlockJoinQuery toChildBlockJoinQuery
                    && clause.occur() == BooleanClause.Occur.SHOULD) {
                        // security plugin may also append ToChildBlockJoinQuery
                        // https://github.com/opensearch-project/security/blob/main/src/main/java/org/opensearch/security/privileges/dlsfls/DlsRestriction.java#L88
                        return toChildBlockJoinQuery.getParentQuery() instanceof ConstantScoreQuery;
                    } else {
                        return false;
                    }
            });
        }
        return false;
    }

    /**
     * This method checks whether the query object is an instance of a hybrid query extended with DLS rules
     * by the security plugin, and wrapped in another boolean query object
     */
    public static boolean isHybridQueryExtendedWithDlsRulesAndWrappedInBoolQuery(final SearchContext searchContext, final Query query) {
        return query instanceof BooleanQuery booleanQuery
            && (hasAliasFilter(searchContext)
                || hasNestedFieldOrNestedDocs(query, searchContext)
                || isFilteredBySearchContext(searchContext, booleanQuery))
            && booleanQuery.clauses().stream().anyMatch(clause -> isHybridQueryExtendedWithDlsRules(clause.query(), searchContext));
    }

    @VisibleForTesting
    public static Query extractHybridQuery(final SearchContext searchContext, final Query query) {
        HybridQuery hybridQuery = extractHybridQuery(searchContext);
        if (query instanceof MatchNoDocsQuery) {
            // A filter that core adds to the request's query cannot match on this shard, so the whole shard query is a
            // MatchNoDocsQuery: DefaultSearchContext#buildFilteredQuery returns it for a shard that is not part of the requested slice,
            // and the rewrite returns it for an alias filter that matches no documents of this index. Keep one sub-query per
            // sub-query of the hybrid query, so the shard returns the result of a hybrid query without matches, without executing any
            // of the sub-queries.
            return new HybridQuery(Collections.nCopies(hybridQuery.getSubQueries().size(), query), hybridQuery.getQueryContext());
        }
        if (isHybridQueryExtendedWithDlsRules(query, searchContext)) {
            return HybridQuery.fromQueryExtendedWithDlsRules((BooleanQuery) query, hybridQuery, List.of());
        }
        if (isHybridQueryExtendedWithDlsRulesAndWrappedInBoolQuery(searchContext, query)) {
            List<BooleanClause> booleanClauses = ((BooleanQuery) query).clauses();
            BooleanQuery queryWithDls = booleanClauses.stream()
                .filter(clause -> isHybridQueryExtendedWithDlsRules(clause.query(), searchContext))
                .findFirst()
                .map(BooleanClause::query)
                .map(BooleanQuery.class::cast)
                .orElseThrow(
                    () -> new IllegalArgumentException("Given boolean query does not contain a HybridQuery clause with DLS rules")
                );
            List<BooleanClause> filterQueries = booleanClauses.stream()
                .filter(clause -> !isHybridQueryExtendedWithDlsRules(clause.query(), searchContext))
                .toList();
            return HybridQuery.fromQueryExtendedWithDlsRules(queryWithDls, hybridQuery, filterQueries);
        }
        if (isHybridQueryWrappedInBooleanQuery(searchContext, query)) {
            List<BooleanClause> booleanClauses = ((BooleanQuery) query).clauses();
            List<BooleanClause> filterQueries = booleanClauses.stream().skip(1).collect(Collectors.toList());
            return new HybridQuery(hybridQuery.getSubQueries(), hybridQuery.getQueryContext(), filterQueries);
        }
        return query;
    }

    /**
     * Unwraps a HybridQuery from a direct query, a nested BooleanQuery, a query extended with DLS rules, or a nested query extended with DLS rules.
     */
    private static HybridQuery extractHybridQuery(final SearchContext searchContext) {
        HybridQuery hybridQuery;
        Query query = searchContext.query();
        if (isHybridQueryExtendedWithDlsRules(query, searchContext)) {
            BooleanQuery booleanQuery = (BooleanQuery) query;
            hybridQuery = unwrapHybridQueryWrappedInSecurityDlsRules(booleanQuery);
        } else if (isHybridQueryExtendedWithDlsRulesAndWrappedInBoolQuery(searchContext, query)) {
            BooleanQuery booleanQuery = (BooleanQuery) query;
            hybridQuery = booleanQuery.clauses()
                .stream()
                .filter(clause -> isHybridQueryExtendedWithDlsRules(clause.query(), searchContext))
                .findFirst()
                .map(BooleanClause::query)
                .map(BooleanQuery.class::cast)
                .map(HybridQueryUtil::unwrapHybridQueryWrappedInSecurityDlsRules)
                .orElseThrow(() -> new IllegalArgumentException("Given query does not contain a HybridQuery clause with DLS rules"));

        } else if (isHybridQueryWrappedInBooleanQuery(searchContext, searchContext.query())) {
            // In case of nested fields and alias filter, hybrid query is wrapped under bool query and lies in the first clause.
            List<BooleanClause> booleanClauses = ((BooleanQuery) query).clauses();
            if (!(booleanClauses.getFirst().query() instanceof HybridQuery)) {
                throw new IllegalArgumentException("hybrid query must be a top level query and cannot be wrapped into other queries");
            }
            hybridQuery = (HybridQuery) booleanClauses.getFirst().query();
        } else if (Objects.isNull(query) || query instanceof HybridQuery) {
            hybridQuery = (HybridQuery) query;
        } else {
            // a filter that core adds cannot match on this shard, see extractHybridQuery(SearchContext, Query)
            hybridQuery = query instanceof MatchNoDocsQuery ? getHybridQueryFromParsedQuery(searchContext) : null;
            if (Objects.isNull(hybridQuery)) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "hybrid query cannot be executed, the query on this shard is a [%s] that wraps the hybrid query "
                            + "in a form that is not supported",
                        query.getClass().getSimpleName()
                    )
                );
            }
        }
        return hybridQuery;
    }

    private static HybridQuery unwrapHybridQueryWrappedInSecurityDlsRules(BooleanQuery booleanQuery) {
        return booleanQuery.clauses()
            .stream()
            .map(BooleanClause::query)
            .filter(clauseQuery -> clauseQuery instanceof HybridQuery)
            .map(HybridQuery.class::cast)
            .findFirst()
            .orElseThrow(() -> new IllegalArgumentException("Given boolean query does not contain a HybridQuery clause"));
    }

    public static void validateHybridQuery(final HybridQuery query) {
        for (Query innerQuery : query.getSubQueries()) {
            if (innerQuery instanceof HybridQuery) {
                throw new IllegalArgumentException("hybrid query cannot be nested in another hybrid query");
            }
        }
    }

    /**
     * Validates that hybrid query is not used with dfs_query_then_fetch search type.
     * Hybrid query score normalization runs between QUERY and FETCH phases, which is skipped when
     * dfs_query_then_fetch is used on multi-shard indexes because DFS_QUERY replaces QUERY.
     */
    public static void validateHybridQuerySearchType(final SearchType searchType) {
        if (searchType == SearchType.DFS_QUERY_THEN_FETCH) {
            throw new IllegalArgumentException(HYBRID_QUERY_DFS_SEARCH_TYPE_NOT_SUPPORTED_MESSAGE);
        }
    }

    private static boolean hasNestedFieldOrNestedDocs(final Query query, final SearchContext searchContext) {
        return searchContext.mapperService().hasNested() && new NestedHelper(searchContext.mapperService()).mightMatchNestedDocs(query);
    }

    private static boolean isWrappedHybridQuery(final Query query) {
        return query instanceof BooleanQuery
            && ((BooleanQuery) query).clauses().stream().anyMatch(clauseQuery -> clauseQuery.query() instanceof HybridQuery);
    }

    private static boolean hasAliasFilter(final SearchContext searchContext) {
        return Objects.nonNull(searchContext.aliasFilter());
    }

    /**
     * This method checks whether the boolean query is the wrapper that DefaultSearchContext#buildFilteredQuery puts around the
     * request's query: the query as the first, MUST clause, followed by FILTER clauses only, such as the slice filter. The wrapper is
     * recognised only when the parsed query of the request is itself a hybrid query, bare or extended with DLS rules, as then no other
     * component can have wrapped it into a boolean query. Alias and non-nested docs filters are recognised by the alias and nested
     * checks as well.
     */
    private static boolean isFilteredBySearchContext(final SearchContext searchContext, final BooleanQuery booleanQuery) {
        if (Objects.isNull(getHybridQueryFromParsedQuery(searchContext))) {
            return false;
        }
        List<BooleanClause> booleanClauses = booleanQuery.clauses();
        return booleanClauses.size() > 1
            && booleanClauses.getFirst().occur() == BooleanClause.Occur.MUST
            && booleanClauses.stream().skip(1).allMatch(clause -> clause.occur() == BooleanClause.Occur.FILTER);
    }

    /**
     * Returns the hybrid query of the request's parsed query, when the parsed query is a hybrid query or a hybrid query extended
     * with DLS rules by the security plugin, and null otherwise.
     */
    private static HybridQuery getHybridQueryFromParsedQuery(final SearchContext searchContext) {
        if (Objects.isNull(searchContext.parsedQuery())) {
            return null;
        }
        Query parsedQuery = searchContext.parsedQuery().query();
        if (parsedQuery instanceof HybridQuery hybridQuery) {
            return hybridQuery;
        }
        if (isHybridQueryExtendedWithDlsRules(parsedQuery, searchContext)) {
            return unwrapHybridQueryWrappedInSecurityDlsRules((BooleanQuery) parsedQuery);
        }
        return null;
    }
}
