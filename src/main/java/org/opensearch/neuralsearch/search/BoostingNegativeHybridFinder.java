/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search;

import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.lucene.search.BooleanClause;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.query.BoostingQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;
import org.opensearch.index.query.TemplateQueryBuilder;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;

import lombok.extern.log4j.Log4j2;

/**
 * Finds a classic {@code hybrid} query in the {@code negative} clause of a {@code boosting} query, at any depth of the query
 * tree, the request's own top-level hybrid included.
 *
 * <p>That clause is the one place a classic hybrid reaches a shard where the shard-side check cannot see it.
 * {@code BoostingQueryBuilder#doToQuery} builds Lucene's {@code FunctionScoreQuery.boostByQuery(positive, negative, boost)},
 * which keeps the negative query inside a {@code DoubleValuesSource} and exposes, through both its getters and its
 * {@code visit}, only the positive one. Other wrappers of a classic hybrid are left to {@code HybridQueryPhaseSearcher},
 * which sees the Lucene query the shard is about to run, including what the search pipeline's request processors did to it;
 * its javadoc lists what it refuses, and which check it runs while the cluster is mid-upgrade.
 *
 * <p>The walk:
 * <ul>
 *   <li>Stops at a fused hybrid. Its legs run as sub-searches that come through {@link HybridQuerySearchRequestFilter}
 *       again, and a classic hybrid nested in it is refused by the fused rewrite with the mixed-nesting message.</li>
 *   <li>Reads the query a {@code wrapper} or {@code template} holds as parsed JSON, without rewriting it. Neither builder
 *       hands its query to a visitor, and a template is read before its variables are substituted, so only the JSON
 *       structure counts: an object under a {@code hybrid} key with a {@code queries} member is a hybrid query, classic
 *       without a {@code fusion} member, and the {@code negative} member of an object under a {@code boosting} key is a
 *       negative clause. Content that cannot be parsed is skipped; the holder's own rewrite reports it.</li>
 *   <li>Visits every query builder once. Core's {@code visit} implementations disagree about recursing: {@code bool} calls
 *       {@code visit} on each clause, while {@code boosting} or {@code script_score} only hand each clause to
 *       {@code accept}. Each query handed to a {@link Frame} therefore waits there until either its own {@code visit} turns
 *       out to be running, which shows as a call to {@link Frame#getChildVisitor}, or the walk descends into it itself. A
 *       walk that calls {@code visit} on every accepted query would traverse each recursing builder's subtree twice, once
 *       per enclosing recursing builder, for a cost that grows with the square of the depth.</li>
 *   <li>Stops descending below {@link #MAX_DEPTH} levels of queries, and below {@link #MAX_SOURCE_DEPTH} JSON objects inside
 *       a {@code wrapper} or {@code template}.</li>
 * </ul>
 */
@Log4j2
final class BoostingNegativeHybridFinder {

    /** Deepest query level the walk looks at; the request's own query is level 0. */
    static final int MAX_DEPTH = 100;
    /** Deepest JSON object level the walk looks at inside a wrapper or template; a query level is two object levels. */
    static final int MAX_SOURCE_DEPTH = 2 * MAX_DEPTH;

    private static final String HYBRID_KEY = HybridQueryBuilder.NAME;
    private static final String HYBRID_QUERIES_KEY = "queries";
    private static final String HYBRID_FUSION_KEY = "fusion";
    private static final String BOOSTING_KEY = BoostingQueryBuilder.NAME;
    private static final String BOOSTING_POSITIVE_KEY = "positive";
    private static final String BOOSTING_NEGATIVE_KEY = "negative";
    private static final String WRAPPER_KEY = WrapperQueryBuilder.NAME;
    private static final String WRAPPER_QUERY_KEY = "query";

    private final Set<QueryBuilder> entered = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Deque<Frame> framesWithPendingQuery = new ArrayDeque<>();
    private boolean found;

    private BoostingNegativeHybridFinder() {}

    /**
     * Whether a classic hybrid sits in the negative clause of a boosting query anywhere in this query tree.
     *
     * @param query the query as submitted, before any rewrite; may be null
     */
    static boolean containsClassicHybridInBoostingNegative(final QueryBuilder query) {
        if (Objects.isNull(query)) {
            return false;
        }
        BoostingNegativeHybridFinder finder = new BoostingNegativeHybridFinder();
        finder.descendInto(query, 0, false);
        while (finder.found == false && finder.framesWithPendingQuery.isEmpty() == false) {
            finder.framesWithPendingQuery.pop().descendIntoPendingQuery();
        }
        return finder.found;
    }

    private void descendInto(final QueryBuilder query, final int depth, final boolean inNegative) {
        if (Objects.isNull(query)) {
            return;
        }
        Frame frame = new Frame(depth, inNegative);
        frame.accept(query);
        frame.descendIntoPendingQuery();
    }

    /**
     * The visitor for the queries at one position of the tree: their depth, and whether they sit in a boosting query's
     * negative clause.
     */
    private final class Frame implements QueryBuilderVisitor {
        private final int depth;
        private final boolean inNegative;
        /** The last query this frame accepted, until the walk has reached its children. */
        private QueryBuilder pendingQuery;
        /** Whether the last query this frame accepted must not be descended into. */
        private boolean stopped;

        private Frame(final int depth, final boolean inNegative) {
            this.depth = depth;
            this.inNegative = inNegative;
        }

        @Override
        public void accept(final QueryBuilder queryBuilder) {
            // A sibling accepted before this one has had its chance to start its own visit; descend into it if it did not.
            descendIntoPendingQuery();
            stopped = false;
            if (found || Objects.isNull(queryBuilder) || entered.add(queryBuilder) == false) {
                return;
            }
            if (depth > MAX_DEPTH) {
                log.debug("stopped looking for a hybrid query in a boosting negative clause at depth [{}]", depth);
                stopped = true;
                return;
            }
            if (queryBuilder instanceof HybridQueryBuilder hybridQueryBuilder) {
                if (Objects.nonNull(hybridQueryBuilder.fusion())) {
                    stopped = true;
                    return;
                }
                if (inNegative) {
                    found = true;
                    stopped = true;
                    return;
                }
                // A classic hybrid elsewhere, the request's own query included, is descended into like any other query: a
                // boosting query among its sub-queries is as hidden from the shard as anywhere else.
            }
            if (queryBuilder instanceof BoostingQueryBuilder boostingQueryBuilder) {
                // Descended into here rather than through visit, which hands both clauses out the same way.
                stopped = true;
                descendInto(boostingQueryBuilder.positiveQuery(), depth + 1, inNegative);
                descendInto(boostingQueryBuilder.negativeQuery(), depth + 1, true);
                return;
            }
            if (queryBuilder instanceof WrapperQueryBuilder wrapperQueryBuilder) {
                stopped = true;
                inspectSource(parseSource(wrapperQueryBuilder.source()), 0, inNegative);
                return;
            }
            if (queryBuilder instanceof TemplateQueryBuilder templateQueryBuilder) {
                stopped = true;
                inspectSource(templateQueryBuilder.getContent(), 0, inNegative);
                return;
            }
            pendingQuery = queryBuilder;
            framesWithPendingQuery.push(this);
        }

        @Override
        public QueryBuilderVisitor getChildVisitor(final BooleanClause.Occur occur) {
            if (found || stopped) {
                return NO_OP_VISITOR;
            }
            // The pending query's own visit is running and hands its children to the frames returned here.
            pendingQuery = null;
            return new Frame(depth + 1, inNegative);
        }

        /**
         * Runs the pending query's visit, for a query whose children the walk has not reached: one handed to {@code accept}
         * alone, or a leaf. Its first statement accepts the query again, which {@code entered} makes a no-op.
         */
        private void descendIntoPendingQuery() {
            if (Objects.isNull(pendingQuery)) {
                return;
            }
            QueryBuilder query = pendingQuery;
            pendingQuery = null;
            if (found == false) {
                query.visit(new Frame(depth, inNegative));
            }
        }
    }

    /** Walks the parsed JSON of a query a wrapper or template holds; see the class javadoc for what it recognises. */
    private void inspectSource(final Object node, final int depth, final boolean inNegative) {
        if (found || depth > MAX_SOURCE_DEPTH) {
            return;
        }
        if (node instanceof List<?> list) {
            for (Object element : list) {
                inspectSource(element, depth, inNegative);
            }
            return;
        }
        if ((node instanceof Map<?, ?>) == false) {
            return;
        }
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) node).entrySet()) {
            if (found) {
                return;
            }
            Object key = entry.getKey();
            Object value = entry.getValue();
            if (HYBRID_KEY.equals(key) && value instanceof Map<?, ?> hybrid && hybrid.containsKey(HYBRID_QUERIES_KEY)) {
                if (hybrid.containsKey(HYBRID_FUSION_KEY)) {
                    continue;
                }
                if (inNegative) {
                    found = true;
                    return;
                }
                inspectSource(hybrid.get(HYBRID_QUERIES_KEY), depth + 1, inNegative);
            } else if (BOOSTING_KEY.equals(key) && value instanceof Map<?, ?> boosting) {
                inspectSource(boosting.get(BOOSTING_POSITIVE_KEY), depth + 1, inNegative);
                inspectSource(boosting.get(BOOSTING_NEGATIVE_KEY), depth + 1, true);
            } else if (WRAPPER_KEY.equals(key)
                && value instanceof Map<?, ?> wrapper
                && wrapper.get(WRAPPER_QUERY_KEY) instanceof String s) {
                    byte[] source;
                    try {
                        source = Base64.getDecoder().decode(s);
                    } catch (IllegalArgumentException e) {
                        continue;
                    }
                    inspectSource(parseSource(source), depth + 1, inNegative);
                } else {
                    inspectSource(value, depth + 1, inNegative);
                }
        }
    }

    /** The parsed JSON of a wrapper's source, or {@code null} when it cannot be parsed. */
    private static Map<String, Object> parseSource(final byte[] source) {
        if (Objects.isNull(source)) {
            return null;
        }
        try {
            BytesReference bytes = new BytesArray(source);
            return XContentHelper.convertToMap(bytes, false, MediaTypeRegistry.xContentType(bytes)).v2();
        } catch (RuntimeException e) {
            log.debug("could not parse a wrapper query's source while looking for a hybrid query in a boosting negative clause", e);
            return null;
        }
    }
}
