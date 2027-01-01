/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query.visitor;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Set;

import org.apache.lucene.search.BooleanClause;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;

/**
 * Walks a {@link QueryBuilder} tree while insulating consumers from the different ways query builders implement
 * {@link QueryBuilder#visit(QueryBuilderVisitor)}.
 *
 * <p>Some compound builders recursively call {@code child.visit(visitor)}, while others only hand the child to
 * {@link QueryBuilderVisitor#accept(QueryBuilder)}. The walker enters every accepted child immediately and gives a
 * recursively continuing builder a no-op child visitor, so both forms deliver the same query-builder identities to the
 * consumer. Each identity is delivered once, at the depth of the first path that reaches it.
 *
 * <p>An optional {@link HiddenChildResolver} exposes one child that the builder's own {@code visit} does not. It is intended
 * for shapes such as a {@code neural_knn} filter or a query held by {@code wrapper}/{@code template}; it is consulted only
 * when the consumer chooses {@link Decision#DESCEND}. The resolver owns any parsing or failure policy specific to that
 * hidden child.
 *
 * <p>The walker has no depth limit. Depth starts at zero for the root and is supplied to the consumer so each use can
 * choose its own limit and what reaching that limit means.
 *
 * <p><b>Precondition:</b> the query-builder graph must be acyclic. Identity tracking prevents duplicate consumer delivery,
 * but it cannot stop a query builder that recursively calls its own {@code visit(NO_OP_VISITOR)}; parsed request query
 * trees satisfy this precondition.
 */
public final class QueryBuilderTreeWalker {

    /** What the walker should do after delivering a query to its consumer. */
    public enum Decision {
        /** Visit the query's exposed and optional hidden children. */
        DESCEND,
        /** Continue with siblings without delivering this query's children. */
        SKIP_CHILDREN,
        /** Stop delivering queries for the rest of the walk. */
        STOP
    }

    /** Receives each query-builder identity once. */
    @FunctionalInterface
    public interface Visitor {
        /**
         * @param queryBuilder the current query
         * @param depth zero for the root, increasing by one per query edge
         * @return how traversal should continue; never {@code null}
         */
        Decision visit(QueryBuilder queryBuilder, int depth);
    }

    /** Resolves one child that {@link QueryBuilder#visit(QueryBuilderVisitor)} does not expose. */
    @FunctionalInterface
    public interface HiddenChildResolver {
        /** Return the hidden child, or {@code null} when this query has none. */
        QueryBuilder resolve(QueryBuilder queryBuilder);
    }

    private static final HiddenChildResolver NO_HIDDEN_CHILD = queryBuilder -> null;

    private QueryBuilderTreeWalker() {}

    /** Walk a query tree using only children exposed by each query builder's {@code visit} implementation. */
    public static void walk(final QueryBuilder root, final Visitor visitor) {
        walk(root, visitor, NO_HIDDEN_CHILD);
    }

    /**
     * Walk a query tree, including an optional hidden child supplied for nodes whose {@code visit} omits it.
     *
     * @param root root query; {@code null} is a no-op
     * @param visitor consumer called once per query-builder identity
     * @param hiddenChildResolver resolver for a child omitted by the builder's own {@code visit}
     */
    public static void walk(final QueryBuilder root, final Visitor visitor, final HiddenChildResolver hiddenChildResolver) {
        Objects.requireNonNull(visitor, "visitor must not be null");
        Objects.requireNonNull(hiddenChildResolver, "hiddenChildResolver must not be null");
        if (Objects.isNull(root)) {
            return;
        }
        new Traversal(visitor, hiddenChildResolver).enter(root, 0);
    }

    private static final class Traversal {
        private final Visitor visitor;
        private final HiddenChildResolver hiddenChildResolver;
        private final Set<QueryBuilder> entered = Collections.newSetFromMap(new IdentityHashMap<>());
        private boolean stopped;

        private Traversal(final Visitor visitor, final HiddenChildResolver hiddenChildResolver) {
            this.visitor = visitor;
            this.hiddenChildResolver = hiddenChildResolver;
        }

        private boolean enter(final QueryBuilder queryBuilder, final int depth) {
            if (stopped || Objects.isNull(queryBuilder) || entered.add(queryBuilder) == false) {
                return false;
            }

            Decision decision = Objects.requireNonNull(visitor.visit(queryBuilder, depth), "query tree visitor returned a null decision");
            if (decision == Decision.STOP) {
                stopped = true;
                return false;
            }
            if (decision == Decision.SKIP_CHILDREN) {
                return false;
            }

            queryBuilder.visit(new CurrentQueryVisitor(queryBuilder, depth + 1));
            if (stopped == false) {
                enter(hiddenChildResolver.resolve(queryBuilder), depth + 1);
            }
            return true;
        }

        /** Drives the current query and hands each exposed child to a visitor that enters it exactly once. */
        private final class CurrentQueryVisitor implements QueryBuilderVisitor {
            private final QueryBuilder currentQuery;
            private final int childDepth;
            private boolean suppressNextChildVisitor;

            private CurrentQueryVisitor(final QueryBuilder currentQuery, final int childDepth) {
                this.currentQuery = currentQuery;
                this.childDepth = childDepth;
            }

            @Override
            public void accept(final QueryBuilder queryBuilder) {
                // QueryBuilder.visit starts by accepting itself. A builder that directly accepts a child is supported too.
                if (queryBuilder != currentQuery) {
                    suppressNextChildVisitor = enter(queryBuilder, childDepth) == false;
                }
            }

            @Override
            public QueryBuilderVisitor getChildVisitor(final BooleanClause.Occur occur) {
                if (suppressNextChildVisitor) {
                    suppressNextChildVisitor = false;
                    return NO_OP_VISITOR;
                }
                return new DirectChildVisitor(childDepth);
            }
        }

        /** Enters a direct child immediately, then suppresses that child's own continuation after the entry returns. */
        private final class DirectChildVisitor implements QueryBuilderVisitor {
            private final int depth;

            private DirectChildVisitor(final int depth) {
                this.depth = depth;
            }

            @Override
            public void accept(final QueryBuilder queryBuilder) {
                enter(queryBuilder, depth);
            }

            @Override
            public QueryBuilderVisitor getChildVisitor(final BooleanClause.Occur occur) {
                return NO_OP_VISITOR;
            }
        }
    }
}
