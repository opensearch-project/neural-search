/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query.visitor;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;

import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;

/**
 * Walks a {@link QueryBuilder} tree while insulating consumers from the different ways query builders implement
 * {@link QueryBuilder#visit(QueryBuilderVisitor)}.
 *
 * <p>Some compound builders recursively call {@code child.visit(visitor)}, while others only hand the child to
 * {@link QueryBuilderVisitor#accept(QueryBuilder)}. The walker follows both forms, but delivers each query-builder identity
 * to the consumer once. A consumer decides whether to descend into a node, skip that node's children, or stop the walk.
 *
 * <p>An optional {@link HiddenChildResolver} exposes one child that the builder's own {@code visit} does not. It is intended
 * for shapes such as a {@code neural_knn} filter or a query held by {@code wrapper}/{@code template}; it is consulted only
 * when the consumer chooses {@link Decision#DESCEND}. The resolver owns any parsing or failure policy specific to that
 * hidden child.
 *
 * <p>The walker has no depth limit. Depth starts at zero for the root and is supplied to the consumer so each use can
 * choose its own limit and what reaching that limit means.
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
        new Traversal(visitor, hiddenChildResolver).walk(root);
    }

    private static final class Traversal {
        private final Visitor visitor;
        private final HiddenChildResolver hiddenChildResolver;
        private final Map<QueryBuilder, Decision> decisions = new IdentityHashMap<>();
        private final Deque<PendingQuery> pendingQueries = new ArrayDeque<>();
        private boolean stopped;

        private Traversal(final Visitor visitor, final HiddenChildResolver hiddenChildResolver) {
            this.visitor = visitor;
            this.hiddenChildResolver = hiddenChildResolver;
        }

        private void walk(final QueryBuilder root) {
            new Frame(0).accept(root);
            drainPendingQueries();
        }

        /**
         * Descend from a child that its parent handed only to {@code accept}. The pending queue delays this until the walker
         * can tell whether the child immediately starts its own {@code visit}; in that case {@link Frame#getChildVisitor}
         * cancels the pending entry and the builder-owned recursion continues instead.
         */
        private void drainPendingQueries() {
            if (stopped) {
                return;
            }
            while (stopped == false && pendingQueries.isEmpty() == false) {
                PendingQuery pending = pendingQueries.pop();
                if (pending.cancelled) {
                    continue;
                }
                if (pending.frame.pendingQuery == pending) {
                    pending.frame.pendingQuery = null;
                }
                pending.queryBuilder.visit(new Frame(pending.depth));
            }
        }

        private final class Frame implements QueryBuilderVisitor {
            private final int depth;
            private PendingQuery pendingQuery;
            private boolean skipChildren;

            private Frame(final int depth) {
                this.depth = depth;
            }

            @Override
            public void accept(final QueryBuilder queryBuilder) {
                drainPendingQueries();
                skipChildren = false;
                if (stopped || Objects.isNull(queryBuilder)) {
                    skipChildren = true;
                    return;
                }

                Decision previousDecision = decisions.get(queryBuilder);
                if (Objects.nonNull(previousDecision)) {
                    // A query manually entered from a pending accept() calls accept(this) at the start of its own visit.
                    // Replay only the traversal decision: the consumer and hidden-child resolver already ran for it.
                    applyRepeatedDecision(previousDecision);
                    return;
                }

                Decision decision = Objects.requireNonNull(
                    visitor.visit(queryBuilder, depth),
                    "query tree visitor returned a null decision"
                );
                decisions.put(queryBuilder, decision);
                if (decision == Decision.STOP) {
                    stopped = true;
                    skipChildren = true;
                    return;
                }
                if (decision == Decision.SKIP_CHILDREN) {
                    skipChildren = true;
                    return;
                }

                QueryBuilder hiddenChild = hiddenChildResolver.resolve(queryBuilder);
                if (Objects.nonNull(hiddenChild)) {
                    new Frame(depth + 1).accept(hiddenChild);
                    drainPendingQueries();
                    if (stopped) {
                        skipChildren = true;
                        return;
                    }
                }

                pendingQuery = new PendingQuery(this, queryBuilder, depth);
                pendingQueries.push(pendingQuery);
            }

            private void applyRepeatedDecision(final Decision decision) {
                if (decision == Decision.STOP) {
                    stopped = true;
                    skipChildren = true;
                } else if (decision == Decision.SKIP_CHILDREN) {
                    skipChildren = true;
                }
            }

            @Override
            public QueryBuilderVisitor getChildVisitor(final org.apache.lucene.search.BooleanClause.Occur occur) {
                if (Objects.nonNull(pendingQuery)) {
                    pendingQuery.cancelled = true;
                    pendingQuery = null;
                }
                drainPendingQueries();
                if (stopped || skipChildren) {
                    return NO_OP_VISITOR;
                }
                return new Frame(depth + 1);
            }
        }

        private final class PendingQuery {
            private final Frame frame;
            private final QueryBuilder queryBuilder;
            private final int depth;
            private boolean cancelled;

            private PendingQuery(final Frame frame, final QueryBuilder queryBuilder, final int depth) {
                this.frame = frame;
                this.queryBuilder = queryBuilder;
                this.depth = depth;
            }
        }
    }
}
