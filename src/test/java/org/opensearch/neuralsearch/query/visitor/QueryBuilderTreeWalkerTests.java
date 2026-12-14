/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query.visitor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.Query;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.query.AbstractQueryBuilder;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.test.OpenSearchTestCase;

public class QueryBuilderTreeWalkerTests extends OpenSearchTestCase {

    public void testWalk_whenRecursiveAndNonRecursiveBuildersAreMixed_thenVisitsEachIdentityOnceInTreeOrder() {
        QueryBuilder leaf = QueryBuilders.termQuery("field", "value");
        BoolQueryBuilder recursive = QueryBuilders.boolQuery().must(leaf);
        QueryBuilder nonRecursive = new ConfigurableCompoundQueryBuilder(recursive, false);
        QueryBuilder sibling = QueryBuilders.matchAllQuery();
        BoolQueryBuilder root = QueryBuilders.boolQuery().must(nonRecursive).must(sibling);

        List<QueryBuilder> visited = new ArrayList<>();
        List<Integer> depths = new ArrayList<>();
        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            depths.add(depth);
            return QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(5, visited.size());
        assertSame(root, visited.get(0));
        assertSame(nonRecursive, visited.get(1));
        assertSame(recursive, visited.get(2));
        assertSame(leaf, visited.get(3));
        assertSame(sibling, visited.get(4));
        assertEquals(List.of(0, 1, 2, 3, 1), depths);
    }

    public void testWalk_whenConsumerSkipsChildren_thenOmitsDescendantsButVisitsSiblings() {
        QueryBuilder hiddenBySkip = QueryBuilders.termQuery("field", "inside");
        BoolQueryBuilder skippedBranch = QueryBuilders.boolQuery().must(hiddenBySkip);
        QueryBuilder sibling = QueryBuilders.termQuery("field", "sibling");
        BoolQueryBuilder root = QueryBuilders.boolQuery().must(skippedBranch).must(sibling);
        List<QueryBuilder> visited = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            return queryBuilder == skippedBranch ? QueryBuilderTreeWalker.Decision.SKIP_CHILDREN : QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(3, visited.size());
        assertSame(root, visited.get(0));
        assertSame(skippedBranch, visited.get(1));
        assertSame(sibling, visited.get(2));
        assertFalse(visited.contains(hiddenBySkip));
    }

    public void testWalk_whenConsumerStops_thenOmitsDescendantsAndLaterSiblings() {
        QueryBuilder first = QueryBuilders.termQuery("field", "first");
        QueryBuilder second = QueryBuilders.termQuery("field", "second");
        BoolQueryBuilder root = QueryBuilders.boolQuery().must(first).must(second);
        List<QueryBuilder> visited = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            return queryBuilder == first ? QueryBuilderTreeWalker.Decision.STOP : QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(2, visited.size());
        assertSame(root, visited.get(0));
        assertSame(first, visited.get(1));
    }

    public void testWalk_whenResolverProvidesHiddenChild_thenVisitsItAtNextDepth() {
        QueryBuilder root = QueryBuilders.matchAllQuery();
        QueryBuilder hiddenLeaf = QueryBuilders.termQuery("field", "hidden");
        BoolQueryBuilder hiddenChild = QueryBuilders.boolQuery().must(hiddenLeaf);
        List<QueryBuilder> visited = new ArrayList<>();
        List<Integer> depths = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            depths.add(depth);
            return QueryBuilderTreeWalker.Decision.DESCEND;
        }, queryBuilder -> queryBuilder == root ? hiddenChild : null);

        assertEquals(3, visited.size());
        assertSame(root, visited.get(0));
        assertSame(hiddenChild, visited.get(1));
        assertSame(hiddenLeaf, visited.get(2));
        assertEquals(List.of(0, 1, 2), depths);
    }

    public void testWalk_whenQueryIdentityIsReused_thenDeliversItOnce() {
        QueryBuilder shared = QueryBuilders.termQuery("field", "value");
        BoolQueryBuilder root = QueryBuilders.boolQuery().should(shared).should(shared);
        List<QueryBuilder> visited = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            return QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(2, visited.size());
        assertSame(root, visited.get(0));
        assertSame(shared, visited.get(1));
    }

    public void testWalk_whenConsumerSetsDepthPolicy_thenWalkerHonorsItsDecision() {
        QueryBuilder leaf = QueryBuilders.termQuery("field", "value");
        BoolQueryBuilder child = QueryBuilders.boolQuery().must(leaf);
        BoolQueryBuilder root = QueryBuilders.boolQuery().must(child);
        List<QueryBuilder> visited = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            return depth == 1 ? QueryBuilderTreeWalker.Decision.SKIP_CHILDREN : QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(2, visited.size());
        assertSame(root, visited.get(0));
        assertSame(child, visited.get(1));
    }

    public void testWalk_whenTreeIsDeepAndMixesVisitStyles_thenWorkStaysLinear() {
        QueryBuilder root = QueryBuilders.termQuery("field", "leaf");
        List<ConfigurableCompoundQueryBuilder> containers = new ArrayList<>();
        for (int depth = 0; depth < 50; depth++) {
            ConfigurableCompoundQueryBuilder container = new ConfigurableCompoundQueryBuilder(root, depth % 2 == 0);
            containers.add(container);
            root = container;
        }

        List<QueryBuilder> visited = new ArrayList<>();
        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            return QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals("50 containers and their leaf", 51, visited.size());
        Set<QueryBuilder> identities = Collections.newSetFromMap(new IdentityHashMap<>());
        for (QueryBuilder queryBuilder : visited) {
            assertTrue("each identity is delivered once", identities.add(queryBuilder));
        }
        for (ConfigurableCompoundQueryBuilder container : containers) {
            assertEquals("each compound builder drives or receives one visit", 1, container.visitCalls);
        }
    }

    public void testWalk_whenBuilderChangesFromAcceptOnlyToRecursiveVisit_thenConsumerSeesTheSameShape() {
        QueryBuilder acceptOnly = new ConfigurableCompoundQueryBuilder(
            QueryBuilders.boolQuery().must(QueryBuilders.termQuery("field", "value")),
            false
        );
        QueryBuilder recursive = new ConfigurableCompoundQueryBuilder(
            QueryBuilders.boolQuery().must(QueryBuilders.termQuery("field", "value")),
            true
        );

        List<String> acceptOnlyShape = observedShape(acceptOnly);
        List<String> recursiveShape = observedShape(recursive);

        assertEquals(List.of("configurable_compound@0", "bool@1", "term@2"), acceptOnlyShape);
        assertEquals("OpenSearch#23601-style recursion must not change the consumer's view", acceptOnlyShape, recursiveShape);
    }

    public void testWalk_whenDifferentConsumerRulesTraverseTheSameTree_thenTheySeeTheSameIdentities() {
        QueryBuilder root = QueryBuilders.boolQuery()
            .must(new ConfigurableCompoundQueryBuilder(QueryBuilders.termQuery("field", "nested"), false))
            .should(QueryBuilders.matchAllQuery());
        QueryBuilder absentTarget = QueryBuilders.termQuery("absent", "absent");
        List<QueryBuilder> identityRuleView = new ArrayList<>();
        List<QueryBuilder> countingRuleView = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            identityRuleView.add(queryBuilder);
            return queryBuilder == absentTarget ? QueryBuilderTreeWalker.Decision.STOP : QueryBuilderTreeWalker.Decision.DESCEND;
        });
        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            countingRuleView.add(queryBuilder);
            return QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(identityRuleView.size(), countingRuleView.size());
        for (int i = 0; i < identityRuleView.size(); i++) {
            assertSame("consumer rules must receive the same identity at position " + i, identityRuleView.get(i), countingRuleView.get(i));
        }
    }

    private static List<String> observedShape(final QueryBuilder root) {
        List<String> shape = new ArrayList<>();
        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            shape.add(queryBuilder.getWriteableName() + "@" + depth);
            return QueryBuilderTreeWalker.Decision.DESCEND;
        });
        return shape;
    }

    public void testWalk_whenRootIsNull_thenDoesNothing() {
        QueryBuilderTreeWalker.walk(null, (queryBuilder, depth) -> {
            fail("a null root must not invoke the consumer");
            return QueryBuilderTreeWalker.Decision.STOP;
        });
    }

    /** Models both child traversal styles used before and after OpenSearch#23601. */
    private static final class ConfigurableCompoundQueryBuilder extends AbstractQueryBuilder<ConfigurableCompoundQueryBuilder> {
        private final QueryBuilder child;
        private final boolean recursive;
        private int visitCalls;

        private ConfigurableCompoundQueryBuilder(final QueryBuilder child, final boolean recursive) {
            this.child = child;
            this.recursive = recursive;
        }

        @Override
        public void visit(final QueryBuilderVisitor visitor) {
            visitCalls++;
            visitor.accept(this);
            QueryBuilderVisitor childVisitor = visitor.getChildVisitor(BooleanClause.Occur.MUST);
            if (recursive) {
                child.visit(childVisitor);
            } else {
                childVisitor.accept(child);
            }
        }

        @Override
        public String getWriteableName() {
            return "configurable_compound";
        }

        @Override
        protected void doWriteTo(final StreamOutput out) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void doXContent(final XContentBuilder builder, final Params params) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        protected Query doToQuery(final QueryShardContext context) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        protected boolean doEquals(final ConfigurableCompoundQueryBuilder other) {
            return recursive == other.recursive && Objects.equals(child, other.child);
        }

        @Override
        protected int doHashCode() {
            return Objects.hash(child, recursive);
        }
    }
}
