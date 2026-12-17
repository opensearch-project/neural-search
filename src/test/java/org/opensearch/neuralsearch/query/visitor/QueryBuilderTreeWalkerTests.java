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
import java.util.Map;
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
import org.opensearch.neuralsearch.query.HybridFusionQueryBuilder;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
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

    public void testWalk_whenCompoundIdentityIsReused_thenItAndItsChildAreDeliveredOnce() {
        QueryBuilder child = QueryBuilders.termQuery("field", "value");
        BoolQueryBuilder shared = QueryBuilders.boolQuery().must(child);
        BoolQueryBuilder root = QueryBuilders.boolQuery().should(shared).should(shared);
        List<QueryBuilder> visited = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            return QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(3, visited.size());
        assertSame(root, visited.get(0));
        assertSame(shared, visited.get(1));
        assertSame(child, visited.get(2));
    }

    public void testWalk_whenSkippedCompoundIdentityIsReused_thenItsChildIsNeverDelivered() {
        QueryBuilder child = QueryBuilders.termQuery("field", "value");
        BoolQueryBuilder shared = QueryBuilders.boolQuery().must(child);
        BoolQueryBuilder root = QueryBuilders.boolQuery().should(shared).should(shared);
        List<QueryBuilder> visited = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            return queryBuilder == shared ? QueryBuilderTreeWalker.Decision.SKIP_CHILDREN : QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(2, visited.size());
        assertSame(root, visited.get(0));
        assertSame(shared, visited.get(1));
        assertFalse(visited.contains(child));
    }

    public void testWalk_whenRootFusionSubstituteDelegatesToSkippedOriginal_thenOriginalLegIsNotDelivered() {
        QueryBuilder leg = QueryBuilders.termQuery("field", "value");
        HybridQueryBuilder original = fusedHybrid(leg);
        HybridFusionQueryBuilder substitute = fusionSubstitute(original);
        List<QueryBuilder> visited = new ArrayList<>();
        List<Integer> depths = new ArrayList<>();

        QueryBuilderTreeWalker.walk(substitute, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            depths.add(depth);
            return queryBuilder == original ? QueryBuilderTreeWalker.Decision.SKIP_CHILDREN : QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(List.of(substitute, original), visited);
        assertEquals(List.of(0, 1), depths);
        assertFalse(visited.contains(leg));
    }

    public void testWalk_whenFusionSubstituteBelowBoostingDelegatesToSkippedOriginal_thenOriginalLegIsNotDelivered() {
        QueryBuilder leg = QueryBuilders.termQuery("field", "value");
        HybridQueryBuilder original = fusedHybrid(leg);
        HybridFusionQueryBuilder substitute = fusionSubstitute(original);
        QueryBuilder sibling = QueryBuilders.matchAllQuery();
        QueryBuilder root = QueryBuilders.boostingQuery(substitute, sibling).negativeBoost(0.5f);
        List<QueryBuilder> visited = new ArrayList<>();
        List<Integer> depths = new ArrayList<>();

        QueryBuilderTreeWalker.walk(root, (queryBuilder, depth) -> {
            visited.add(queryBuilder);
            depths.add(depth);
            return queryBuilder == original ? QueryBuilderTreeWalker.Decision.SKIP_CHILDREN : QueryBuilderTreeWalker.Decision.DESCEND;
        });

        assertEquals(List.of(root, substitute, original, sibling), visited);
        assertEquals(List.of(0, 1, 2, 1), depths);
        assertFalse(visited.contains(leg));
    }

    private static HybridQueryBuilder fusedHybrid(final QueryBuilder leg) {
        HybridQueryBuilder hybrid = new HybridQueryBuilder();
        hybrid.add(leg);
        hybrid.fusion(Map.of("window_size", 10));
        return hybrid;
    }

    private static HybridFusionQueryBuilder fusionSubstitute(final HybridQueryBuilder original) {
        return new HybridFusionQueryBuilder(
            new String[] { "1" },
            new String[] { "index" },
            new float[] { 1f },
            List.of(),
            List.of(),
            List.of(),
            original
        );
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

    public void testWalk_whenTreeIsDeepAndMixesVisitStyles_thenEachIdentityIsDeliveredOnce() {
        QueryBuilder root = QueryBuilders.termQuery("field", "leaf");
        for (int depth = 0; depth < 50; depth++) {
            root = new ConfigurableCompoundQueryBuilder(root, depth % 2 == 0);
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

        private ConfigurableCompoundQueryBuilder(final QueryBuilder child, final boolean recursive) {
            this.child = child;
            this.recursive = recursive;
        }

        @Override
        public void visit(final QueryBuilderVisitor visitor) {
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
