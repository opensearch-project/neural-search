/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.opensearch.neuralsearch.common.MinClusterVersionUtil.MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.DEFAULT_MAX_FUSION_LEG_SEARCHES;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_ENABLED;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_FAST_PATH_FETCH_BUDGET;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES_CEILING;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Function;

import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.join.ScoreMode;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.Version;
import org.opensearch.action.OriginalIndices;
import org.opensearch.action.search.MultiSearchResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchResponseSections;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.Index;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexNotFoundException;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryCoordinatorContext;
import org.opensearch.index.query.QueryRewriteContext;
import org.opensearch.index.query.Rewriteable;
import org.opensearch.index.query.TemplateQueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.ParseField;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.opensearch.script.Script;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.search.sort.NestedSortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.pipeline.SearchPipelineMetadata;
import org.opensearch.transport.client.Client;
import org.opensearch.knn.index.query.KNNQueryBuilder;
import org.opensearch.neuralsearch.ml.MLCommonsClientAccessor;
import org.opensearch.neuralsearch.search.profile.FastPathDecision;
import org.opensearch.neuralsearch.settings.NeuralSearchSettingsAccessor;
import org.opensearch.neuralsearch.stats.events.EventStatsManager;
import org.opensearch.neuralsearch.stats.events.EventStatName;
import org.opensearch.neuralsearch.search.profile.FusedCoordinatorTimings;
import org.opensearch.neuralsearch.util.TestUtils;
import org.opensearch.neuralsearch.util.NeuralSearchClusterUtil;

import lombok.SneakyThrows;

/**
 * How much a fused ({@code fusion}) hybrid query is allowed to fan out, and how much it actually does.
 *
 * <p>Two properties are pinned here, and they only make sense together:
 *
 * <ul>
 *   <li><b>Each fused hybrid fans out once.</b> A nested fused hybrid is reachable twice on the coordinator — as a leg of
 *       the enclosing query, and again in the enclosing query's Tail, which keeps the original leg builders. Executing it
 *       both times made cost {@code 2^(depth+1) - 2} leg sub-searches for a body that grows linearly, so a handful of
 *       bytes bought an exponential fan-out (and past depth ~8, core's {@code MAX_REWRITE_ROUNDS} turned it into a 500).
 *       The Tail now rewrites under a match-set marker, where a fused hybrid contributes {@code bool{should: legs}}
 *       instead of firing them: cost is linear in the hybrids the body spells out, which is what makes a static count of
 *       them meaningful.</li>
 *   <li><b>That count is capped</b> by {@code plugins.neural_search.hybrid.fusion.max_leg_searches}, per request, over
 *       every fused hybrid in the body — nested or side by side.</li>
 * </ul>
 *
 * <p>Fan-out is measured where it is paid: the number of {@code multiSearch} calls this coordinator makes while the query
 * is rewritten to completion, and the number of leg requests in each.
 */
public class HybridQueryFusedFanOutTests extends OpenSearchQueryTestCase {

    private static final String TEXT_FIELD_NAME = "field";
    private static final String INDEX_NAME = "test-index";
    /** A nested path, for the two shapes that need one: a sort's nested filter, and a [nested] query. */
    private static final String NESTED_PATH = "nested";
    private static final String MIXED_NESTING_MESSAGE =
        "a [hybrid] query without [fusion] cannot be nested in a [hybrid] query with [fusion], or the other way around; "
            + "use [fusion] on both";

    /** The cluster service the current {@link #initClusterUtil} call installed, so a test can swap only the resolver. */
    private ClusterService clusterService;

    /**
     * What a coordinator paid to rewrite one request: one entry in {@code legCountPerMultiSearch} per fan-out — the leg
     * searches one fused hybrid dispatched from its registered action, each leg run as its own search the moment it resolved
     * (see {@code FusedLegResolver}) — and the leg requests themselves, grouped the same way, for a test that needs to see what
     * the legs ran as.
     */
    private record FanOut(List<Integer> legCountPerMultiSearch, List<LegSearches> issued, QueryBuilder finalQuery) {
        int multiSearches() {
            return legCountPerMultiSearch.size();
        }

    }

    /** The leg searches one fan-out dispatched, in dispatch order. */
    private record LegSearches(List<SearchRequest> requests) {
    }

    /**
     * What every mocked leg reports as its own {@code hits.total}. The default is what a leg that was not asked to count
     * reports, which is what nearly every test here wants; a test about the leg-derived {@code hits.total} sets a capped
     * {@code gte} instead, because that is the only leg answer the rewrite can stand in for the Tail with.
     */
    private TotalHits legTotalHits;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        legTotalHits = new TotalHits(2, TotalHits.Relation.EQUAL_TO);
        initClusterUtil(null);
        ObservedSourceSizes.clear();
        // The rewrite counts the fusion technique in the EventStatsManager singleton, which another test class may or may
        // not have initialized in this JVM. Initialize it here so the class passes in any order and on its own.
        TestUtils.initializeEventStatsManager();
    }

    // ------------------------------------------------ fan-out shape ------------------------------------------------

    /**
     * The regression this class exists for: nesting must not multiply fan-out. Each depth is a chain of fused hybrids,
     * every level holding the level below plus a term leg — a body that grows by one clause per level. Before the Tail was
     * rewritten for its match set, this coordinator issued one MultiSearch per level (and the whole tree paid
     * {@code 2^(depth+1) - 2} leg searches); now the root fans out once and the nested levels are executed exactly once
     * each, as their parent's leg sub-search.
     */
    @SneakyThrows
    public void testNestedFusedHybrids_whenRewrittenToCompletion_thenCoordinatorFansOutOnce() {
        for (int depth = 1; depth <= 6; depth++) {
            FanOut fanOut = drive(request(nestedChain(depth)));
            assertEquals("depth " + depth + " must cost one MultiSearch on this coordinator", 1, fanOut.multiSearches());
            assertEquals("and it carries this hybrid's own legs, nothing more", List.of(2), fanOut.legCountPerMultiSearch());
        }
    }

    /**
     * The same, for a fused hybrid the enclosing query cannot see through as a direct leg: it sits inside a {@code bool}
     * inside the leg. The marker is carried by the rewrite context rather than applied to the leg list, so container depth
     * makes no difference — which is the reason it is a context and not a substitution at Tail-build time.
     */
    @SneakyThrows
    public void testNestedFusedHybridInsideAContainerLeg_thenCoordinatorStillFansOutOnce() {
        HybridQueryBuilder inner = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));
        QueryBuilder containerLeg = QueryBuilders.boolQuery().must(inner).filter(QueryBuilders.termQuery(TEXT_FIELD_NAME, "gate"));
        HybridQueryBuilder outer = fused(containerLeg, QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));

        FanOut fanOut = drive(request(outer));

        assertEquals(1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /**
     * What the Tail ends up matching. The nested fused hybrid is replaced by a {@code bool} of its own legs, which is the
     * set it matches: a fused hybrid compiles to {@code bool{should: Top, filter: Tail}} with no minimum_should_match, so
     * its matches are its Tail's — the union of its legs. Scores are lost and must be: this only ever appears inside the
     * enclosing Tail's non-scoring {@code filter}.
     */
    @SneakyThrows
    public void testTail_whenLegIsAFusedHybrid_thenItBecomesTheUnionOfThatLegsSubQueries() {
        MatchQueryBuilder innerMatch = new MatchQueryBuilder(TEXT_FIELD_NAME, "hello");
        QueryBuilder innerTerm = QueryBuilders.termQuery(TEXT_FIELD_NAME, "inner");
        HybridQueryBuilder inner = fused(innerMatch, innerTerm);
        QueryBuilder outerTerm = QueryBuilders.termQuery(TEXT_FIELD_NAME, "outer");

        FanOut fanOut = drive(request(fused(inner, outerTerm)));

        assertTrue("the request self-erases into the fused query", fanOut.finalQuery() instanceof HybridFusionQueryBuilder);
        BoolQueryBuilder selfErased = ((HybridFusionQueryBuilder) fanOut.finalQuery()).buildSelfErasedQuery();
        assertEquals("the Tail is the single filter clause", 1, selfErased.filter().size());
        BoolQueryBuilder tail = (BoolQueryBuilder) selfErased.filter().get(0);
        assertEquals("one Tail clause per leg", 2, tail.should().size());
        assertEquals("the non-hybrid leg is kept as itself", outerTerm, tail.should().get(1));
        BoolQueryBuilder substituted = (BoolQueryBuilder) tail.should().get(0);
        assertEquals("the nested hybrid contributes its legs", List.of(innerMatch, innerTerm), substituted.should());
        assertNull("as a plain union — no minimum_should_match to satisfy", substituted.minimumShouldMatch());
        // Counted over what executes rather than over the substitute: the substitute carries the hybrid it replaced for the
        // response phase and delegates visit() to it, so a walk of the substitute deliberately shows the user's fused
        // hybrid again (see HybridFusionQueryBuilder#originalQuery). Nothing reads that in the query phase — the budget
        // guard counts the request's own source, which core only overwrites once the rewrite has finished.
        assertEquals("and no fused hybrid is left to execute", 0, HybridQueryBuilder.countFusedLegSearches(selfErased));
    }

    /**
     * The mechanism on its own: under a match-set context a fused hybrid resolves to its legs' union without registering
     * any async action. This is the assertion that fails if the early return in {@code doRewriteFused} is dropped, whether
     * or not any Tail is built.
     */
    @SneakyThrows
    public void testFusedHybrid_whenRewrittenForItsMatchSetOnly_thenNoFanOutIsRegistered() {
        MatchQueryBuilder match = new MatchQueryBuilder(TEXT_FIELD_NAME, "hello");
        QueryBuilder term = QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw");
        HybridQueryBuilder hybrid = fused(match, term);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(hybrid), registered);

        QueryBuilder rewritten = hybrid.rewrite(MatchSetRewriteContext.wrap(coordinatorContext));

        assertEquals(new BoolQueryBuilder().should(match).should(term), rewritten);
        assertTrue("a match set costs no sub-search", registered.isEmpty());
    }

    /** The marker is not applied where no fan-out can happen, and never stacks on itself. */
    public void testMatchSetContext_whenThereIsNothingToMark_thenTheContextIsUnchanged() {
        QueryRewriteContext plainContext = mock(QueryRewriteContext.class);
        assertSame("a shard-side rewrite has no coordinator context to wrap", plainContext, MatchSetRewriteContext.wrap(plainContext));
        assertFalse(MatchSetRewriteContext.isMatchSetOnly(plainContext));

        QueryRewriteContext marked = MatchSetRewriteContext.wrap(coordinatorContext(request(fused()), new ArrayList<>()));
        assertTrue(MatchSetRewriteContext.isMatchSetOnly(marked));
        assertSame("a Tail inside a Tail is already marked", marked, MatchSetRewriteContext.wrap(marked));
    }

    // ------------------------------------------- legs resolved before the fan-out -------------------------------------------

    /**
     * The defect behind neural-search#2073, end to end on the coordinator: a leg that rewrites the way {@code neural} does
     * — registering its model call and returning a new builder — used to reach its fixpoint inside its leg sub-search, on a
     * copy, so the Tail carried the user's original and a leg that filled the window inferred again when round 2 was
     * rewritten. Now the legs are resolved once, ahead of the fan-out: the MultiSearch runs the resolved form, the Tail
     * carries the same resolved form, and the model is called exactly once over the whole rewrite to completion.
     *
     * <p>{@code window_size} is 2 and every mocked leg returns 2 hits, so the resolving leg <i>fills</i> the window — the
     * one shape where {@code legInTailForm} keeps the leg verbatim rather than materializing it, and so the one shape that
     * used to re-infer.
     */
    @SneakyThrows
    public void testTail_whenALegResolvesOnTheCoordinator_thenFanOutAndTailCarryTheResolvedLegAndItResolvesOnce() {
        ResolvingLegQueryBuilder neuralLike = new ResolvingLegQueryBuilder(TEXT_FIELD_NAME, "shoes");
        QueryBuilder lexical = termLeg();
        HybridQueryBuilder hybrid = fused(neuralLike, lexical);
        hybrid.fusion().put("window_size", 2);

        FanOut fanOut = drive(request(hybrid));

        assertEquals("one fan-out", 1, fanOut.multiSearches());
        List<SearchRequest> legSearches = fanOut.issued().get(0).requests();
        assertEquals(
            "the leg sub-search runs the resolved form, not the inferring builder",
            neuralLike.resolvedForm(),
            legSearches.get(0).source().query()
        );
        assertSame("a leg with nothing to resolve runs as written", lexical, legSearches.get(1).source().query());

        assertTrue(fanOut.finalQuery() instanceof HybridFusionQueryBuilder);
        BoolQueryBuilder selfErased = ((HybridFusionQueryBuilder) fanOut.finalQuery()).buildSelfErasedQuery();
        BoolQueryBuilder tail = (BoolQueryBuilder) selfErased.filter().get(0);
        assertEquals(
            "the leg filled the window, so the Tail keeps it as a query — the RESOLVED one",
            neuralLike.resolvedForm(),
            tail.should().get(0)
        );
        assertSame(lexical, tail.should().get(1));
        assertEquals("the model was called once for the whole request", 1, neuralLike.inferences());
    }

    /**
     * Whether the Tail materializes a short leg is read off the leg as written, not off what it resolved to. A {@code neural}
     * leg over a semantic field resolves to {@code neural_sparse}, or to a {@code nested} query over the chunks; short, either
     * is addressed by the hits it returned, as a {@code neural} leg always was. A {@code neural_sparse} leg the user wrote has
     * the same resolved shape and is kept as the real query, as it always was. Every leg returns two hits against a window of
     * ten.
     */
    @SneakyThrows
    public void testTail_whenALegResolvesToAnotherShape_thenWhetherItIsMaterializedFollowsTheLegAsWritten() {
        QueryBuilder resolvedSparse = legNamed(NeuralSparseQueryBuilder.NAME, null);
        QueryBuilder resolvedChunks = QueryBuilders.nestedQuery("chunks", legNamed(NeuralKNNQueryBuilder.NAME, null), ScoreMode.Max);
        QueryBuilder userSparse = legNamed(NeuralSparseQueryBuilder.NAME, null);
        HybridQueryBuilder hybrid = fused(
            legNamed(NeuralQueryBuilder.NAME, resolvedSparse),
            legNamed(NeuralQueryBuilder.NAME, resolvedChunks),
            userSparse
        );
        hybrid.fusion().put("window_size", 10);

        FanOut fanOut = drive(request(hybrid));

        List<SearchRequest> legSearches = fanOut.issued().get(0).requests();
        assertSame("the leg sub-search runs the resolved form", resolvedSparse, legSearches.get(0).source().query());
        assertSame(resolvedChunks, legSearches.get(1).source().query());
        BoolQueryBuilder selfErased = ((HybridFusionQueryBuilder) fanOut.finalQuery()).buildSelfErasedQuery();
        BoolQueryBuilder tail = (BoolQueryBuilder) selfErased.filter().get(0);
        QueryBuilder addressed = HybridFusionQueryBuilder.addressDocuments(INDEX_NAME, "1", "2");
        assertEquals("written as neural, resolved to neural_sparse: addressed by its hits", addressed, tail.should().get(0));
        assertEquals("written as neural, resolved to nested: addressed by its hits", addressed, tail.should().get(1));
        assertSame("written as neural_sparse: kept as the real query", userSparse, tail.should().get(2));
    }

    /**
     * The resolution is per request, not per leg type: with two inferring legs each is resolved once and both reach the
     * fan-out resolved. (Two calls in total, one per leg — the thing being pinned is that neither leg pays twice.)
     */
    @SneakyThrows
    public void testFanOut_whenSeveralLegsResolve_thenEachIsResolvedOnce() {
        ResolvingLegQueryBuilder first = new ResolvingLegQueryBuilder(TEXT_FIELD_NAME, "shoes");
        ResolvingLegQueryBuilder second = new ResolvingLegQueryBuilder(TEXT_FIELD_NAME, "boots");

        FanOut fanOut = drive(request(fused(first, second)));

        List<SearchRequest> legSearches = fanOut.issued().get(0).requests();
        assertEquals(first.resolvedForm(), legSearches.get(0).source().query());
        assertEquals(second.resolvedForm(), legSearches.get(1).source().query());
        assertEquals(1, first.inferences());
        assertEquals(1, second.inferences());
    }

    /**
     * Under the leg-preparation marker a fused hybrid stays as written and registers nothing: it is a leg of an enclosing
     * fused query, runs as its own leg sub-search's request query, and must not be fanned out on this coordinator while the
     * enclosing legs are being resolved. The assertion that fails if the early return in {@code doRewriteFused} is dropped.
     */
    @SneakyThrows
    public void testFusedHybrid_whenRewrittenAsALegBeingPrepared_thenItIsLeftAsWrittenAndNoFanOutIsRegistered() {
        HybridQueryBuilder hybrid = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg());
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(hybrid), registered);

        QueryBuilder rewritten = hybrid.rewrite(LegPreparationRewriteContext.wrap(coordinatorContext));

        assertSame("left exactly as written", hybrid, rewritten);
        assertTrue("and nothing was registered for it", registered.isEmpty());
    }

    /**
     * A nested fused hybrid, resolved as a leg of the enclosing one, still fans out exactly once — as its own leg
     * sub-search — and the enclosing Tail still reduces it to the union of its legs. The preparation step must not change
     * either count: this is the depth-1 chain of the first test, re-asserted with a resolving leg beside the nested hybrid
     * so the preparation actually has work to do on the same request.
     */
    @SneakyThrows
    public void testNestedFusedHybrid_whenASiblingLegResolves_thenTheNestedHybridStillFansOutOnceAsALeg() {
        HybridQueryBuilder inner = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg());
        ResolvingLegQueryBuilder neuralLike = new ResolvingLegQueryBuilder(TEXT_FIELD_NAME, "shoes");

        FanOut fanOut = drive(request(fused(inner, neuralLike)));

        assertEquals("this coordinator fans out once; the nested hybrid is a leg of it", 1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
        List<SearchRequest> legSearches = fanOut.issued().get(0).requests();
        assertSame(
            "the nested fused hybrid is sent as written, for its own sub-search to fan out",
            inner,
            legSearches.get(0).source().query()
        );
        assertEquals(neuralLike.resolvedForm(), legSearches.get(1).source().query());
        assertEquals(1, neuralLike.inferences());
    }

    /**
     * The request a leg is resolved against is the leg's own, not the enclosing one — pinned on the one read that differs
     * between the two: k-NN's radial rewrite ({@code max_distance}/{@code min_score}, no {@code k}) copies
     * {@code source().size()} into the builder as its {@code size}, and the sub-search's own rewrite leaves a builder whose
     * size is already set alone. The leg sub-search is sized at the window, so a radial {@code knn} leg and a radial
     * {@code neural} leg (resolved to {@code neural_knn}) are sized at the window whatever page the request asks for: none,
     * the default, one inside the window, one larger than it, or one that ends past it. That is the fused contract: where
     * k-NN reads the size, a radial leg's match set is bounded by {@code window_size}, as {@code k} bounds a {@code knn}
     * leg's. Both legs fill the window, so the Tail carries the very builders the fan-out ran.
     */
    @SneakyThrows
    public void testFanOut_whenARadialLegResolves_thenItIsSizedAtTheWindowWhateverThePage() {
        stubNeuralInference();
        Map<String, SearchSourceBuilder> pages = new LinkedHashMap<>();
        pages.put("size 0", new SearchSourceBuilder().size(0));
        pages.put("default size", new SearchSourceBuilder());
        pages.put("size inside the window", new SearchSourceBuilder().size(1));
        pages.put("size above the window", new SearchSourceBuilder().size(5));
        pages.put("page ending past the window", new SearchSourceBuilder().from(2).size(1));
        for (Map.Entry<String, SearchSourceBuilder> page : pages.entrySet()) {
            String label = page.getKey();
            HybridQueryBuilder hybrid = fused(
                KNNQueryBuilder.builder().fieldName("vec").vector(new float[] { 1f, 2f }).maxDistance(1.5f).build(),
                NeuralQueryBuilder.builder().fieldName("embedding").queryText("hello").modelId("m1").minScore(0.5f).build()
            );
            hybrid.fusion().put("window_size", 2);

            FanOut fanOut = drive(new SearchRequest(INDEX_NAME).source(page.getValue().query(hybrid)));

            List<SearchRequest> legSearches = fanOut.issued().get(0).requests();
            KNNQueryBuilder knnLeg = (KNNQueryBuilder) legSearches.get(0).source().query();
            KNNQueryBuilder neuralLeg = ((NeuralKNNQueryBuilder) legSearches.get(1).source().query()).getKnnQueryBuilder();
            assertEquals(
                String.format(Locale.ROOT, "[%s] the radial knn leg is sized at the window", label),
                Integer.valueOf(2),
                knnLeg.getSize()
            );
            assertEquals(String.format(Locale.ROOT, "[%s] and keeps its radius", label), Float.valueOf(1.5f), knnLeg.getMaxDistance());
            assertEquals(
                String.format(Locale.ROOT, "[%s] so is the resolved radial neural leg", label),
                Integer.valueOf(2),
                neuralLeg.getSize()
            );
            assertEquals(
                String.format(Locale.ROOT, "[%s] which keeps its score bound", label),
                Float.valueOf(0.5f),
                neuralLeg.getMinScore()
            );
            BoolQueryBuilder selfErased = ((HybridFusionQueryBuilder) fanOut.finalQuery()).buildSelfErasedQuery();
            BoolQueryBuilder tail = (BoolQueryBuilder) selfErased.filter().get(0);
            assertSame(
                String.format(Locale.ROOT, "[%s] the Tail carries the knn leg the fan-out ran", label),
                legSearches.get(0).source().query(),
                tail.should().get(0)
            );
            assertSame(
                String.format(Locale.ROOT, "[%s] and the neural leg the fan-out ran", label),
                legSearches.get(1).source().query(),
                tail.should().get(1)
            );
        }
    }

    /**
     * A leg that is itself a fused hybrid is left as written by the enclosing resolution and resolves its own legs in its own
     * leg sub-search, at its own window. In the enclosing Tail it contributes its legs as written ({@code matchSetQuery}),
     * and they are rewritten there under the enclosing request, so a radial leg among them takes that request's size.
     */
    @SneakyThrows
    public void testTail_whenANestedFusedLegHoldsARadialLeg_thenTheEnclosingRequestSizesItInTheTail() {
        KNNQueryBuilder radial = KNNQueryBuilder.builder().fieldName("vec").vector(new float[] { 1f, 2f }).maxDistance(1.5f).build();
        HybridQueryBuilder inner = fused(radial, termLeg());
        inner.fusion().put("window_size", 3);
        HybridQueryBuilder outer = fused(inner, termLeg());
        outer.fusion().put("window_size", 2);

        FanOut fanOut = drive(new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().size(5).query(outer)));

        assertSame("the nested hybrid runs as written", inner, fanOut.issued().get(0).requests().get(0).source().query());
        BoolQueryBuilder selfErased = ((HybridFusionQueryBuilder) fanOut.finalQuery()).buildSelfErasedQuery();
        BoolQueryBuilder nestedMatchSet = (BoolQueryBuilder) ((BoolQueryBuilder) selfErased.filter().get(0)).should().get(0);
        KNNQueryBuilder inTail = (KNNQueryBuilder) nestedMatchSet.should().get(0);
        // TODO: pre-existing behavior, not the fused contract; revisit with nested-leg resolution. The nested hybrid's own leg
        // sub-search sizes this leg at its window (3), while the enclosing Tail sizes it at the request's page (5).
        assertEquals("sized at the enclosing request's page, not at either window", Integer.valueOf(5), inTail.getSize());
    }

    /**
     * Resolving a leg parses a {@code wrapper} and renders a {@code template}, whether it is the leg or inside it, so a fused
     * hybrid one holds would run as part of its leg sub-search's own query without the request's leg sub-search budget ever
     * counting it. The leg is refused with the request-level reachability check's message, and the request fails on it
     * through {@code groupLegHits} with a 400. Nothing is dispatched for that leg; the sibling leg still runs, as beside any
     * leg that fails to resolve. Inside the leg includes a {@code knn} leg's filter, and a {@code neural} leg's filter, which
     * resolution moves into the filter of a {@code neural_knn} ({@link HybridQueryBuilder#neuralKnnFilter}).
     */
    @SneakyThrows
    public void testFanOut_whenALegHoldsAFusedHybridInAWrapperOrTemplate_thenTheLegIsRefusedAndNotDispatched() {
        stubNeuralInference();
        String fusedJson = "{\"hybrid\":{\"fusion\":{},\"queries\":[{\"match\":{\"" + TEXT_FIELD_NAME + "\":\"hello\"}}]}}";
        Map<String, Object> fusedTemplate = Map.of(
            "hybrid",
            Map.of("fusion", Map.of(), "queries", List.of(Map.of("match", Map.of(TEXT_FIELD_NAME, "hello"))))
        );
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("wrapper", new WrapperQueryBuilder(fusedJson));
        shapes.put("template", new TemplateQueryBuilder(fusedTemplate));
        shapes.put("wrapper inside a bool", QueryBuilders.boolQuery().should(new WrapperQueryBuilder(fusedJson)));
        shapes.put("template inside a bool", QueryBuilders.boolQuery().should(new TemplateQueryBuilder(fusedTemplate)));
        shapes.put(
            "wrapper in a knn leg's filter",
            KNNQueryBuilder.builder()
                .fieldName("embedding")
                .vector(new float[] { 1f, 2f })
                .k(10)
                .filter(new WrapperQueryBuilder(fusedJson))
                .build()
        );
        shapes.put(
            "wrapper in a neural leg's filter",
            NeuralQueryBuilder.builder()
                .fieldName("embedding")
                .queryText("hello")
                .modelId("m1")
                .filter(new WrapperQueryBuilder(fusedJson))
                .build()
        );
        String expected = String.format(
            Locale.ROOT,
            "[hybrid] fused-mode sub-query 0 failed: %s",
            HybridQueryBuilder.notPartOfRequestQueryMessage()
        );
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder lexical = termLeg();
            HybridQueryBuilder hybrid = fused(shape.getValue(), lexical);
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(hybrid), registered);
            when(coordinatorContext.getXContentRegistry()).thenReturn(queryParsingRegistry());
            hybrid.rewrite(coordinatorContext);
            assertEquals(String.format(Locale.ROOT, "%s: round 1 registered the fan-out", shape.getKey()), 1, registered.size());
            List<LegSearches> issued = new ArrayList<>();
            Client client = legSearchingClient(new ArrayList<>(), issued, Set.of());

            AtomicReference<Exception> failure = new AtomicReference<>();
            registered.get(0)
                .accept(
                    client,
                    ActionListener.wrap(settled -> fail(String.format(Locale.ROOT, "%s: expected a refusal", shape.getKey())), failure::set)
                );

            assertEquals(shape.getKey(), expected, failure.get().getMessage());
            assertEquals(shape.getKey(), RestStatus.BAD_REQUEST, ((OpenSearchStatusException) failure.get()).status());
            assertEquals(
                String.format(Locale.ROOT, "%s: only the sibling leg was dispatched", shape.getKey()),
                1,
                issued.get(0).requests().size()
            );
            assertSame(shape.getKey(), lexical, issued.get(0).requests().get(0).source().query());
        }
    }

    /**
     * The contrast: a leg whose resolution adds no fused leg sub-search runs. A {@code wrapper} holding another query is
     * parsed into it, a fused hybrid written as the leg is left as written, and a {@code neural} leg with a fused hybrid in
     * its filter runs as a {@code neural_knn} that declares the same leg sub-searches.
     */
    @SneakyThrows
    public void testFanOut_whenResolvingALegAddsNoFusedLegSearches_thenTheLegIsDispatched() {
        stubNeuralInference();
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("wrapper holding a match", new WrapperQueryBuilder("{\"match\":{\"" + TEXT_FIELD_NAME + "\":\"hello\"}}"));
        shapes.put("fused hybrid written as the leg", nestedChain(1));
        shapes.put(
            "neural leg with a fused hybrid in its filter",
            NeuralQueryBuilder.builder().fieldName("embedding").queryText("hello").modelId("m1").filter(nestedChain(1)).build()
        );
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            SearchRequest searchRequest = request(fused(shape.getValue(), termLeg()));
            List<Integer> legCountPerMultiSearch = new ArrayList<>();
            List<LegSearches> issued = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = fanningOutContext(searchRequest, legCountPerMultiSearch, issued, Set.of());
            when(coordinatorContext.getXContentRegistry()).thenReturn(queryParsingRegistry());

            AtomicReference<QueryBuilder> settled = new AtomicReference<>();
            Rewriteable.rewriteAndFetch(searchRequest.source().query(), coordinatorContext, ActionListener.wrap(settled::set, e -> {
                throw new AssertionError(String.format(Locale.ROOT, "%s: rewrite failed: %s", shape.getKey(), e.getMessage()), e);
            }));

            assertNotNull(String.format(Locale.ROOT, "%s: the rewrite completed", shape.getKey()), settled.get());
            assertEquals(String.format(Locale.ROOT, "%s: both legs were dispatched", shape.getKey()), List.of(2), legCountPerMultiSearch);
            assertEquals(
                String.format(Locale.ROOT, "%s: the leg as run declares what the leg as written declares", shape.getKey()),
                HybridQueryBuilder.countFusedLegSearches(shape.getValue()),
                HybridQueryBuilder.countFusedLegSearches(issued.get(0).requests().get(0).source().query())
            );
        }
    }

    /**
     * A leg that fails to resolve fails the request the way a failed leg sub-search does — same message shape, the leg's
     * own status — and before any MultiSearch is dispatched, since there is nothing correct to fan out.
     */
    @SneakyThrows
    public void testFanOut_whenALegFailsToResolve_thenTheRequestFailsNamingTheLegAndNothingIsDispatched() {
        ResolvingLegQueryBuilder failing = new ResolvingLegQueryBuilder(TEXT_FIELD_NAME, "shoes").failWith(
            new OpenSearchStatusException("model [m1] not found", RestStatus.NOT_FOUND)
        );
        HybridQueryBuilder hybrid = fused(termLeg(), failing);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        hybrid.rewrite(coordinatorContext(request(hybrid), registered));
        assertEquals("round 1 registered the fan-out", 1, registered.size());
        List<Integer> legCountPerMultiSearch = new ArrayList<>();
        List<LegSearches> issued = new ArrayList<>();
        Client client = legSearchingClient(legCountPerMultiSearch, issued, Set.of());

        AtomicReference<Exception> failure = new AtomicReference<>();
        registered.get(0).accept(client, ActionListener.wrap(settled -> fail("expected the fan-out to fail"), failure::set));

        assertNotNull("the fan-out failed", failure.get());
        assertEquals("[hybrid] fused-mode sub-query 1 failed: model [m1] not found", failure.get().getMessage());
        assertEquals(RestStatus.NOT_FOUND, ((OpenSearchStatusException) failure.get()).status());
        assertEquals(
            "the leg that resolved ran while the other was failing to — the fan-out does not wait for the slowest leg",
            List.of(1),
            legCountPerMultiSearch
        );
        assertSame("and it is the lexical leg that ran", hybrid.queries().get(0), issued.get(0).requests().get(0).source().query());
    }

    // ------------------------------------------------ the budget ------------------------------------------------

    /** The counted unit: declared legs, summed over every fused hybrid in the request, and nothing else. */
    public void testCountFusedLegSearches_countsDeclaredLegsOfEveryFusedHybrid() {
        assertEquals(0, HybridQueryBuilder.countFusedLegSearches(null));
        assertEquals("a non-hybrid query declares none", 0, HybridQueryBuilder.countFusedLegSearches(QueryBuilders.matchAllQuery()));

        HybridQueryBuilder classic = new HybridQueryBuilder();
        classic.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a")).add(QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        assertEquals("classic hybrid runs no leg sub-search at all", 0, HybridQueryBuilder.countFusedLegSearches(classic));

        assertEquals("one level, one leg per sub-query", 2, HybridQueryBuilder.countFusedLegSearches(nestedChain(1)));
        assertEquals("a chain of three pays for all three", 6, HybridQueryBuilder.countFusedLegSearches(nestedChain(3)));

        QueryBuilder siblings = QueryBuilders.boolQuery().must(nestedChain(1)).should(nestedChain(2));
        assertEquals(
            "siblings in one request are summed — the request is what fans out",
            6,
            HybridQueryBuilder.countFusedLegSearches(siblings)
        );

        QueryBuilder insideContainer = QueryBuilders.functionScoreQuery(QueryBuilders.constantScoreQuery(nestedChain(1)));
        assertEquals(
            "a hybrid inside containers that expose their children is counted",
            2,
            HybridQueryBuilder.countFusedLegSearches(insideContainer)
        );
    }

    /** {@code neural_knn} exposes nothing to {@code visit}; the count reads its filter, at any depth below it. */
    public void testCountFusedLegSearches_countsAFusedHybridInANeuralKnnFilter() {
        assertEquals(2, HybridQueryBuilder.countFusedLegSearches(neuralKnn(nestedChain(1))));
        assertEquals(6, HybridQueryBuilder.countFusedLegSearches(neuralKnn(QueryBuilders.boolQuery().should(nestedChain(3)))));
    }

    /** The ceiling is derived from the per-query leg limit, not chosen independently, and cannot be set below it. */
    public void testLegSearchBudgetSetting_isTiedToTheLegLimit() {
        assertEquals(
            HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES * HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES,
            DEFAULT_MAX_FUSION_LEG_SEARCHES
        );
        assertEquals(Integer.valueOf(DEFAULT_MAX_FUSION_LEG_SEARCHES), MAX_FUSION_LEG_SEARCHES.getDefault(Settings.EMPTY));

        Settings belowFloor = Settings.builder()
            .put(MAX_FUSION_LEG_SEARCHES.getKey(), HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES - 1)
            .build();
        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> MAX_FUSION_LEG_SEARCHES.get(belowFloor));
        assertThat(
            "a ceiling under the legs a single hybrid may declare would reject a plain fused query",
            error.getMessage(),
            containsString("must be >= " + HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES)
        );
    }

    /**
     * The budget is bounded above as well as below: the ceiling is the leg limit cubed (one more level of full nesting than
     * the default admits), it is accepted, and one past it is refused at parse time — so the setting cannot be raised to a
     * value at which it no longer bounds the fan-out.
     */
    public void testLegSearchBudgetSetting_hasAnExplicitCeiling() {
        assertEquals(DEFAULT_MAX_FUSION_LEG_SEARCHES * HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES, MAX_FUSION_LEG_SEARCHES_CEILING);

        Settings atCeiling = Settings.builder().put(MAX_FUSION_LEG_SEARCHES.getKey(), MAX_FUSION_LEG_SEARCHES_CEILING).build();
        assertEquals(Integer.valueOf(MAX_FUSION_LEG_SEARCHES_CEILING), MAX_FUSION_LEG_SEARCHES.get(atCeiling));

        for (int over : new int[] { MAX_FUSION_LEG_SEARCHES_CEILING + 1, Integer.MAX_VALUE }) {
            Settings aboveCeiling = Settings.builder().put(MAX_FUSION_LEG_SEARCHES.getKey(), over).build();
            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> MAX_FUSION_LEG_SEARCHES.get(aboveCeiling));
            assertThat(
                "a budget that can be raised without bound is not a budget",
                error.getMessage(),
                containsString("must be <= " + MAX_FUSION_LEG_SEARCHES_CEILING)
            );
        }
    }

    /**
     * Every shape the default budget admits is accepted, and settles inside core's rewrite-round budget. The widths span the
     * per-query leg limit, so the depths span the shape the default is chosen to admit —
     * {@link HybridQueryBuilder#MAX_NUMBER_OF_SUB_QUERIES} levels of full-width nesting — down to a 25-level single-leg
     * chain.
     *
     * <p>Depth is what makes the round budget interesting. Rewrite descends one level per round, and core allows
     * {@link Rewriteable#MAX_REWRITE_ROUNDS} for the whole request, so a nested fused hybrid substituted level by level
     * would spend a round per level and the deepest chain here would fail with "too many rewrite rounds" — an internal
     * error on a body inside its own declared budget. {@link #drive} runs core's loop, so that is a real failure here and
     * not a soft assertion.
     */
    @SneakyThrows
    public void testEveryShapeTheDefaultBudgetAdmits_isAcceptedAndSettlesInCoresRewriteRounds() {
        for (int width = 1; width <= HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES; width++) {
            int depth = DEFAULT_MAX_FUSION_LEG_SEARCHES / width;
            String shape = width + " legs x " + depth + " levels";
            HybridQueryBuilder query = nestedChain(depth, width);
            assertEquals(shape, depth * width, HybridQueryBuilder.countFusedLegSearches(query));
            assertTrue(shape + " must be within the budget", depth * width <= DEFAULT_MAX_FUSION_LEG_SEARCHES);

            FanOut fanOut = drive(request(query));

            assertEquals(shape + ": this coordinator fans out once", 1, fanOut.multiSearches());
            assertEquals(shape + ": carrying this level's legs only", List.of(width), fanOut.legCountPerMultiSearch());
        }
    }

    /** One over the budget is a 400 before anything is fanned out. */
    @SneakyThrows
    public void testRequestOverTheBudget_isRejectedBeforeAnyFanOut() {
        int overBudget = DEFAULT_MAX_FUSION_LEG_SEARCHES / 2 + 1;
        QueryBuilder query = nestedChain(overBudget);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

        assertThat(error.getMessage(), containsString("declares " + (2 * overBudget) + " leg sub-searches"));
        assertThat(error.getMessage(), containsString(MAX_FUSION_LEG_SEARCHES.getKey()));
        assertThat(error.getMessage(), containsString("(" + DEFAULT_MAX_FUSION_LEG_SEARCHES + ")"));
        assertTrue("rejected before the fan-out it is meant to prevent", registered.isEmpty());
    }

    /** Sibling hybrids are one budget, and the budget is the live cluster setting. */
    @SneakyThrows
    public void testBudget_readsTheLiveClusterSetting() {
        QueryBuilder siblings = QueryBuilders.boolQuery().must(nestedChain(1)).should(nestedChain(2));
        assertEquals(6, HybridQueryBuilder.countFusedLegSearches(siblings));

        initClusterUtil(Settings.builder().put(MAX_FUSION_LEG_SEARCHES.getKey(), 5).build());
        IllegalArgumentException error = expectThrows(
            IllegalArgumentException.class,
            () -> siblings.rewrite(coordinatorContext(request(siblings), new ArrayList<>()))
        );
        assertThat(error.getMessage(), containsString("declares 6 leg sub-searches"));
        assertThat("the message quotes the value in force, not the default", error.getMessage(), containsString("(5)"));

        initClusterUtil(Settings.builder().put(MAX_FUSION_LEG_SEARCHES.getKey(), 6).build());
        FanOut fanOut = drive(request(siblings));
        assertEquals("raising the setting admits the same body", 2, fanOut.multiSearches());
        assertEquals("both siblings fan out, each once", List.of(2, 2), fanOut.legCountPerMultiSearch());
    }

    // ---------------------------------------------- position guard ----------------------------------------------

    /**
     * A body's {@code query} is not the only thing core rewrites against the coordinator context: {@code post_filter},
     * aggregations, sorts, {@code rescore} and {@code highlight} are rewritten alongside it, and fused mode would fan out
     * from any of them — while the budget above counts the request's {@code query} alone, so those placements were admitted
     * at a counted budget of zero. Worse, a leg sub-search inherits the request's {@code post_filter}, so a fused hybrid
     * there is copied onto every leg it creates and re-enters the rewrite with the same body. Both are refused now, before
     * a single leg is dispatched.
     */
    @SneakyThrows
    public void testFusedHybridOutsideTheRequestQuery_isRefusedBeforeAnyFanOut() {
        Map<String, Function<HybridQueryBuilder, SearchSourceBuilder>> positions = new LinkedHashMap<>();
        positions.put("post_filter", hybrid -> requestQuery().postFilter(hybrid));
        positions.put("aggregation filter", hybrid -> requestQuery().aggregation(AggregationBuilders.filter("probe", hybrid)));
        positions.put("rescore", hybrid -> requestQuery().addRescorer(new QueryRescorerBuilder(hybrid)));
        positions.put(
            "highlight query",
            hybrid -> requestQuery().highlighter(
                new HighlightBuilder().field(new HighlightBuilder.Field(TEXT_FIELD_NAME).highlightQuery(hybrid))
            )
        );
        positions.put(
            "sort",
            hybrid -> requestQuery().sort(
                SortBuilders.fieldSort(TEXT_FIELD_NAME).setNestedSort(new NestedSortBuilder(NESTED_PATH).setFilter(hybrid))
            )
        );

        for (Map.Entry<String, Function<HybridQueryBuilder, SearchSourceBuilder>> position : positions.entrySet()) {
            SearchSourceBuilder source = position.getValue().apply(nestedChain(1));
            SearchRequest searchRequest = new SearchRequest(INDEX_NAME).source(source);
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(searchRequest, registered);

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> source.rewrite(coordinatorContext));

            assertThat(position.getKey(), error.getMessage(), containsString("must be part of the request's [query]"));
            assertThat(position.getKey() + ": the message names the way out", error.getMessage(), containsString("[bool]"));
            assertTrue(position.getKey() + ": refused before the fan-out it would have created", registered.isEmpty());
        }
    }

    /**
     * The one shape where "nothing was dispatched" does not follow from the refusal alone: a legitimate fused hybrid in the
     * {@code query} and another in {@code post_filter}. Core rewrites the {@code query} first
     * ({@code SearchSourceBuilder#rewrite}), so the legitimate one registers its fan-out before the refusal fires — which is
     * safe only because registering is not dispatching: {@link org.opensearch.index.query.Rewriteable#rewriteAndFetch} runs a
     * round's registered actions after that round's {@code rewrite} returns, so a throw inside the round discards them. That
     * round is what this pins. A refusal deferred to a later round would let the first round complete and dispatch.
     */
    @SneakyThrows
    public void testFusedHybridInTheQueryAndInPostFilter_isRefusedInTheSameRoundThatRegistered() {
        SearchSourceBuilder source = new SearchSourceBuilder().query(nestedChain(1)).postFilter(nestedChain(1));
        SearchRequest searchRequest = new SearchRequest(INDEX_NAME).source(source);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(searchRequest, registered);

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> source.rewrite(coordinatorContext));

        assertThat(error.getMessage(), containsString("must be part of the request's [query]"));
        assertEquals("the query's own fan-out was registered in the round that then threw", 1, registered.size());
    }

    /**
     * A rescore is confined to the fused window, which is the request's ranking only when the hybrid is the request's own
     * {@code query}. Composed into another query the window is a different set from what the request ranks, so the
     * confinement would silently misapply the rescore — inert over a {@code must_not}'s survivors, partial over a
     * {@code should}'s siblings, the intersection of two windows for two fused hybrids. Each such shape is refused, and
     * before any fan-out: the guard runs ahead of the leg registration, so nothing is dispatched. A top-level fused hybrid
     * with a rescore — the supported case — is admitted and fans out as usual (asserted separately below).
     */
    @SneakyThrows
    public void testFusedHybridComposedWithOtherClausesAndARescore_isRefusedBeforeAnyFanOut() {
        QueryRescorerBuilder rescorer = new QueryRescorerBuilder(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"));
        Map<String, QueryBuilder> composedPositions = new LinkedHashMap<>();
        composedPositions.put("must_not", QueryBuilders.boolQuery().mustNot(nestedChain(1)));
        composedPositions.put(
            "should sibling",
            QueryBuilders.boolQuery().should(nestedChain(1)).should(new MatchQueryBuilder(TEXT_FIELD_NAME, "phone"))
        );
        composedPositions.put("two fused hybrids", QueryBuilders.boolQuery().should(nestedChain(1)).should(nestedChain(1)));

        for (Map.Entry<String, QueryBuilder> position : composedPositions.entrySet()) {
            SearchSourceBuilder source = new SearchSourceBuilder().query(position.getValue()).addRescorer(rescorer);
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(new SearchRequest(INDEX_NAME).source(source), registered);

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> source.rewrite(coordinatorContext));

            assertThat(
                position.getKey(),
                error.getMessage(),
                containsString("only supported when the [hybrid] is the request's own [query]")
            );
            assertTrue(position.getKey() + ": refused before the fan-out it would have created", registered.isEmpty());
        }
    }

    /**
     * The supported shape the refusal above carves out: the fused hybrid is the request's own {@code query}, with a
     * rescore over it. It is admitted and fans out once — the confinement's window is exactly the request's ranking here, so
     * there is nothing to refuse.
     */
    @SneakyThrows
    public void testTopLevelFusedHybridWithARescore_isAdmittedAndFansOut() {
        SearchSourceBuilder source = new SearchSourceBuilder().query(nestedChain(1))
            .addRescorer(new QueryRescorerBuilder(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello")));
        List<Integer> legCounts = driveWholeSource(new SearchRequest(INDEX_NAME).source(source));
        assertEquals("the top-level fused hybrid with a rescore fans out once", List.of(2), legCounts);
    }

    /**
     * The same refusal when there is no {@code query} for the hybrid to be part of. A body may carry only a
     * {@code post_filter}, or only aggregations, and core rewrites those against this context all the same — so what an
     * absent query means has to be decided rather than assumed. It means refused: admitting a hybrid because nothing
     * contradicts it is how the unbounded case gets back in, and here there is no query to bound it with at all.
     */
    @SneakyThrows
    public void testFusedHybridInABodyWithNoRequestQuery_isRefusedBeforeAnyFanOut() {
        Map<String, Function<HybridQueryBuilder, SearchSourceBuilder>> bodies = new LinkedHashMap<>();
        bodies.put("post_filter only", hybrid -> new SearchSourceBuilder().postFilter(hybrid));
        bodies.put("aggregations only", hybrid -> new SearchSourceBuilder().aggregation(AggregationBuilders.filter("probe", hybrid)));

        for (Map.Entry<String, Function<HybridQueryBuilder, SearchSourceBuilder>> body : bodies.entrySet()) {
            SearchSourceBuilder source = body.getValue().apply(nestedChain(1));
            SearchRequest searchRequest = new SearchRequest(INDEX_NAME).source(source);
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(searchRequest, registered);

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> source.rewrite(coordinatorContext));

            assertThat(body.getKey(), error.getMessage(), containsString("must be part of the request's [query]"));
            assertTrue(body.getKey() + ": refused before the fan-out it would have created", registered.isEmpty());
        }
    }

    /**
     * And when the request carries no source at all — a {@code SearchRequest} may hold none, which is why every read of it in
     * core is null-checked. Same answer for the same reason: fused mode is refused rather than fanning out against a body no
     * guard can then count. Spelled with the no-argument constructor deliberately, since {@code new SearchRequest(index)}
     * installs an empty source and would exercise the absent-query case above instead.
     */
    @SneakyThrows
    public void testFusedHybrid_whenTheRequestHasNoSource_isRefusedBeforeAnyFanOut() {
        QueryBuilder query = nestedChain(1);
        SearchRequest sourceless = new SearchRequest();
        assertNull("the shape under test is a request with no body", sourceless.source());
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(sourceless, registered);

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

        assertThat(error.getMessage(), containsString("must be part of the request's [query]"));
        assertTrue("refused before any fan-out", registered.isEmpty());
    }

    /** Inside the request's query, at any depth a query builder exposes, is admitted — the shape users actually write. */
    @SneakyThrows
    public void testFusedHybridNestedInsideTheRequestQuery_isAdmitted() {
        BoolQueryBuilder inBool = QueryBuilders.boolQuery().filter(QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw")).should(nestedChain(1));

        FanOut fanOut = drive(request(inBool));

        assertEquals("a fused hybrid nested in a bool still fans out", 1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /** The shared fused-request walk makes both reachability and leg counting see a fused hybrid in a {@code neural_knn} filter. */
    @SneakyThrows
    public void testFusedHybridInANeuralKnnFilter_isCountedAndAdmitted() {
        QueryBuilder query = neuralKnn(nestedChain(1));

        assertEquals("the budget sees both fused legs", 2, HybridQueryBuilder.countFusedLegSearches(query));
        FanOut fanOut = drive(request(query));

        assertEquals("the reachability guard admits it and it fans out once", 1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /** The shared fused-request walk makes both guards see through two accept-only {@code boosting} levels. */
    @SneakyThrows
    public void testFusedHybridTwoLevelsBelowBoosting_isCountedAndAdmitted() {
        QueryBuilder inner = QueryBuilders.boostingQuery(nestedChain(1), QueryBuilders.matchAllQuery()).negativeBoost(0.5f);
        QueryBuilder query = QueryBuilders.boostingQuery(inner, QueryBuilders.matchAllQuery()).negativeBoost(0.5f);

        assertEquals("the budget sees both fused legs", 2, HybridQueryBuilder.countFusedLegSearches(query));
        FanOut fanOut = drive(request(query));

        assertEquals("the reachability guard admits it and it fans out once", 1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /**
     * "At any depth a query builder exposes" would be the whole qualification if the walk trusted the builders, and core's
     * do not agree: {@code boosting} and {@code script_score} hand their inner query to {@code accept} without recursing
     * into it, so a walk that only followed {@code visit} would see one level under either and nothing below. Both of this
     * guard's walks descend on their own instead, so those levels are counted and admitted like any other — and they have
     * to be, because the same walk is the budget counter: a level it cannot see is a level whose legs are free.
     * {@code nested}, which does recurse, is the contrast that the descent does not double-count what a builder already
     * walked.
     */
    @SneakyThrows
    public void testFusedHybridUnderAQueryThatDoesNotRecurse_isCountedAndAdmittedAtEveryDepth() {
        Map<String, Function<QueryBuilder, QueryBuilder>> containers = new LinkedHashMap<>();
        containers.put("boosting", inner -> QueryBuilders.boostingQuery(inner, QueryBuilders.matchAllQuery()).negativeBoost(0.5f));
        containers.put("script_score", inner -> QueryBuilders.scriptScoreQuery(inner, new Script("_score")));

        for (Map.Entry<String, Function<QueryBuilder, QueryBuilder>> container : containers.entrySet()) {
            assertEquals(
                container.getKey() + " exposes its immediate inner query",
                2,
                HybridQueryBuilder.countFusedLegSearches(container.getValue().apply(nestedChain(1)))
            );
            assertEquals(
                container.getKey() + " exposes nothing under that, and the walk descends for it",
                2,
                HybridQueryBuilder.countFusedLegSearches(container.getValue().apply(QueryBuilders.boolQuery().should(nestedChain(1))))
            );
            assertEquals(
                container.getKey() + ": and keeps descending, however deep the body nests below it",
                6,
                HybridQueryBuilder.countFusedLegSearches(container.getValue().apply(QueryBuilders.boolQuery().should(nestedChain(3))))
            );

            for (int depth = 1; depth <= 2; depth++) {
                QueryBuilder body = depth == 1
                    ? container.getValue().apply(nestedChain(1))
                    : container.getValue().apply(QueryBuilders.boolQuery().should(nestedChain(1)));

                FanOut fanOut = drive(request(body));

                assertEquals(container.getKey() + " at depth " + depth + ": admitted, and fans out once", 1, fanOut.multiSearches());
                assertEquals(container.getKey() + " at depth " + depth, List.of(2), fanOut.legCountPerMultiSearch());
                assertEquals(
                    container.getKey() + " at depth " + depth + ": and survives the rewrite as the enclosing query",
                    container.getKey(),
                    fanOut.finalQuery().getName()
                );
            }
        }

        assertEquals(
            "boosting exposes its negative clause too, so a fused hybrid written there is counted as well",
            4,
            HybridQueryBuilder.countFusedLegSearches(QueryBuilders.boostingQuery(nestedChain(1), nestedChain(1)).negativeBoost(0.5f))
        );

        assertEquals(
            "nested recurses on its own, and the descent does not count what it already walked twice",
            2,
            HybridQueryBuilder.countFusedLegSearches(
                QueryBuilders.nestedQuery(NESTED_PATH, QueryBuilders.boolQuery().should(nestedChain(1)), ScoreMode.Avg)
            )
        );
    }

    /**
     * The ceiling counts the request, so it has to see the whole request. A builder that exposes a child without recursing
     * into it truncates a {@code visit} walk one level below itself, and the budget reads that as an absence of legs rather
     * than as an unknown — while every leg sub-search re-roots the same walk at its own leg, where the next level is the
     * root and trivially reachable. So a chain of fused hybrids each written one level under a {@code boosting} was
     * admitted at a count of {@code 2 x width} whatever its depth and then served {@code width} leg sub-searches per level:
     * the ceiling held per nesting level instead of per request, which is the evasion this guard exists to prevent.
     * Pinned against the same chain written without the wrappers, which must count and be refused identically.
     */
    @SneakyThrows
    public void testFusedHybridChainUnderQueriesThatDoNotRecurse_isCappedLikeThePlainChain() {
        int width = HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES;
        for (int depth = 1; depth <= 6; depth++) {
            int declared = depth * width;
            assertEquals(
                "the plain chain declares one level's legs per level",
                declared,
                HybridQueryBuilder.countFusedLegSearches(nestedChain(depth, width))
            );
            assertEquals(
                "and wrapping every level in a query that does not recurse cannot change that number",
                declared,
                HybridQueryBuilder.countFusedLegSearches(boostingChain(depth, width))
            );
        }

        HybridQueryBuilder overBudget = boostingChain(DEFAULT_MAX_FUSION_LEG_SEARCHES / width + 1, width);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        IllegalArgumentException error = expectThrows(
            IllegalArgumentException.class,
            () -> overBudget.rewrite(coordinatorContext(request(overBudget), registered))
        );
        assertThat(error.getMessage(), containsString("declares " + (DEFAULT_MAX_FUSION_LEG_SEARCHES + width) + " leg sub-searches"));
        assertTrue("refused before the first level was dispatched", registered.isEmpty());

        FanOut atTheCeiling = drive(request(boostingChain(DEFAULT_MAX_FUSION_LEG_SEARCHES / width, width)));
        assertEquals("the deepest chain the ceiling admits still fans out once from this coordinator", 1, atTheCeiling.multiSearches());
        assertEquals(List.of(width), atTheCeiling.legCountPerMultiSearch());
    }

    /**
     * The same evasion in the shape that made it worth a guard rather than a note: every leg of every level wrapped, so the
     * body's fan-out grows as {@code width + width² + … + width^depth} while a truncated count stayed at
     * {@code width + width²} — four levels of four legs read 20 and served 340. Counted in full now, so the ceiling refuses
     * it at the depth it stops being affordable.
     */
    @SneakyThrows
    public void testBranchingFusedHybridsUnderQueriesThatDoNotRecurse_areCountedInFull() {
        assertEquals(4, HybridQueryBuilder.countFusedLegSearches(branchingChain(1, 4)));
        assertEquals(20, HybridQueryBuilder.countFusedLegSearches(branchingChain(2, 4)));
        assertEquals("the depth that read 20 and served 84", 84, HybridQueryBuilder.countFusedLegSearches(branchingChain(3, 4)));
        assertEquals("and the one that read 20 and served 340", 340, HybridQueryBuilder.countFusedLegSearches(branchingChain(4, 4)));

        HybridQueryBuilder branching = branchingChain(3, 4);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        IllegalArgumentException error = expectThrows(
            IllegalArgumentException.class,
            () -> branching.rewrite(coordinatorContext(request(branching), registered))
        );
        assertThat(error.getMessage(), containsString("declares 84 leg sub-searches"));
        assertTrue("refused before any of it was dispatched", registered.isEmpty());
    }

    /**
     * A {@code template} query is the other builder that carries a whole query without exposing it: it holds an unparsed
     * map, and unlike {@code wrapper} it returns the builder it parses <i>without</i> rewriting it, so a fused hybrid
     * inside one reaches this guard a rewrite round later. The request's {@code source()} still holds the {@code template}
     * then — core installs the rewritten source only once the whole loop has finished — so the hybrid is unreachable, and
     * uncounted for the same reason, which is what makes refusing it the fail-closed answer rather than a lost shape.
     */
    @SneakyThrows
    public void testFusedHybridInsideATemplateQuery_isRefusedAndWasNeverCounted() {
        TemplateQueryBuilder template = new TemplateQueryBuilder(
            Map.of("hybrid", Map.of("queries", List.of(Map.of("match_all", Map.of())), "fusion", fusionConfig()))
        );
        assertEquals(
            "a template carries its inner query as a map, which no walk can count",
            0,
            HybridQueryBuilder.countFusedLegSearches(template)
        );

        HybridQueryBuilder parsedOutOfTheTemplate = nestedChain(1);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(template), registered);

        IllegalArgumentException error = expectThrows(
            IllegalArgumentException.class,
            () -> parsedOutOfTheTemplate.rewrite(coordinatorContext)
        );

        assertThat(error.getMessage(), containsString("must be part of the request's [query]"));
        assertThat("the message names the carriers that can hide it", error.getMessage(), containsString("[template]"));
        assertTrue("refused before any fan-out", registered.isEmpty());
    }

    /**
     * A fused hybrid that is a leg of another one stays admissible: its leg sub-search carries it as that request's own
     * query, which is where the guard looks. Pinned separately because a guard reading only the original request would
     * refuse every nested fused hybrid instead — the shape this class's first test exists for.
     */
    @SneakyThrows
    public void testLegSubSearch_carriesItsLegAsItsOwnQuery_soANestedFusedLegIsStillAdmitted() {
        HybridQueryBuilder outer = nestedChain(2);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        outer.rewrite(coordinatorContext(request(outer), registered));
        assertEquals("the outer hybrid fans out once", 1, registered.size());

        List<SearchRequest> legSearches = new ArrayList<>();
        Client client = mock(Client.class);
        // the legs never answer: only what each leg is dispatched as is under test
        doAnswer(invocation -> legSearches.add(invocation.getArgument(0))).when(client).search(any(), any());
        registered.getFirst().accept(client, ActionListener.wrap(response -> {}, e -> fail("leg fan-out failed: " + e.getMessage())));

        SearchRequest legRequest = legSearches.getFirst();
        assertTrue("the inner fused hybrid is its leg request's query", legRequest.source().query() instanceof HybridQueryBuilder);

        List<BiConsumer<Client, ActionListener<?>>> legRegistered = new ArrayList<>();
        legRequest.source().query().rewrite(coordinatorContext(legRequest, legRegistered));

        assertEquals("and it fans out its own legs from there", 1, legRegistered.size());
    }

    /**
     * A {@code neural} leg whose filter is a fused hybrid runs resolved, as a {@code neural_knn}, which unlike the
     * {@code neural} exposes nothing to {@code visit}. Its leg sub-search's own rewrite must still find the hybrid in the
     * request's query, admit it and fan out its legs, as it did when the sub-search carried the {@code neural}.
     */
    @SneakyThrows
    public void testLegSubSearch_whenANeuralLegsFilterIsAFusedHybrid_thenTheResolvedLegStillAdmitsIt() {
        stubNeuralInference();
        HybridQueryBuilder inFilter = nestedChain(1);
        HybridQueryBuilder outer = fused(
            NeuralQueryBuilder.builder().fieldName("embedding").queryText("hello").modelId("m1").filter(inFilter).build(),
            termLeg()
        );
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        outer.rewrite(coordinatorContext(request(outer), registered));

        List<SearchRequest> legSearches = new ArrayList<>();
        Client client = mock(Client.class);
        // the legs never answer: only what each leg is dispatched as is under test
        doAnswer(invocation -> legSearches.add(invocation.getArgument(0))).when(client).search(any(), any());
        registered.getFirst()
            .accept(
                client,
                ActionListener.wrap(response -> {}, e -> fail(String.format(Locale.ROOT, "leg fan-out failed: %s", e.getMessage())))
            );

        SearchRequest neuralLegRequest = legSearches.getFirst();
        assertTrue("the neural leg ran resolved", neuralLegRequest.source().query() instanceof NeuralKNNQueryBuilder);
        NeuralKNNQueryBuilder resolved = (NeuralKNNQueryBuilder) neuralLegRequest.source().query();
        assertSame("with the fused hybrid as written as its filter", inFilter, resolved.getKnnQueryBuilder().getFilter());

        List<BiConsumer<Client, ActionListener<?>>> legRegistered = new ArrayList<>();
        resolved.rewrite(coordinatorContext(neuralLegRequest, legRegistered));

        assertEquals("the leg sub-search admits the hybrid and fans out its legs", 1, legRegistered.size());
    }

    // ------------------------------------------------ kill switch ------------------------------------------------

    /**
     * An operator can turn fused mode off, and a query carrying a {@code fusion} block on a cluster that has is refused
     * before anything is fanned out. The message has to name the setting: it is the only thing the user can act on, and
     * nothing about their query is wrong.
     */
    @SneakyThrows
    public void testFusedMode_whenTurnedOffByClusterSetting_isRejectedBeforeAnyFanOut() {
        initClusterUtil(Settings.builder().put(HYBRID_FUSION_ENABLED.getKey(), false).build());
        QueryBuilder query = nestedChain(1);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

        assertThat(
            "the one thing the user can act on is the setting key",
            error.getMessage(),
            containsString(HYBRID_FUSION_ENABLED.getKey())
        );
        assertThat(error.getMessage(), containsString("is turned off on this cluster"));
        assertThat("and the alternative that works today", error.getMessage(), containsString("use classic hybrid"));
        assertTrue("refused before a fan-out the cluster switched off", registered.isEmpty());
    }

    /**
     * Cluster settings that cannot be read resolve to the setting's own default, which is on. That is the same value a
     * cluster with nothing configured resolves, so an unreadable settings object fans out exactly where a cluster that
     * never touched the switch does — there is no second, hidden default on this path.
     */
    @SneakyThrows
    public void testFusedMode_whenClusterSettingsCannotBeRead_thenItFansOut() {
        initClusterUtilWithoutClusterSettings();

        FanOut fanOut = drive(request(nestedChain(1)));

        assertEquals(1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /**
     * When the cluster is both switched off and lagging, the switch is what the user is told about. Pins the order of the
     * two refusals: the version message tells them to upgrade nodes, which is the wrong errand for a feature they never
     * turned on — and the one they would still have to run afterwards.
     */
    @SneakyThrows
    public void testFusedMode_whenTurnedOffOnALaggingCluster_thenTheSettingRefusalWins() {
        initClusterUtil(Settings.builder().put(HYBRID_FUSION_ENABLED.getKey(), false).build(), Version.V_3_9_0);
        QueryBuilder query = nestedChain(1);
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), new ArrayList<>());

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

        assertThat(error.getMessage(), containsString(HYBRID_FUSION_ENABLED.getKey()));
        assertThat("the upgrade errand is the wrong one to send them on", error.getMessage(), not(containsString("or later")));
    }

    /**
     * The switch is read above the {@code SearchRequest} cast, like the version refusal and for the same reason:
     * {@code _explain} and {@code _validate/query} rewrite on the coordinator with a non-search request and are dispatched
     * still fused, so a cluster that has turned the switch off must refuse them too.
     */
    @SneakyThrows
    public void testFusedMode_whenTurnedOffAndTheRequestIsNotASearch_thenItIsStillRefused() {
        initClusterUtil(Settings.builder().put(HYBRID_FUSION_ENABLED.getKey(), false).build());
        QueryBuilder query = nestedChain(1);
        QueryCoordinatorContext coordinatorContext = mock(QueryCoordinatorContext.class);
        when(coordinatorContext.convertToCoordinatorContext()).thenReturn(coordinatorContext);
        when(coordinatorContext.getSearchRequest()).thenReturn(mock(org.opensearch.action.IndicesRequest.class));

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

        assertThat(error.getMessage(), containsString(HYBRID_FUSION_ENABLED.getKey()));
    }

    /**
     * Below the match-set short-circuit, though. A fused hybrid rewritten for its match set only is a leg of an enclosing
     * fused query whose own rewrite already passed the switch — it is contributing what its legs match to that query's
     * Tail, not entering fused mode itself, so refusing here would fail a request the cluster did admit.
     */
    @SneakyThrows
    public void testFusedMode_whenTurnedOffAndOnlyTheMatchSetIsWanted_thenItStillContributes() {
        initClusterUtil(Settings.builder().put(HYBRID_FUSION_ENABLED.getKey(), false).build());
        MatchQueryBuilder match = new MatchQueryBuilder(TEXT_FIELD_NAME, "hello");
        QueryBuilder term = QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw");
        HybridQueryBuilder hybrid = fused(match, term);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(hybrid), registered);

        QueryBuilder rewritten = hybrid.rewrite(MatchSetRewriteContext.wrap(coordinatorContext));

        assertEquals(new BoolQueryBuilder().should(match).should(term), rewritten);
        assertTrue(registered.isEmpty());
    }

    /**
     * And below the round-2 short-circuit, so a flip landing between the two rounds cannot strand a request whose legs
     * have already run. The switch is a dynamic setting read per rewrite, so this is reachable: it turns off while the
     * fan-out is in flight.
     */
    @SneakyThrows
    public void testFusedMode_whenTurnedOffAfterRoundOne_thenRoundTwoStillCompletes() {
        MatchQueryBuilder match = new MatchQueryBuilder(TEXT_FIELD_NAME, "hello");
        QueryBuilder term = QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw");
        HybridQueryBuilder hybrid = fused(match, term);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryBuilder afterRoundOne = hybrid.rewrite(coordinatorContext(request(hybrid), registered));
        assertEquals("round 1 fanned out while the switch was still on", 1, registered.size());
        registered.getFirst()
            .accept(
                legSearchingClient(new ArrayList<>(), new ArrayList<>(), Set.of()),
                ActionListener.wrap(response -> {}, e -> fail("leg fan-out failed: " + e.getMessage()))
            );

        initClusterUtil(Settings.builder().put(HYBRID_FUSION_ENABLED.getKey(), false).build());
        QueryBuilder roundTwo = afterRoundOne.rewrite(coordinatorContext(request(hybrid), new ArrayList<>()));

        assertFalse("round 2 hands over the query the legs already paid for", roundTwo instanceof HybridQueryBuilder);
    }

    /** Nothing configured: the default is on, and it fans out. */
    @SneakyThrows
    public void testFusedMode_whenNothingIsConfigured_thenItFansOut() {
        initClusterUtil(null);

        FanOut fanOut = drive(request(nestedChain(1)));

        assertEquals(1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /** Switched on explicitly, which is the same as the default: it fans out. */
    @SneakyThrows
    public void testFusedMode_whenTurnedOnExplicitly_thenItFansOut() {
        initClusterUtil(Settings.builder().put(HYBRID_FUSION_ENABLED.getKey(), true).build());

        FanOut fanOut = drive(request(nestedChain(1)));

        assertEquals(1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /**
     * The shape of the switch itself. On by default is what ships the feature to every cluster, and dynamic is what makes
     * it a kill switch — an operator who has to restart nodes to turn it off does not have one.
     */
    public void testFusedModeSetting_isOnByDefaultAndDynamic() {
        assertEquals("plugins.neural_search.hybrid.fusion.enabled", HYBRID_FUSION_ENABLED.getKey());
        assertTrue("fused mode ships on", HYBRID_FUSION_ENABLED.getDefault(Settings.EMPTY));
        assertTrue("and has to be flippable without a restart, in both directions", HYBRID_FUSION_ENABLED.isDynamic());
    }

    // ---------------------------------------------- version guard ----------------------------------------------

    /**
     * Fused mode on a cluster that cannot run round 2 everywhere is refused before anything is fanned out. Round 2 is a
     * {@code hybrid_fusion} query, a type a node predating fused mode cannot resolve at all — it fails deserializing the
     * shard request, and a shard failure under the default {@code allow_partial_search_results} is a 200 with those shards'
     * documents silently missing. So the cost of being wrong here is a wrong answer, not an error.
     */
    @SneakyThrows
    public void testFusedMode_whenAnyNodeIsBelowTheMinimumVersion_isRejectedBeforeAnyFanOut() {
        initClusterUtil(null, Version.V_3_9_0);
        QueryBuilder query = nestedChain(1);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

        assertThat(
            error.getMessage(),
            containsString("on version [" + MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY + "] or later")
        );
        assertThat("the message quotes what the cluster actually is", error.getMessage(), containsString("is [" + Version.V_3_9_0 + "]"));
        assertTrue("refused before the fan-out whose results no node could be asked to fuse", registered.isEmpty());
    }

    /**
     * The boundary is inclusive: a cluster exactly at the minimum runs fused mode. Spelled as the literal rather than as
     * {@code MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY} so it pins the version fused mode ships in — against
     * the constant this assertion holds by construction and a bump would go unnoticed.
     */
    @SneakyThrows
    public void testFusedMode_whenEveryNodeIsExactlyAtTheMinimumVersion_thenItFansOut() {
        initClusterUtil(null, Version.V_3_10_0);

        FanOut fanOut = drive(request(nestedChain(1)));

        assertEquals(1, fanOut.multiSearches());
        assertEquals(List.of(2), fanOut.legCountPerMultiSearch());
    }

    /**
     * The constant itself, not the gate built on it. Every mixed-cluster protection fused mode has — the coordinator's
     * refusal, and the {@code fusion} presence flag {@code HybridQueryBuilder#doWriteTo} writes on the shard wire — is
     * only as good as {@code MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY} naming a release that actually
     * contains fused mode. A node below the constant that still passed the gate could not resolve {@code hybrid_fusion}
     * or {@code hybrid_fused_window_guard}, and — because the presence flag is written whether or not the query uses
     * fused mode — could not read a plain classic {@code hybrid} off the wire either.
     *
     * <p>Fused mode shipped in 3.10.0, so the constant now names a released version and {@code Version.CURRENT} is
     * legitimately ahead of it. What is left to hold is that the constant does not move, and it is worth holding because
     * it is wrong in both directions: raising it refuses fused mode on 3.10 nodes that can run it, and lowering it admits
     * nodes with no fused-mode code to a wire that carries the presence flag. A constant ahead of
     * {@code Version.CURRENT} is the degenerate case of raising it — no node in the cluster can pass a gate naming a
     * version that does not exist yet, so fused mode would be refused everywhere.
     */
    public void testFusedModeMinimumVersion_namesTheReleaseThatShippedFusedMode() {
        assertFalse(
            "["
                + MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY
                + "] is ahead of the version under development ["
                + Version.CURRENT
                + "], so no node could pass the gate and fused mode would be refused everywhere",
            MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY.after(Version.CURRENT)
        );
        assertEquals(
            "fused mode shipped in 3.10.0, so this gate is frozen: raising it refuses fused mode on 3.10 nodes that can "
                + "run it, and lowering it admits nodes that cannot read the fusion presence flag",
            Version.V_3_10_0,
            MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY
        );
    }

    /**
     * The refusal sits above the {@code SearchRequest} cast on purpose. {@code _explain} and {@code _validate/query} rewrite
     * on the coordinator with an {@code ExplainRequest}/{@code ValidateQueryRequest} and are then dispatched <i>still
     * fused</i> to the node holding the document — where the {@code fusion} field is gated off the wire, so an old node
     * answers for a classic hybrid instead. Refusing below the cast would leave that shape silently wrong.
     */
    @SneakyThrows
    public void testFusedMode_whenTheRequestIsNotASearch_thenItIsStillRefusedOnALaggingCluster() {
        initClusterUtil(null, Version.V_3_9_0);
        QueryBuilder query = nestedChain(1);
        QueryCoordinatorContext coordinatorContext = mock(QueryCoordinatorContext.class);
        when(coordinatorContext.convertToCoordinatorContext()).thenReturn(coordinatorContext);
        when(coordinatorContext.getSearchRequest()).thenReturn(mock(org.opensearch.action.IndicesRequest.class));

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

        assertThat(error.getMessage(), containsString("requires all nodes in the cluster to be on version"));
    }

    // ------------------------------------------- request-shape refusals -------------------------------------------

    /**
     * Where the request-shape refusal sits. {@code CandidateScope.from} runs ahead of everything that resolves index
     * metadata — the fusion-config lookup reads the targeted indices' default pipelines, the window ceiling reads their
     * {@code max_result_window} — because a literal {@code cluster:index} expression dies in that resolution with
     * {@code no such index}, a message that says nothing about fused mode. This models resolution failing exactly there and
     * asserts fused mode's own explanation is what the user gets.
     */
    @SneakyThrows
    public void testCrossClusterRequest_isRefusedBeforeIndexMetadataIsResolved() {
        initClusterUtilWhereIndexResolutionFails();
        QueryBuilder query = nestedChain(1);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        SearchRequest crossCluster = new SearchRequest(INDEX_NAME, "remote-cluster:" + INDEX_NAME).source(
            new SearchSourceBuilder().query(query)
        );

        IllegalArgumentException error = expectThrows(
            IllegalArgumentException.class,
            () -> query.rewrite(coordinatorContext(crossCluster, registered))
        );

        assertThat(error.getMessage(), containsString("does not support [cross-cluster search]"));
        assertTrue("refused before any leg is fanned out", registered.isEmpty());

        // Non-vacuity: with resolution failing the same way, a request that gets past this refusal really does reach it and
        // die there — so the assertion above is about ordering, not about resolution being unreachable in this harness.
        QueryBuilder localOnly = nestedChain(1);
        SearchRequest localRequest = request(localOnly);
        expectThrows(IndexNotFoundException.class, () -> localOnly.rewrite(coordinatorContext(localRequest, new ArrayList<>())));
    }

    /**
     * A rescore over a fused hybrid settles normally, and a fused hybrid <i>inside</i> the rescore query never reaches
     * confinement at all.
     *
     * <p>Confinement is installed while core rewrites the request's <i>query</i>, strictly before it snapshots the rescorer
     * list ({@link FusedRescoreScope}). A fused hybrid living in the rescore query rewrites during that snapshot instead, so
     * its own installation would write into a list core has already read past: its placeholders could never be visited, and
     * {@link FusedRescoreScope#requireReachedTheExecutedRequest} would turn that into a server error <i>after</i> the legs
     * had run. It does not get that far — the position guard refuses the shape from the body, before any fan-out, which is
     * what keeps that fail-closed path out of reach through this entry point. Pinned here because it is the one placement
     * whose refusal this class depends on rather than merely shares.
     */
    @SneakyThrows
    public void testFusedHybridInsideARescoreQuery_neverReachesConfinement() {
        HybridQueryBuilder hybrid = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));
        SearchSourceBuilder source = new SearchSourceBuilder().query(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"))
            .addRescorer(new QueryRescorerBuilder(hybrid));
        SearchRequest searchRequest = new SearchRequest(INDEX_NAME).source(source);
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(searchRequest, registered);

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> source.rewrite(coordinatorContext));

        assertThat(error.getMessage(), containsString("must be part of the request's [query]"));
        assertTrue("refused before the fan-out whose window could never be applied", registered.isEmpty());

        // The placement that is supported, and what this class is about: the same hybrid as the request's query, with a
        // rescore over it, fans out and settles — so what the refusal above rules out is where the hybrid sits, nothing else
        // about a body that carries both a fused hybrid and a rescore.
        HybridQueryBuilder asTheQuery = fused(
            new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"),
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw")
        );
        List<Integer> legCounts = driveWholeSource(
            new SearchRequest(INDEX_NAME).source(
                new SearchSourceBuilder().query(asTheQuery)
                    .addRescorer(new QueryRescorerBuilder(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello")))
            )
        );
        assertEquals(List.of(2), legCounts);
    }

    /** Scoped to fused mode: classic hybrid is answered by every version that can parse it, and stays version-free. */
    @SneakyThrows
    public void testClassicHybrid_onTheSameLaggingCluster_isUnaffected() {
        initClusterUtil(null, Version.V_3_9_0);
        HybridQueryBuilder classic = new HybridQueryBuilder();
        classic.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"));
        classic.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();

        QueryBuilder rewritten = classic.rewrite(coordinatorContext(request(classic), registered));

        assertNotNull(rewritten);
        assertTrue("classic hybrid does not fan out at all", registered.isEmpty());
    }

    // -------------------------------------------- soft-timeout reporting --------------------------------------------

    /**
     * The wiring the response's {@code timed_out} depends on: a leg that came back truncated has to be published out of the
     * fan-out callback. Driven through core's own rewrite so it is the real callback doing the publishing, not a stub.
     */
    @SneakyThrows
    public void testLegFanOut_whenALegWasTruncated_thenItIsPublishedOnce() {
        HybridQueryBuilder hybrid = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));
        List<Boolean> published = new ArrayList<>();
        hybrid.legTimeoutConsumer(published::add);

        drive(request(hybrid), Set.of(1));

        assertEquals("published exactly once, when the fan-out came back", 1, published.size());
        assertEquals("and it says the candidate set fusion was given is short", List.of(true), published);
    }

    /** The normal case has to be published too, and as {@code false}: a merger's OR is what turns that into nothing. */
    @SneakyThrows
    public void testLegFanOut_whenEveryLegCompleted_thenNothingIsClaimed() {
        HybridQueryBuilder hybrid = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));
        List<Boolean> published = new ArrayList<>();
        hybrid.legTimeoutConsumer(published::add);

        drive(request(hybrid));

        assertEquals(List.of(false), published);
    }

    /** Which leg was cut short makes no difference to the answer: the window is short either way. */
    @SneakyThrows
    public void testLegFanOut_whenTheFirstLegWasTruncated_thenItIsPublishedTheSameWay() {
        HybridQueryBuilder hybrid = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));
        List<Boolean> published = new ArrayList<>();
        hybrid.legTimeoutConsumer(published::add);

        drive(request(hybrid), Set.of(0));

        assertEquals(List.of(true), published);
    }

    /**
     * Reported whether or not the request asked to be profiled — no {@code legProfileConsumer} is attached here, and the
     * timings object the flag is read off is built regardless. This is the property that makes a truncated leg part of the
     * answer rather than part of the instrumentation.
     */
    @SneakyThrows
    public void testLegFanOut_whenTheRequestIsNotProfiled_thenATruncatedLegIsStillPublished() {
        HybridQueryBuilder hybrid = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));
        List<Boolean> published = new ArrayList<>();
        hybrid.legTimeoutConsumer(published::add);

        drive(request(hybrid), Set.of(0, 1));

        assertNull("nothing is collecting leg profile trees", hybrid.legProfileConsumer());
        assertEquals(List.of(true), published);
    }

    /** No consumer attached is the request that cannot time out, and the fan-out must not care that nobody is listening. */
    @SneakyThrows
    public void testLegFanOut_whenNoTimeoutConsumerIsAttached_thenATruncatedLegChangesNothing() {
        HybridQueryBuilder hybrid = fused(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw"));

        FanOut fanOut = drive(request(hybrid), Set.of(0));

        assertNull(hybrid.legTimeoutConsumer());
        assertEquals("the fan-out is unchanged", List.of(2), fanOut.legCountPerMultiSearch());
    }

    /** A hybrid without [fusion] as a leg of a fused hybrid is a 400 before anything is fanned out, at any depth. */
    @SneakyThrows
    public void testFusedMode_whenHybridWithoutFusionIsNestedAtAnyDepth_thenRejectedBeforeAnyFanOut() {
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("as a leg", fused(classic(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg()), termLeg()));
        shapes.put(
            "inside a bool in a leg",
            fused(QueryBuilders.boolQuery().must(classic(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg())), termLeg())
        );
        shapes.put(
            "below a nested fused hybrid",
            fused(fused(classic(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg()), termLeg()), termLeg())
        );
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder query = shape.getValue();
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

            assertEquals(shape.getKey(), MIXED_NESTING_MESSAGE, error.getMessage());
            assertTrue(shape.getKey() + ": rejected before any fan-out", registered.isEmpty());
        }
    }

    /** A fused hybrid below a hybrid without [fusion] is a 400 from the outer rewrite, before the inner one can run. */
    @SneakyThrows
    public void testClassicMode_whenFusedHybridIsNestedAtAnyDepth_thenRejectedBeforeAnyFanOut() {
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("as a sub-query", classic(nestedChain(1), termLeg()));
        shapes.put("inside a bool in a sub-query", classic(QueryBuilders.boolQuery().must(nestedChain(1)), termLeg()));
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder query = shape.getValue();
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

            assertEquals(shape.getKey(), MIXED_NESTING_MESSAGE, error.getMessage());
            assertTrue(shape.getKey() + ": rejected before the fused hybrid fanned out", registered.isEmpty());
        }
    }

    /**
     * A hybrid without [fusion] inside a [wrapper] or [template] leg is only seen by the leg search, after the wrapper or
     * template has been rewritten into it, so the fused rewrite parses the query they hold to find it.
     */
    @SneakyThrows
    public void testFusedMode_whenHybridWithoutFusionIsInsideAWrapperOrTemplateLeg_thenRejectedBeforeAnyFanOut() {
        String classicJson = "{\"hybrid\":{\"queries\":[{\"match\":{\"" + TEXT_FIELD_NAME + "\":\"hello\"}}]}}";
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("wrapper", fused(new WrapperQueryBuilder(classicJson), termLeg()));
        shapes.put(
            "template",
            fused(
                new TemplateQueryBuilder(Map.of("hybrid", Map.of("queries", List.of(Map.of("match", Map.of(TEXT_FIELD_NAME, "hello")))))),
                termLeg()
            )
        );
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder query = shape.getValue();
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);
            when(coordinatorContext.getXContentRegistry()).thenReturn(queryParsingRegistry());

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

            assertEquals(shape.getKey(), MIXED_NESTING_MESSAGE, error.getMessage());
            assertTrue(shape.getKey() + ": rejected before any fan-out", registered.isEmpty());
        }
    }

    /**
     * A fused hybrid inside a [wrapper] leg is the same mode, so this check lets the fused rewrite fan out. The fan-out then
     * refuses the leg itself: {@link #testFanOut_whenALegHoldsAFusedHybridInAWrapperOrTemplate_thenTheLegIsRefusedAndNotDispatched}.
     */
    @SneakyThrows
    public void testFusedMode_whenFusedHybridIsInsideAWrapperLeg_thenNotRejectedAsMixedNesting() {
        String fusedJson = "{\"hybrid\":{\"fusion\":{},\"queries\":[{\"match\":{\"" + TEXT_FIELD_NAME + "\":\"hello\"}}]}}";
        HybridQueryBuilder query = fused(new WrapperQueryBuilder(fusedJson), termLeg());
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);
        when(coordinatorContext.getXContentRegistry()).thenReturn(queryParsingRegistry());

        query.rewrite(coordinatorContext);

        assertEquals("the fused rewrite fanned out its legs", 1, registered.size());
    }

    /** A [wrapper] or [template] leg that does not hold a query is left to its own rewrite, which reports it in the leg search. */
    @SneakyThrows
    public void testFusedMode_whenAWrapperOrTemplateLegDoesNotHoldAQuery_thenLeftToItsOwnRewrite() {
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("wrapper with malformed JSON", fused(new WrapperQueryBuilder("{\"match\":"), termLeg()));
        shapes.put("template with an unknown query", fused(new TemplateQueryBuilder(Map.of("not_a_query", Map.of())), termLeg()));
        String tooManySubQueries = "{\"hybrid\":{\"queries\":["
            + String.join(
                ",",
                Collections.nCopies(HybridQueryBuilder.MAX_NUMBER_OF_SUB_QUERIES + 1, "{\"match\":{\"" + TEXT_FIELD_NAME + "\":\"hello\"}}")
            )
            + "]}}";
        shapes.put("wrapper holding a hybrid with too many sub-queries", fused(new WrapperQueryBuilder(tooManySubQueries), termLeg()));
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder query = shape.getValue();
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);
            when(coordinatorContext.getXContentRegistry()).thenReturn(queryParsingRegistry());

            query.rewrite(coordinatorContext);

            assertEquals(shape.getKey() + ": the fused rewrite fanned out its legs", 1, registered.size());
        }
    }

    /**
     * A fused hybrid inside a [wrapper] or [template] sub-query of a hybrid without [fusion] is read without being rewritten,
     * so it is refused as mixed nesting before its own rewrite could fan out.
     */
    @SneakyThrows
    public void testClassicMode_whenFusedHybridIsInsideAWrapperOrTemplateSubQuery_thenRejectedBeforeAnyFanOut() {
        String fusedJson = "{\"hybrid\":{\"fusion\":{},\"queries\":[{\"match\":{\"" + TEXT_FIELD_NAME + "\":\"hello\"}}]}}";
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("wrapper", classic(new WrapperQueryBuilder(fusedJson), termLeg()));
        shapes.put(
            "template",
            classic(
                new TemplateQueryBuilder(
                    Map.of("hybrid", Map.of("fusion", Map.of(), "queries", List.of(Map.of("match", Map.of(TEXT_FIELD_NAME, "hello")))))
                ),
                termLeg()
            )
        );
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder query = shape.getValue();
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);
            when(coordinatorContext.getXContentRegistry()).thenReturn(queryParsingRegistry());

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

            assertEquals(shape.getKey(), MIXED_NESTING_MESSAGE, error.getMessage());
            assertTrue(shape.getKey() + ": rejected before any fan-out", registered.isEmpty());
        }
    }

    /**
     * A template is read with the request's variables substituted, so a hybrid without [fusion] in a template whose
     * variables sit where only the substituted value parses is still found. Without the variables the template cannot be
     * read and is left to its own rewrite.
     */
    @SneakyThrows
    public void testFusedMode_whenHybridWithoutFusionIsInsideATemplateLegWithVariables_thenRejectedBeforeAnyFanOut() {
        Map<String, Object> boostedMatch = Map.of("match", Map.of(TEXT_FIELD_NAME, Map.of("query", "hello", "boost", "${boost}")));
        HybridQueryBuilder query = fused(new TemplateQueryBuilder(Map.of("hybrid", Map.of("queries", List.of(boostedMatch)))), termLeg());

        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);
        when(coordinatorContext.getXContentRegistry()).thenReturn(queryParsingRegistry());
        when(coordinatorContext.getContextVariables()).thenReturn(Map.of("boost", 2.0f));

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));
        assertEquals(MIXED_NESTING_MESSAGE, error.getMessage());
        assertTrue("rejected before any fan-out", registered.isEmpty());

        List<BiConsumer<Client, ActionListener<?>>> registeredWithoutVariables = new ArrayList<>();
        QueryCoordinatorContext contextWithoutVariables = coordinatorContext(request(query), registeredWithoutVariables);
        when(contextWithoutVariables.getXContentRegistry()).thenReturn(queryParsingRegistry());

        query.rewrite(contextWithoutVariables);
        assertEquals("without the variables the template is left to its own rewrite", 1, registeredWithoutVariables.size());
    }

    /**
     * The check descends by itself: [boosting] and [script_score] hand their query to the visitor without visiting it, so a
     * walk that relied on each builder's own visit would not see a hybrid inside a [bool] below them.
     */
    @SneakyThrows
    public void testMixedNestingCheck_whenTheOtherModeIsBelowABuilderThatDoesNotVisitItsQuery_thenRejected() {
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put(
            "without fusion, in a bool below boosting in a leg",
            fused(
                QueryBuilders.boostingQuery(
                    QueryBuilders.boolQuery().must(classic(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg())),
                    QueryBuilders.matchAllQuery()
                ).negativeBoost(0.5f),
                termLeg()
            )
        );
        shapes.put(
            "fused, in a bool below boosting in a sub-query",
            classic(
                QueryBuilders.boostingQuery(QueryBuilders.boolQuery().must(nestedChain(1)), QueryBuilders.matchAllQuery())
                    .negativeBoost(0.5f),
                termLeg()
            )
        );
        shapes.put(
            "fused, in a bool below script_score in a sub-query",
            classic(QueryBuilders.scriptScoreQuery(QueryBuilders.boolQuery().must(nestedChain(1)), new Script("_score")), termLeg())
        );
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder query = shape.getValue();
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

            assertEquals(shape.getKey(), MIXED_NESTING_MESSAGE, error.getMessage());
            assertTrue(shape.getKey() + ": rejected before any fan-out", registered.isEmpty());
        }
    }

    /** {@code neural_knn} exposes nothing to {@code visit}; the check reads its filter, so the other mode there is rejected. */
    @SneakyThrows
    public void testMixedNestingCheck_whenTheOtherModeIsInANeuralKnnFilter_thenRejected() {
        Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put(
            "without fusion, in the filter of a neural_knn leg",
            fused(neuralKnn(classic(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg())), termLeg())
        );
        shapes.put("fused, in the filter of a neural_knn sub-query", classic(neuralKnn(nestedChain(1)), termLeg()));
        for (Map.Entry<String, QueryBuilder> shape : shapes.entrySet()) {
            QueryBuilder query = shape.getValue();
            List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
            QueryCoordinatorContext coordinatorContext = coordinatorContext(request(query), registered);

            IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> query.rewrite(coordinatorContext));

            assertEquals(shape.getKey(), MIXED_NESTING_MESSAGE, error.getMessage());
            assertTrue(String.format(Locale.ROOT, "%s: rejected before any fan-out", shape.getKey()), registered.isEmpty());
        }
    }

    /**
     * Fused nested in fused stays supported, and the check lets through a hybrid without [fusion] nested in another one,
     * which the shard refuses as before.
     */
    @SneakyThrows
    public void testMixedNestingCheck_whenBothLevelsHaveTheSameMode_thenNotRejected() {
        FanOut fanOut = drive(request(nestedChain(2)));
        assertEquals("the fused-in-fused body is accepted and fans out", 1, fanOut.multiSearches());

        HybridQueryBuilder classic = classic(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg());
        QueryBuilder rewritten = classic.rewrite(coordinatorContext(request(classic), new ArrayList<>()));
        assertTrue(rewritten instanceof HybridQueryBuilder);
        assertNull(((HybridQueryBuilder) rewritten).fusion());

        HybridQueryBuilder classicInClassic = classic(classic(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"), termLeg()), termLeg());
        QueryBuilder rewrittenNested = classicInClassic.rewrite(coordinatorContext(request(classicInClassic), new ArrayList<>()));
        assertTrue(rewrittenNested instanceof HybridQueryBuilder);
    }

    // ------------------------------------------------ harness ------------------------------------------------

    /** A chain {@code depth} fused hybrids deep, each holding the level below plus one term leg: 2 legs per level. */
    private HybridQueryBuilder nestedChain(final int depth) {
        return nestedChain(depth, 2);
    }

    /**
     * A chain {@code depth} fused hybrids deep and {@code width} legs wide: every level holds the level below as its first
     * leg, padded with term legs, so the body grows by {@code width} clauses per level and declares {@code depth × width}
     * leg sub-searches in total.
     */
    private HybridQueryBuilder nestedChain(final int depth, final int width) {
        HybridQueryBuilder query = null;
        for (int level = 0; level < depth; level++) {
            List<QueryBuilder> legs = new ArrayList<>();
            legs.add(query == null ? new MatchQueryBuilder(TEXT_FIELD_NAME, "hello") : query);
            for (int leg = 1; leg < width; leg++) {
                legs.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw" + leg));
            }
            query = fused(legs.toArray(new QueryBuilder[0]));
        }
        return query;
    }

    /**
     * The same chain as {@link #nestedChain(int, int)}, with every level but the outermost written one level under a
     * {@code boosting} query: a builder that hands its inner query to {@code accept} without recursing into it. The body
     * declares exactly what the plain chain declares — {@code depth × width} leg sub-searches.
     */
    private HybridQueryBuilder boostingChain(final int depth, final int width) {
        HybridQueryBuilder query = null;
        for (int level = 0; level < depth; level++) {
            List<QueryBuilder> legs = new ArrayList<>();
            legs.add(
                query == null
                    ? new MatchQueryBuilder(TEXT_FIELD_NAME, "hello")
                    : QueryBuilders.boostingQuery(query, QueryBuilders.matchAllQuery()).negativeBoost(0.5f)
            );
            for (int leg = 1; leg < width; leg++) {
                legs.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw" + leg));
            }
            query = fused(legs.toArray(new QueryBuilder[0]));
        }
        return query;
    }

    /** The branching form of {@link #boostingChain}: every leg of every level carries the level below, so the body
     * declares {@code width + width² + … + width^depth} leg sub-searches. */
    private HybridQueryBuilder branchingChain(final int depth, final int width) {
        List<QueryBuilder> legs = new ArrayList<>();
        for (int leg = 0; leg < width; leg++) {
            legs.add(
                depth <= 1
                    ? QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw" + leg)
                    : QueryBuilders.boostingQuery(branchingChain(depth - 1, width), QueryBuilders.matchAllQuery()).negativeBoost(0.5f)
            );
        }
        return fused(legs.toArray(new QueryBuilder[0]));
    }

    /** Parses the queries the wrapper and template tests carry: hybrid, match and term. */
    private NamedXContentRegistry queryParsingRegistry() {
        return new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                ),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(MatchQueryBuilder.NAME),
                    MatchQueryBuilder::fromXContent
                ),
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent)
            )
        );
    }

    private HybridQueryBuilder classic(final QueryBuilder... subQueries) {
        HybridQueryBuilder hybrid = new HybridQueryBuilder();
        for (QueryBuilder subQuery : subQueries) {
            hybrid.add(subQuery);
        }
        return hybrid;
    }

    private QueryBuilder termLeg() {
        return QueryBuilders.termQuery(TEXT_FIELD_NAME, "kw");
    }

    /** Every {@code neural} query's inference answers at once with the same vector. */
    private void stubNeuralInference() {
        MLCommonsClientAccessor mlClient = mock(MLCommonsClientAccessor.class);
        doAnswer(invocation -> {
            ActionListener<List<Number>> listener = invocation.getArgument(1);
            listener.onResponse(List.of(1.0f, 2.0f));
            return null;
        }).when(mlClient).inferenceSentencesMap(any(), any());
        NeuralQueryBuilder.initialize(mlClient);
    }

    /** A {@code neural_knn} with the given filter: the form a resolved {@code neural} leg runs as. */
    private NeuralKNNQueryBuilder neuralKnn(final QueryBuilder filter) {
        return NeuralKNNQueryBuilder.builder().fieldName("embedding").vector(new float[] { 1f, 2f }).k(10).filter(filter).build();
    }

    /** A leg reporting {@code writeableName} that rewrites into {@code resolved}, or is at its fixpoint when that is null. */
    private QueryBuilder legNamed(final String writeableName, final QueryBuilder resolved) {
        return new MatchQueryBuilder(TEXT_FIELD_NAME, "shoes") {
            @Override
            public String getWriteableName() {
                return writeableName;
            }

            @Override
            protected QueryBuilder doRewrite(final QueryRewriteContext context) {
                return Objects.isNull(resolved) ? this : resolved;
            }
        };
    }

    private HybridQueryBuilder fused(final QueryBuilder... legs) {
        HybridQueryBuilder hybrid = new HybridQueryBuilder();
        for (QueryBuilder leg : legs) {
            hybrid.add(leg);
        }
        hybrid.fusion(fusionConfig());
        return hybrid;
    }

    private Map<String, Object> fusionConfig() {
        return new HashMap<>(
            Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean"))
        );
    }

    private SearchRequest request(final QueryBuilder query) {
        return new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(query));
    }

    /** A source whose {@code query} is something other than the hybrid under test, for the positions that are not it. */
    private SearchSourceBuilder requestQuery() {
        return new SearchSourceBuilder().query(QueryBuilders.matchAllQuery());
    }

    private QueryCoordinatorContext coordinatorContext(
        final SearchRequest searchRequest,
        final List<BiConsumer<Client, ActionListener<?>>> registered
    ) {
        QueryCoordinatorContext coordinatorContext = mock(QueryCoordinatorContext.class);
        when(coordinatorContext.convertToCoordinatorContext()).thenReturn(coordinatorContext);
        when(coordinatorContext.getSearchRequest()).thenReturn(searchRequest);
        doAnswer(invocation -> registered.add(invocation.getArgument(0))).when(coordinatorContext).registerAsyncAction(any());
        return coordinatorContext;
    }

    /**
     * Rewrite the request's query to completion through core's own {@code Rewriteable.rewriteAndFetch}, recording each
     * MultiSearch the coordinator issues. Core drives the loop deliberately: it is what counts rewrite rounds, and a query
     * that needs more than {@link Rewriteable#MAX_REWRITE_ROUNDS} of them fails the request with an internal error rather
     * than running — so any test using this harness also pins that this query settles inside that budget.
     */
    @SneakyThrows
    private FanOut drive(final SearchRequest searchRequest) {
        return drive(searchRequest, Set.of());
    }

    /**
     * As {@link #drive(SearchRequest)}, answering the given leg indexes the way a soft {@code timeout} does. The leg indexes
     * are positions in the MultiSearch, which is the order the hybrid declared its legs in.
     */
    @SneakyThrows
    private FanOut drive(final SearchRequest searchRequest, final Set<Integer> truncatedLegs) {
        List<Integer> legCountPerMultiSearch = new ArrayList<>();
        List<LegSearches> issued = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = fanningOutContext(searchRequest, legCountPerMultiSearch, issued, truncatedLegs);

        AtomicReference<QueryBuilder> settled = new AtomicReference<>();
        Rewriteable.rewriteAndFetch(searchRequest.source().query(), coordinatorContext, ActionListener.wrap(settled::set, e -> {
            throw new AssertionError("rewrite failed: " + e.getMessage(), e);
        }));
        assertNotNull("the rewrite never completed", settled.get());
        return new FanOut(legCountPerMultiSearch, issued, settled.get());
    }

    /**
     * As {@link #drive}, but driving the whole {@code source}, which is what a request carrying a rescore needs: fused mode's
     * confinement is resolved by the pass core takes over the <i>rescorer list</i>, so driving the query alone leaves the
     * placeholders unvisited and the request fails closed. Reports the fan-out only — what the dispatched source contains is
     * pinned in {@link FusedRescoreScopeTests}, against core's own rewrite rather than this harness.
     */
    @SneakyThrows
    private List<Integer> driveWholeSource(final SearchRequest searchRequest) {
        List<Integer> legCountPerMultiSearch = new ArrayList<>();
        driveWholeSource(searchRequest, legCountPerMultiSearch);
        return legCountPerMultiSearch;
    }

    /** As above, returning the source core would have dispatched — the one that carries the self-erased substitute. */
    @SneakyThrows
    private SearchSourceBuilder driveWholeSource(final SearchRequest searchRequest, final List<Integer> legCountPerMultiSearch) {
        QueryCoordinatorContext coordinatorContext = fanningOutContext(searchRequest, legCountPerMultiSearch);

        AtomicReference<SearchSourceBuilder> settled = new AtomicReference<>();
        Rewriteable.rewriteAndFetch(searchRequest.source(), coordinatorContext, ActionListener.wrap(settled::set, e -> {
            throw new AssertionError("rewrite failed: " + e.getMessage(), e);
        }));
        assertNotNull("the rewrite never completed", settled.get());
        return settled.get();
    }

    /** A coordinator context that answers every fan-out registered on it from {@link #legSearchingClient}, round by round. */
    private QueryCoordinatorContext fanningOutContext(final SearchRequest searchRequest, final List<Integer> legCountPerMultiSearch) {
        return fanningOutContext(searchRequest, legCountPerMultiSearch, new ArrayList<>(), Set.of());
    }

    /** As above, with the given leg indexes answering the way a leg a soft {@code timeout} cut short does. */
    private QueryCoordinatorContext fanningOutContext(
        final SearchRequest searchRequest,
        final List<Integer> legCountPerMultiSearch,
        final List<LegSearches> issued,
        final Set<Integer> truncatedLegs
    ) {
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        QueryCoordinatorContext coordinatorContext = coordinatorContext(searchRequest, registered);
        Client client = legSearchingClient(legCountPerMultiSearch, issued, truncatedLegs);
        when(coordinatorContext.hasAsyncActions()).thenAnswer(invocation -> registered.isEmpty() == false);
        doAnswer(invocation -> {
            List<BiConsumer<Client, ActionListener<?>>> thisRound = new ArrayList<>(registered);
            registered.clear();
            for (BiConsumer<Client, ActionListener<?>> action : thisRound) {
                // One fan-out per registered action: the leg searches this action dispatches are grouped under it.
                legCountPerMultiSearch.add(0);
                issued.add(new LegSearches(new ArrayList<>()));
                action.accept(client, ActionListener.wrap(response -> {}, e -> fail("leg fan-out failed: " + e.getMessage())));
                if (legCountPerMultiSearch.get(legCountPerMultiSearch.size() - 1) == 0) {
                    // An action that dispatched no leg is not a fan-out (nothing registers one today; stated, not relied on).
                    legCountPerMultiSearch.remove(legCountPerMultiSearch.size() - 1);
                    issued.remove(issued.size() - 1);
                }
            }
            ActionListener<Object> roundListener = invocation.getArgument(0);
            roundListener.onResponse(null);
            return null;
        }).when(coordinatorContext).executeAsyncActions(any());
        return coordinatorContext;
    }

    /**
     * Answers every leg search with the same two hits, and records each under the fan-out currently open (the registered
     * action being run, see {@link #fanningOutContext}; a client used outside one opens a group of its own). The legs run as
     * individual searches since each is dispatched the moment it resolves; the group is what one MultiSearch used to carry.
     */
    private Client legSearchingClient(
        final List<Integer> legCountPerMultiSearch,
        final List<LegSearches> issued,
        final Set<Integer> truncatedLegs
    ) {
        Client client = mock(Client.class);
        doAnswer(invocation -> {
            SearchRequest legRequest = invocation.getArgument(0);
            if (issued.isEmpty()) {
                legCountPerMultiSearch.add(0);
                issued.add(new LegSearches(new ArrayList<>()));
            }
            int group = issued.size() - 1;
            int leg = issued.get(group).requests().size();
            issued.get(group).requests().add(legRequest);
            legCountPerMultiSearch.set(group, leg + 1);
            MultiSearchResponse.Item item = legItem(truncatedLegs.contains(leg));
            ActionListener<SearchResponse> listener = invocation.getArgument(1);
            listener.onResponse(item.getResponse());
            return null;
        }).when(client).search(any(), any());
        return client;
    }

    /**
     * One leg's response. {@code timedOut} is what core sets on a leg a soft {@code timeout} cut short: the leg still
     * answers, with the candidates it had collected, and says so on its own response rather than failing.
     */
    private MultiSearchResponse.Item legItem(final boolean timedOut) {
        SearchHit[] hits = new SearchHit[] { hit(0, "1", 0.9f), hit(1, "2", 0.5f) };
        SearchHits searchHits = new SearchHits(hits, legTotalHits, 1.0f);
        SearchResponseSections sections = new SearchResponseSections(searchHits, null, null, timedOut, false, null, 0);
        return new MultiSearchResponse.Item(new SearchResponse(sections, null, 1, 1, 0, 10, null, null), null);
    }

    /** A leg hit as the coordinator sees one: its {@code _index} comes from the shard target the response was read from. */
    private SearchHit hit(final int docId, final String id, final float score) {
        SearchHit hit = new SearchHit(docId, id, Map.of(), Map.of());
        hit.score(score);
        hit.shard(new SearchShardTarget("node-1", new ShardId(new Index(INDEX_NAME, "uuid-1"), 0), null, OriginalIndices.NONE));
        return hit;
    }

    /** A cluster every node of which is on the current version — the fused rewrite's precondition. */
    private void initClusterUtil(final Settings clusterSettings) {
        initClusterUtil(clusterSettings, Version.CURRENT);
    }

    /**
     * A cluster the fused rewrite can read: a minimum node version, concrete indices for the window check, and cluster
     * settings for the budget. {@code null} settings means nothing is configured, so the budget falls back to the
     * setting's own default.
     */
    private void initClusterUtil(final Settings clusterSettings, final Version minNodeVersion) {
        initClusterUtil(clusterSettings, minNodeVersion, true);
    }

    /**
     * The same cluster, except its cluster settings cannot be read at all — what the fused rewrite sees when there is no
     * running node behind the singleton. Fused mode then falls back to the setting's own default, i.e. off.
     */
    private void initClusterUtilWithoutClusterSettings() {
        initClusterUtil(null, Version.CURRENT, false);
    }

    private void initClusterUtil(final Settings clusterSettings, final Version minNodeVersion, final boolean stubClusterSettings) {
        Metadata metadata = mock(Metadata.class);
        ClusterState clusterState = mock(ClusterState.class);
        clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(clusterState.getMetadata()).thenReturn(metadata);
        DiscoveryNodes nodes = mock(DiscoveryNodes.class);
        when(clusterState.getNodes()).thenReturn(nodes);
        when(nodes.getMinNodeVersion()).thenReturn(minNodeVersion);
        when(metadata.custom(SearchPipelineMetadata.TYPE)).thenReturn(new SearchPipelineMetadata(Map.of()));
        if (stubClusterSettings) {
            // Fused mode is on by default, so the suite fans out on the real default; a test that wants the switch off
            // (or on explicitly) passes its own settings.
            Settings settings = Objects.isNull(clusterSettings) ? Settings.EMPTY : clusterSettings;
            when(clusterService.getClusterSettings()).thenReturn(
                new ClusterSettings(settings, Set.of(HYBRID_FUSION_ENABLED, MAX_FUSION_LEG_SEARCHES, HYBRID_FUSION_FAST_PATH_FETCH_BUDGET))
            );
        }
        Index index = new Index(INDEX_NAME, "uuid-1");
        Settings indexSettings = Settings.builder()
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", 0)
            .put("index.version.created", Version.CURRENT.id)
            .build();
        when(metadata.index(index)).thenReturn(IndexMetadata.builder(INDEX_NAME).settings(indexSettings).build());
        IndexNameExpressionResolver resolver = mock(IndexNameExpressionResolver.class);
        when(resolver.concreteIndices(any(ClusterState.class), any(org.opensearch.action.IndicesRequest.class))).thenReturn(
            new Index[] { index }
        );
        NeuralSearchClusterUtil.instance().initialize(clusterService, resolver);
    }

    /**
     * The same cluster, except index resolution fails the way core's does for a literal expression it cannot look up —
     * which is what a {@code cluster:index} expression hits when there is no such remote alias.
     */
    private void initClusterUtilWhereIndexResolutionFails() {
        initClusterUtil(null);
        IndexNameExpressionResolver failing = mock(IndexNameExpressionResolver.class);
        when(failing.concreteIndices(any(ClusterState.class), any(org.opensearch.action.IndicesRequest.class))).thenThrow(
            new IndexNotFoundException("cluster:index")
        );
        NeuralSearchClusterUtil.instance().initialize(clusterService, failing);
    }

    // ---------------------------------------- hits.total from the legs: arming ----------------------------------------

    /** The leg requests the rewrite fans out for {@code request}, with a totals consumer attached when {@code consumer} is. */
    @SneakyThrows
    private List<SearchRequest> legRequestsFor(final SearchRequest request, final HybridQueryBuilder hybrid, final TotalHits[] derivedOut) {
        if (Objects.nonNull(derivedOut)) {
            hybrid.fusedTotalHitsConsumer(derived -> derivedOut[0] = derived);
        }
        List<BiConsumer<Client, ActionListener<?>>> registered = new ArrayList<>();
        hybrid.rewrite(coordinatorContext(request, registered));
        assertEquals("one fan-out", 1, registered.size());
        List<SearchRequest> legSearches = new ArrayList<>();
        Client client = mock(Client.class);
        doAnswer(invocation -> {
            legSearches.add(invocation.getArgument(0));
            // answer every leg past the default threshold, so a consumer that is attached receives a derived total
            SearchHit[] hits = new SearchHit[] { hit(0, "1", 0.9f), hit(1, "2", 0.5f) };
            SearchHits searchHits = new SearchHits(hits, new TotalHits(10_000, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO), 0.9f);
            SearchResponseSections sections = new SearchResponseSections(searchHits, null, null, false, false, null, 0);
            ActionListener<SearchResponse> listener = invocation.getArgument(1);
            listener.onResponse(new SearchResponse(sections, null, 1, 1, 0, 10, null, null));
            return null;
        }).when(client).search(any(), any());
        registered.getFirst().accept(client, ActionListener.wrap(response -> {}, e -> fail("leg fan-out failed: " + e.getMessage())));
        return legSearches;
    }

    private static List<Integer> trackTotalHitsOf(final List<SearchRequest> legs) {
        return legs.stream().map(leg -> leg.source().trackTotalHitsUpTo()).toList();
    }

    /** With a consumer attached and default totals, every leg counts up to core's default threshold, and the total the legs
     *  prove reaches the consumer once the legs have answered. */
    @SneakyThrows
    public void testRewrite_whenTotalsConsumerAttachedAndDefaultTotals_thenLegsCountToTheThresholdAndTheTotalIsDerived() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        TotalHits[] derived = new TotalHits[1];

        List<SearchRequest> legs = legRequestsFor(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(hybrid).size(2)),
            hybrid,
            derived
        );

        assertEquals(List.of(10_000, 10_000), trackTotalHitsOf(legs));
        assertNotNull("both legs came back capped, so the count is proven", derived[0]);
        assertEquals(10_000L, derived[0].value());
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, derived[0].relation());
    }

    // ---------------------------------------- fast path: arming ----------------------------------------

    /** With a hits consumer attached and an eligible shape, the legs fetch (source left to its default), the assembled
     *  page reaches the consumer, and the settled query is match_none: round 2 has nothing to do. */
    @SneakyThrows
    public void testRewrite_whenHitsConsumerAttachedAndShapeEligible_thenLegsFetchAndThePageIsAssembled() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        SearchHits[] assembled = new SearchHits[1];
        hybrid.fusedHitsConsumer(hits -> assembled[0] = hits);
        SearchSourceBuilder source = new SearchSourceBuilder().query(hybrid).size(2).trackTotalHits(false);
        // The fetch gate weighs _source by what earlier responses of this shape returned: a small document is on record.
        observeSourceSize(source, 200);

        List<Integer> legCounts = new ArrayList<>();
        SearchSourceBuilder settled = driveWholeSource(new SearchRequest(INDEX_NAME).source(source), legCounts);

        assertNotNull("the page was assembled from the legs", assembled[0]);
        assertEquals(2, assembled[0].getHits().length);
        assertTrue("round 2 has nothing to do", settled.query() instanceof MatchNoneQueryBuilder);
    }

    /**
     * The cold start of the fetch gate's _source term. Nothing has been observed for the index under this request's
     * _source shape, so the size is unknown and the request fails closed to two rounds (nothing assembled); once a
     * response of the shape has been seen — here, recorded as the filter would from that two-round page — the same
     * request takes the fast path. And a shape whose observed documents are too large stays on two rounds.
     */
    @SneakyThrows
    public void testRewrite_whenSourceSizeIsUnobserved_thenTwoRoundsUntilAResponseTeachesIt() {
        // the same _source shape (unfiltered) on every request below; a fresh builder per request since the rewrite settles it
        java.util.function.Supplier<SearchSourceBuilder> shape = () -> new SearchSourceBuilder().size(2).trackTotalHits(false);

        HybridQueryBuilder cold = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        SearchHits[] assembled = new SearchHits[1];
        cold.fusedHitsConsumer(hits -> assembled[0] = hits);
        SearchSourceBuilder settledCold = driveWholeSource(
            new SearchRequest(INDEX_NAME).source(shape.get().query(cold)),
            new ArrayList<>()
        );
        assertNull("unobserved _source size: fail closed, nothing assembled", assembled[0]);
        assertTrue(settledCold.query() instanceof HybridFusionQueryBuilder);

        observeSourceSize(shape.get(), 200);
        HybridQueryBuilder warm = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        warm.fusedHitsConsumer(hits -> assembled[0] = hits);
        SearchSourceBuilder settledWarm = driveWholeSource(
            new SearchRequest(INDEX_NAME).source(shape.get().query(warm)),
            new ArrayList<>()
        );
        assertNotNull("observed small documents: the page is assembled", assembled[0]);
        assertTrue(settledWarm.query() instanceof MatchNoneQueryBuilder);

        // 50 KB documents: 2 × window − size extra documents of that weigh far more than a round is worth
        ObservedSourceSizes.clear();
        observeSourceSize(shape.get(), 50_000);
        assembled[0] = null;
        HybridQueryBuilder heavy = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        heavy.fusedHitsConsumer(hits -> assembled[0] = hits);
        SearchSourceBuilder settledHeavy = driveWholeSource(
            new SearchRequest(INDEX_NAME).source(shape.get().query(heavy)),
            new ArrayList<>()
        );
        assertNull("large observed documents: the fast path is refused", assembled[0]);
        assertTrue(settledHeavy.query() instanceof HybridFusionQueryBuilder);
    }

    /** What a response of this request shape would have taught the fetch gate about INDEX_NAME's documents. */
    private static void observeSourceSize(SearchSourceBuilder shape, int bytes) {
        SearchHit hit = new SearchHit(0, "1", null, null);
        hit.shard(new SearchShardTarget("node", new ShardId(INDEX_NAME, "uuid", 0), null, OriginalIndices.NONE));
        String frame = "{\"body\":\"\"}";
        hit.sourceRef(new BytesArray(frame.substring(0, 9) + "x".repeat(Math.max(0, bytes - frame.length())) + frame.substring(9)));
        ObservedSourceSizes.record(shape, new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0f));
    }

    /** A named leg, and a pipeline with response processors: the fast path stays off, nothing is assembled, and the
     *  settled query is the two-round self-erased bool. */
    @SneakyThrows
    public void testRewrite_whenLegsOrPipelineForbidTheFastPath_thenNothingIsAssembled() {
        HybridQueryBuilder named = fused(
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "a").queryName("lex"),
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "b")
        );
        SearchHits[] assembled = new SearchHits[1];
        named.fusedHitsConsumer(hits -> assembled[0] = hits);
        SearchSourceBuilder settled = driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(named).size(2).trackTotalHits(false)),
            new ArrayList<>()
        );
        assertNull("a named leg keeps the two-round path", assembled[0]);
        assertTrue(settled.query() instanceof HybridFusionQueryBuilder);

        initClusterUtilWithPipeline("rp", "{\"response_processors\":[{\"rename_field\":{\"field\":\"a\",\"target_field\":\"b\"}}]}");
        HybridQueryBuilder piped = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        piped.fusedHitsConsumer(hits -> assembled[0] = hits);
        SearchSourceBuilder pipedSettled = driveWholeSource(
            new SearchRequest(INDEX_NAME).pipeline("rp").source(new SearchSourceBuilder().query(piped).size(2).trackTotalHits(false)),
            new ArrayList<>()
        );
        assertNull("response processors keep the two-round path", assembled[0]);
        assertTrue(pipedSettled.query() instanceof HybridFusionQueryBuilder);
    }

    // ---------------------------------------- fast path: the profile's verdict and the counters ----------------------------------------

    /**
     * A profiled request keeps two rounds, but its coordinator entry reports the verdict of the same request without
     * {@code profile}: eligible and settled here, so {@code would_take} is true even though nothing was assembled. The
     * filter marks the request's own hybrid as the root; a nested one reports {@code nested_hybrid}.
     */
    @SneakyThrows
    public void testRewrite_whenProfiled_thenTheTimingsCarryTheUnprofiledTwinsVerdict() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        hybrid.fastPathReportRoot(true);
        FusedCoordinatorTimings[] published = new FusedCoordinatorTimings[1];
        hybrid.fusionTimingConsumer(timings -> published[0] = timings);
        SearchSourceBuilder source = new SearchSourceBuilder().query(hybrid).size(2).trackTotalHits(false).profile(true);
        observeSourceSize(source, 200);

        SearchSourceBuilder settled = driveWholeSource(new SearchRequest(INDEX_NAME).source(source), new ArrayList<>());

        assertTrue("profile keeps two rounds", settled.query() instanceof HybridFusionQueryBuilder);
        FastPathDecision verdict = published[0].fastPath();
        assertTrue("but the unprofiled twin would have taken the fast path", verdict.allowsSoFar());
        assertEquals(Boolean.TRUE, verdict.countSettled());
        assertNotNull("the fetch volume was weighed", verdict.fetchEstimateBytes());
        assertEquals(ReturnedEmbeddingFields.FAST_PATH_EXTRA_FETCH_BUDGET_BYTES, (long) verdict.fetchBudgetBytes());
        assertEquals(
            List.of("would_take", "fetch_estimate_bytes", "fetch_budget_bytes", "count_settled"),
            List.copyOf(verdict.toMap().keySet())
        );

        // the same request whose hybrid the filter did not mark as the root: nested, and nothing else is evaluated
        HybridQueryBuilder nested = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        nested.fusionTimingConsumer(timings -> published[0] = timings);
        driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(nested).size(2).trackTotalHits(false).profile(true)),
            new ArrayList<>()
        );
        assertEquals(FastPathDecision.NESTED_HYBRID, published[0].fastPath().refusedBy());
        assertNull(published[0].fastPath().fetchBudgetBytes());
    }

    /** Each refusal the rewrite can make before the legs run is named, with the facts that decided it. */
    @SneakyThrows
    public void testRewrite_whenProfiledAndRefused_thenTheVerdictNamesTheFirstReason() {
        FusedCoordinatorTimings[] published = new FusedCoordinatorTimings[1];

        HybridQueryBuilder named = fused(
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "a").queryName("lex"),
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "b")
        );
        named.fastPathReportRoot(true).fusionTimingConsumer(timings -> published[0] = timings);
        driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(named).size(2).trackTotalHits(false).profile(true)),
            new ArrayList<>()
        );
        assertEquals(FastPathDecision.LEG_NAME, published[0].fastPath().refusedBy());
        assertTrue(published[0].fastPath().detail(), published[0].fastPath().detail().startsWith("leg 0 "));

        // nothing observed for this _source shape yet: unobserved, and the budget in force is reported
        HybridQueryBuilder cold = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        cold.fastPathReportRoot(true).fusionTimingConsumer(timings -> published[0] = timings);
        driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(cold).size(2).trackTotalHits(false).profile(true)),
            new ArrayList<>()
        );
        assertEquals(FastPathDecision.SOURCE_SIZE_UNOBSERVED, published[0].fastPath().refusedBy());
        assertEquals(ReturnedEmbeddingFields.FAST_PATH_EXTRA_FETCH_BUDGET_BYTES, (long) published[0].fastPath().fetchBudgetBytes());
        assertNull(published[0].fastPath().fetchEstimateBytes());

        // the request resolves to no index on the coordinator: the pipeline check has nothing to read and passes, the
        // estimate has nothing to weigh and cannot be established — the volume is unknown, and that is the reason
        IndexNameExpressionResolver none = mock(IndexNameExpressionResolver.class);
        when(none.concreteIndices(any(ClusterState.class), any(org.opensearch.action.IndicesRequest.class))).thenReturn(new Index[0]);
        NeuralSearchClusterUtil.instance().initialize(clusterService, none);
        FastPathDecision unresolvedVerdict = HybridFusionOrchestrator.decideFastPathBeforeLegs(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().size(2).trackTotalHits(false)),
            List.of(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b")),
            10,
            true
        );
        assertEquals(FastPathDecision.FETCH_VOLUME_UNKNOWN, unresolvedVerdict.refusedBy());
        assertNull(unresolvedVerdict.fetchEstimateBytes());
        assertEquals(ReturnedEmbeddingFields.FAST_PATH_EXTRA_FETCH_BUDGET_BYTES, (long) unresolvedVerdict.fetchBudgetBytes());
        initClusterUtil(null);

        // 50 KB observed documents: over budget, with the estimate that says so
        SearchSourceBuilder heavyShape = new SearchSourceBuilder().size(2).trackTotalHits(false).profile(true);
        observeSourceSize(heavyShape, 50_000);
        HybridQueryBuilder heavy = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        heavy.fastPathReportRoot(true).fusionTimingConsumer(timings -> published[0] = timings);
        driveWholeSource(new SearchRequest(INDEX_NAME).source(heavyShape.query(heavy)), new ArrayList<>());
        FastPathDecision overBudget = published[0].fastPath();
        assertEquals(FastPathDecision.FETCH_BUDGET, overBudget.refusedBy());
        assertTrue(overBudget.fetchEstimateBytes() > overBudget.fetchBudgetBytes());
        assertTrue(overBudget.detail(), overBudget.detail().contains("over the " + overBudget.fetchBudgetBytes() + "-byte budget"));

        // default totals on a corpus where no leg proves the count: the legs decide, after they answer
        // (the observed sizes are an EWMA per shape, so the 50 KB observation above is cleared first)
        ObservedSourceSizes.clear();
        SearchSourceBuilder countingShape = new SearchSourceBuilder().size(2).profile(true);
        observeSourceSize(countingShape, 200);
        HybridQueryBuilder counting = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        counting.fastPathReportRoot(true).fusionTimingConsumer(timings -> published[0] = timings);
        // The totals consumer is what the filter attaches for any request counting beyond the window, profiled or not, and
        // it is what lets the legs count — so a profiled request reaches the count gate rather than stopping short of it.
        // With it attached this is the production shape for the reason below; without it the legs never count and the
        // plainer count_not_settled would be reported for a request whose count is in fact derivable.
        counting.fusedTotalHitsConsumer(total -> {});
        driveWholeSource(new SearchRequest(INDEX_NAME).source(countingShape.query(counting)), new ArrayList<>());
        assertEquals(
            "two lexical legs, neither proving the count: the twin would have issued the count round, and profile is the "
                + "only thing stopping it",
            FastPathDecision.COUNT_ROUND_NOT_RUN_UNDER_PROFILE,
            published[0].fastPath().refusedBy()
        );
        assertEquals("nothing settled the count for the request that ran", Boolean.FALSE, published[0].fastPath().countSettled());
        // The other half — a request whose twin would NOT have counted keeps the plainer count_not_settled — is a unit
        // assertion on the reason choice: HybridFusionOrchestratorTests
        // #testDecideFastPathAfterLegs_namesTheProfileAsTheReasonOnlyWhenTheTwinWouldHaveCounted.
    }

    /** The budget is read off the cluster settings per request: raised, the same documents pass; zero refuses any fetch. */
    @SneakyThrows
    public void testRewrite_whenTheFetchBudgetSettingChanges_thenTheGateFollowsIt() {
        SearchSourceBuilder shape = new SearchSourceBuilder().size(2).trackTotalHits(false);
        // 2 × 100 − 2 = 198 extra documents × 10 KB ≈ 1.98 MB: over the default 1 MB, under 4 MB
        observeSourceSize(shape, 10_000);
        SearchHits[] assembled = new SearchHits[1];

        HybridQueryBuilder underDefault = fused(
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"),
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "b")
        );
        underDefault.fusedHitsConsumer(hits -> assembled[0] = hits);
        driveWholeSource(new SearchRequest(INDEX_NAME).source(shape.query(underDefault)), new ArrayList<>());
        assertNull("1.8 MB over a 1 MB budget: refused", assembled[0]);

        initClusterUtil(Settings.builder().put(HYBRID_FUSION_FAST_PATH_FETCH_BUDGET.getKey(), "4mb").build());
        HybridQueryBuilder raised = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        raised.fusedHitsConsumer(hits -> assembled[0] = hits);
        driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().size(2).trackTotalHits(false).query(raised)),
            new ArrayList<>()
        );
        assertNotNull("the same documents under a 4 MB budget: the page is assembled", assembled[0]);

        assembled[0] = null;
        initClusterUtil(Settings.builder().put(HYBRID_FUSION_FAST_PATH_FETCH_BUDGET.getKey(), "0b").build());
        ObservedSourceSizes.clear();
        observeSourceSize(shape, 10);
        HybridQueryBuilder zero = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        zero.fusedHitsConsumer(hits -> assembled[0] = hits);
        driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().size(2).trackTotalHits(false).query(zero)),
            new ArrayList<>()
        );
        assertNull("a zero budget refuses any request that fetches at all", assembled[0]);

        HybridQueryBuilder sourceless = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        sourceless.fusedHitsConsumer(hits -> assembled[0] = hits);
        driveWholeSource(
            new SearchRequest(INDEX_NAME).source(
                new SearchSourceBuilder().size(2).trackTotalHits(false).fetchSource(false).query(sourceless)
            ),
            new ArrayList<>()
        );
        assertNotNull("but a request that fetches nothing is never refused on volume", assembled[0]);
    }

    /**
     * The consumers are attached by the ActionFilter against the request as submitted, and core runs search request
     * processors between that filter and the rewrite. A processor that wraps the hybrid — core's {@code filter_query} builds
     * {@code bool{must:[<the same instance>], filter:[…]}} — leaves the consumers attached to a hybrid that is no longer the
     * request's query. The rewrite must then neither assemble a page (the enclosing filter would be bypassed) nor derive a
     * total from the legs (the filtered count is not the legs' union).
     */
    @SneakyThrows
    public void testRewrite_whenARequestProcessorWrappedTheHybridAfterTheFilter_thenNoPageIsAssembledAndNoTotalIsDerived() {
        legTotalHits = new TotalHits(10_000, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        SearchHits[] assembled = new SearchHits[1];
        TotalHits[] derived = new TotalHits[1];
        // As the filter left it: the hybrid was the request's query in a fast-path shape.
        hybrid.fusedHitsConsumer(hits -> assembled[0] = hits);
        hybrid.fusedTotalHitsConsumer(total -> derived[0] = total);
        // As a filter_query request processor then leaves it, downstream of every ActionFilter.
        BoolQueryBuilder wrapped = new BoolQueryBuilder().must(hybrid).filter(QueryBuilders.termQuery(TEXT_FIELD_NAME, "tenant"));

        SearchSourceBuilder settled = driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(wrapped).size(2)),
            new ArrayList<>()
        );

        assertNull("no page may be assembled from the legs: the enclosing filter would be bypassed", assembled[0]);
        assertNull("no total may be derived from the legs: the filtered count is not their union", derived[0]);
        assertTrue("the wrapper is what core dispatches", settled.query() instanceof BoolQueryBuilder);
        QueryBuilder must = ((BoolQueryBuilder) settled.query()).must().get(0);
        assertTrue("the hybrid self-erased into the two-round query, not into match_none", must instanceof HybridFusionQueryBuilder);
        BoolQueryBuilder selfErased = ((HybridFusionQueryBuilder) must).buildSelfErasedQuery();
        assertFalse("the Tail is kept so the enclosing filter counts the true match set", selfErased.filter().isEmpty());
    }

    /**
     * The explain consumer is attached on the same condition as the hits consumer — this hybrid was the request's query as
     * submitted — and a request processor can falsify that too. A hybrid a processor nested is not what the response's
     * {@code _explanation} describes, so its legs must not pay for explaining their hits: the leg requests go out unexplained,
     * exactly as for a hybrid the user nested.
     */
    @SneakyThrows
    public void testRewrite_whenARequestProcessorWrappedAnExplainedHybridAfterTheFilter_thenTheLegsDoNotExplain() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        hybrid.fusedExplanationConsumer(explanations -> {});
        BoolQueryBuilder wrapped = new BoolQueryBuilder().must(hybrid).filter(QueryBuilders.termQuery(TEXT_FIELD_NAME, "tenant"));

        List<SearchRequest> legs = legRequestsFor(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(wrapped).size(2).explain(true)),
            hybrid,
            null
        );

        assertEquals(2, legs.size());
        for (SearchRequest leg : legs) {
            assertNull("a processor-nested hybrid's legs run unexplained, as a user-nested hybrid's do", leg.source().explain());
        }

        // the control: the same hybrid as the request's own query runs its legs explained
        HybridQueryBuilder root = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        root.fusedExplanationConsumer(explanations -> {});
        for (SearchRequest leg : legRequestsFor(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(root).size(2).explain(true)),
            root,
            null
        )) {
            assertEquals(Boolean.TRUE, leg.source().explain());
        }
    }

    /**
     * A request processor may also replace the query outright with a different fused hybrid instance. The consumers the filter
     * attached stay on the submitted instance, which is never rewritten; the replacement has none, so it runs the plain two
     * rounds — nothing assembled, nothing derived, no exception, and the submitted instance's consumers are never fed.
     */
    @SneakyThrows
    public void testRewrite_whenARequestProcessorReplacedTheHybridWithAnotherInstance_thenTheReplacementRunsTwoRoundsCleanly() {
        HybridQueryBuilder submitted = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        SearchHits[] assembled = new SearchHits[1];
        TotalHits[] derived = new TotalHits[1];
        submitted.fusedHitsConsumer(hits -> assembled[0] = hits);
        submitted.fusedTotalHitsConsumer(total -> derived[0] = total);
        SearchSourceBuilder source = new SearchSourceBuilder().query(submitted).size(2).trackTotalHits(false);
        observeSourceSize(source, 200);
        // the processor's replacement: same legs, a different instance, no consumers
        HybridQueryBuilder replacement = fused(
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"),
            QueryBuilders.termQuery(TEXT_FIELD_NAME, "b")
        );
        source.query(replacement);

        SearchSourceBuilder settled = driveWholeSource(new SearchRequest(INDEX_NAME).source(source), new ArrayList<>());

        assertNull("the submitted instance's hits consumer is never fed", assembled[0]);
        assertNull("nor its totals consumer", derived[0]);
        assertTrue("the replacement runs the two-round path", settled.query() instanceof HybridFusionQueryBuilder);
    }

    /**
     * The other thing a request processor can do between the filter and the rewrite: change the request's shape rather than
     * the hybrid's position. The consumer was attached for a shape the fast path could answer; a processor then sets
     * {@code min_score} (core's {@code script} processor can set anything on the source). Re-read at the rewrite, the shape
     * disarms the fast path, and the request runs the two rounds that honour it.
     */
    @SneakyThrows
    public void testRewrite_whenARequestProcessorChangedTheShapeAfterTheFilter_thenTheFastPathIsDisarmed() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        SearchHits[] assembled = new SearchHits[1];
        hybrid.fusedHitsConsumer(hits -> assembled[0] = hits);
        SearchSourceBuilder source = new SearchSourceBuilder().query(hybrid).size(2).trackTotalHits(false);
        observeSourceSize(source, 200);
        // as the filter saw it, the shape allows the fast path; a processor then adds min_score before the rewrite runs
        assertTrue(HybridFusionOrchestrator.requestShapeAllowsFastPath(source));
        source.minScore(0.5f);

        SearchSourceBuilder settled = driveWholeSource(new SearchRequest(INDEX_NAME).source(source), new ArrayList<>());

        assertNull("min_score needs round 2 over the fused ranking: nothing may be assembled", assembled[0]);
        assertTrue("the two-round self-erased query stands", settled.query() instanceof HybridFusionQueryBuilder);
    }

    /**
     * The verdict reads the shape as if unprofiled — it describes the unprofiled twin of a profiled request — so
     * {@code profile} is the one shape change the verdict alone would let through. A request processor can set it after
     * the filter (core's {@code script} processor can); arming re-reads the shape with profile honoured, so a request that
     * is profiled by the time it is rewritten keeps its two rounds, while its verdict still says the twin would have taken
     * the fast path.
     */
    @SneakyThrows
    public void testRewrite_whenARequestProcessorSetProfileAfterTheFilter_thenTheFastPathIsDisarmedButTheVerdictStands() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        SearchHits[] assembled = new SearchHits[1];
        FusedCoordinatorTimings[] published = new FusedCoordinatorTimings[1];
        hybrid.fusedHitsConsumer(hits -> assembled[0] = hits);
        hybrid.fusionTimingConsumer(timings -> published[0] = timings);
        SearchSourceBuilder source = new SearchSourceBuilder().query(hybrid).size(2).trackTotalHits(false);
        observeSourceSize(source, 200);
        assertTrue(HybridFusionOrchestrator.requestShapeAllowsFastPath(source));
        source.profile(true);

        SearchSourceBuilder settled = driveWholeSource(new SearchRequest(INDEX_NAME).source(source), new ArrayList<>());

        assertNull("profile reports round 2's tree: nothing may be assembled", assembled[0]);
        assertTrue(settled.query() instanceof HybridFusionQueryBuilder);
        assertTrue(
            "the verdict describes the unprofiled twin, which would have taken the fast path",
            published[0].fastPath().allowsSoFar()
        );
    }

    /**
     * The filter marks a profiled request's own hybrid as the report root; a request processor that then wraps it makes it
     * a nested hybrid of the request core executes, and the verdict says so rather than reporting a twin that would have
     * had its page assembled past the enclosing filter.
     */
    @SneakyThrows
    public void testRewrite_whenARequestProcessorWrappedAProfiledHybridAfterTheFilter_thenTheVerdictIsNestedHybrid() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        hybrid.fastPathReportRoot(true);
        FusedCoordinatorTimings[] published = new FusedCoordinatorTimings[1];
        hybrid.fusionTimingConsumer(timings -> published[0] = timings);
        BoolQueryBuilder wrapped = new BoolQueryBuilder().must(hybrid).filter(QueryBuilders.termQuery(TEXT_FIELD_NAME, "tenant"));

        driveWholeSource(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(wrapped).size(2).trackTotalHits(false).profile(true)),
            new ArrayList<>()
        );

        assertEquals(FastPathDecision.NESTED_HYBRID, published[0].fastPath().refusedBy());
    }

    @SneakyThrows
    public void testRewrite_whenIntegerThresholdAboveTheWindow_thenLegsCountToIt() {
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        List<SearchRequest> legs = legRequestsFor(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(hybrid).size(2).trackTotalHitsUpTo(500)),
            hybrid,
            new TotalHits[1]
        );
        assertEquals(List.of(500, 500), trackTotalHitsOf(legs));
    }

    /** Nothing to count toward, or a shape that keeps the Tail regardless: the legs run with totals off, as before. */
    @SneakyThrows
    public void testRewrite_whenCountingCannotBeUsed_thenLegsDoNotCount() {
        List<SearchSourceBuilder> shapes = List.of(
            new SearchSourceBuilder().size(2).trackTotalHits(false),                 // totals off
            new SearchSourceBuilder().size(2).trackTotalHits(true),                  // exact → Tail whatever the legs say
            new SearchSourceBuilder().size(2).trackTotalHitsUpTo(50),                // threshold inside the window (100)
            new SearchSourceBuilder().size(500),                                     // page past the window → Tail
            // A consumer attached to a shape that keeps the Tail anyway: the filter decided the shape before the search
            // pipeline's request processors ran, and one that adds an aggregation between the two must not leave the legs
            // counting for a Tail this rewrite is about to keep.
            new SearchSourceBuilder().size(2).aggregation(AggregationBuilders.terms("t").field(TEXT_FIELD_NAME))
        );
        for (SearchSourceBuilder shape : shapes) {
            HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
            List<SearchRequest> legs = legRequestsFor(new SearchRequest(INDEX_NAME).source(shape.query(hybrid)), hybrid, new TotalHits[1]);
            assertEquals(shape.toString(), List.of(-1, -1), trackTotalHitsOf(legs));
        }
        // and without a consumer at all (the filter did not attach one) the legs never count
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        List<SearchRequest> legs = legRequestsFor(
            new SearchRequest(INDEX_NAME).source(new SearchSourceBuilder().query(hybrid).size(2)),
            hybrid,
            null
        );
        assertEquals(List.of(-1, -1), trackTotalHitsOf(legs));
    }

    /**
     * A {@code rescore} does not keep the Tail, and must not: it cannot move {@code hits.total} — core's rescore phase runs
     * after the query phase's collector produced it — so the legs' count still stands in. What that leaves is the shape this
     * pins: round 2 without a Tail has no {@code filter} clause at all, so its match set is its ranked set and the rescore
     * pool holds nothing the fusion did not rank. On the Tail-kept path that separation has to be restored afterwards, by
     * {@code FusedWindowGuardRescorer} demoting the Tail-only documents; here there are none to demote.
     *
     * <p>A rescore body has to be driven as the whole source, not as {@code source.query()} alone: {@code FusedRescoreScope}
     * installs its placeholder at round 1 and fails closed at round 2 if core never visited it.
     */
    @SneakyThrows
    public void testRewrite_whenTheRequestCarriesARescore_thenTheTotalIsStillDerivedAndNoTailIsBuilt() {
        legTotalHits = new TotalHits(10_000, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        TotalHits[] derived = new TotalHits[1];
        hybrid.fusedTotalHitsConsumer(total -> derived[0] = total);
        SearchSourceBuilder source = new SearchSourceBuilder().query(hybrid)
            .size(2)
            .addRescorer(new QueryRescorerBuilder(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello")));

        List<Integer> legCounts = new ArrayList<>();
        SearchSourceBuilder settled = driveWholeSource(new SearchRequest(INDEX_NAME).source(source), legCounts);

        assertEquals("one fan-out of both legs", List.of(2), legCounts);
        assertNotNull("the legs proved the count, so the Tail is not needed for it", derived[0]);
        assertEquals(10_000L, derived[0].value());
        assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, derived[0].relation());
        BoolQueryBuilder selfErased = ((HybridFusionQueryBuilder) settled.query()).buildSelfErasedQuery();
        assertTrue(
            "no Tail means no filter clause, so every document the rescore can reach is one fusion ranked",
            selfErased.filter().isEmpty()
        );
        assertEquals("and the Top is the ranked window", 2, selfErased.should().size());
    }

    /** A search pipeline with response processors runs them before a derived total could reach the response: no counting. */
    @SneakyThrows
    public void testRewrite_whenThePipelineHasResponseProcessors_thenLegsDoNotCount() {
        initClusterUtilWithPipeline("rp", "{\"response_processors\":[{\"rename_field\":{\"field\":\"a\",\"target_field\":\"b\"}}]}");
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        List<SearchRequest> legs = legRequestsFor(
            new SearchRequest(INDEX_NAME).pipeline("rp").source(new SearchSourceBuilder().query(hybrid).size(2)),
            hybrid,
            new TotalHits[1]
        );
        assertEquals(List.of(-1, -1), trackTotalHitsOf(legs));
    }

    /** The cluster of {@link #initClusterUtil}, plus one named search pipeline with the given JSON config. */
    @SneakyThrows
    private void initClusterUtilWithPipeline(final String id, final String json) {
        initClusterUtil(null);
        org.opensearch.search.pipeline.PipelineConfiguration configuration = new org.opensearch.search.pipeline.PipelineConfiguration(
            id,
            new org.opensearch.core.common.bytes.BytesArray(json),
            org.opensearch.core.xcontent.MediaTypeRegistry.JSON
        );
        when(clusterService.state().metadata().custom(SearchPipelineMetadata.TYPE)).thenReturn(
            new SearchPipelineMetadata(Map.of(id, configuration))
        );
    }

    /**
     * The technique counters increment on the <b>production route</b>, not only when the counting method is called
     * directly. This is the one assertion that pins the call site in {@code doRewriteFused}: the technique is not knowable
     * at parse time for {@code fusion: "pipeline"}, so the increment has to happen at rewrite, and without this a deleted
     * call would leave every other test in this class green.
     *
     * <p>Also pins the relationship the counters are read as: the resolver request counter is incremented at parse and the
     * technique counters at rewrite, so a request that reaches the rewrite contributes exactly one of each.
     */
    @SneakyThrows
    public void testRewrite_incrementsTheResolverTechniqueCountersOnTheProductionRoute() {
        NeuralSearchSettingsAccessor statsAccessor = mock(NeuralSearchSettingsAccessor.class);
        when(statsAccessor.isStatsEnabled()).thenReturn(true);
        EventStatsManager.instance().initialize(statsAccessor);
        EventStatsManager.instance().reset();

        SearchSourceBuilder source = new SearchSourceBuilder().size(2).trackTotalHits(false);
        HybridQueryBuilder hybrid = fused(QueryBuilders.termQuery(TEXT_FIELD_NAME, "a"), QueryBuilders.termQuery(TEXT_FIELD_NAME, "b"));
        driveWholeSource(new SearchRequest(INDEX_NAME).source(source.query(hybrid)), new ArrayList<>());

        // fused() configures min_max + arithmetic_mean.
        assertEquals(
            "the rewrite is what knows the technique, so it is what counts it",
            1L,
            EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS.getEventStat().getValue()
        );
        assertEquals(1L, EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS.getEventStat().getValue());
        assertEquals(
            "a technique the request did not use stays at zero",
            0L,
            EventStatName.HYBRID_QUERY_FUSION_NORM_RRF_EXECUTIONS.getEventStat().getValue()
        );
        assertEquals(0L, EventStatName.HYBRID_QUERY_FUSION_COMB_RRF_EXECUTIONS.getEventStat().getValue());
    }
}
