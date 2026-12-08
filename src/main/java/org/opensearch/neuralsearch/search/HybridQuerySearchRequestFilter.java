/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search;

import org.opensearch.core.action.ActionListener;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

import org.apache.lucene.search.BooleanClause;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchType;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;
import org.opensearch.neuralsearch.query.DefaultFusion;
import org.opensearch.neuralsearch.query.FusedWindowGuardRescorerBuilder;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
import org.opensearch.neuralsearch.query.ObservedSourceSizes;
import org.opensearch.neuralsearch.search.explain.FusedExplanationMerger;
import org.opensearch.neuralsearch.search.explain.FusedFirstPassMarker;
import org.opensearch.neuralsearch.search.profile.FusedLegProfileMerger;
import org.opensearch.neuralsearch.util.HybridQueryUtil;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.internal.SearchContext;
import org.opensearch.tasks.Task;

import lombok.extern.log4j.Log4j2;

/**
 * An ActionFilter that rejects wrapped classic hybrid queries, automatically disables batched reduction for supported
 * top-level classic hybrid queries, and attaches per-leg profiling to fused hybrids.
 *
 * This filter intercepts all search requests and checks if they contain a hybrid query.
 * If a hybrid query is detected with search_type=dfs_query_then_fetch, the request is rejected.
 * If a hybrid query is detected, it unconditionally sets batchedReduceSize to Integer.MAX_VALUE
 * to disable batched reduction, regardless of any user-specified value.
 *
 * This prevents the "topDocs already consumed" error that occurs when:
 * 1. Hybrid query is executed
 * 2. Batched reduction triggers (QueryPhaseResultConsumer.consume)
 * 3. TopDocs are consumed before NormalizationProcessor can access them
 *
 * Note: The batched_reduce_size parameter is not honored for hybrid queries because
 * batched reduction is fundamentally incompatible with hybrid query processing.
 * The NormalizationProcessor requires access to all shard results simultaneously
 * to perform score normalization and combination.
 *
 * This filter works transparently without any pipeline or query configuration.
 *
 * Ahead of all of that, a classic hybrid that no search pipeline would combine — neither a normalization nor a score-ranker
 * processor applies to the request — is switched to fused mode with the default techniques, as if it carried
 * {@code fusion: {}}, instead of answering with each shard's uncombined sub-query results (see {@link DefaultFusion}).
 *
 * The same seam carries fused mode's coordinator-side reporting — per-leg profiling, {@code explain}, and a leg cut short
 * by a soft {@code timeout}: a fused hybrid runs its legs as sub-searches during the coordinator rewrite, and this is the
 * one place that both sees the query as the user submitted it and still owns the response listener, so it can hand the legs
 * somewhere to publish what they know and merge it into the response on the way out. It carries what fused mode changes
 * in the response itself the same way: a {@code hits.total} derived from the legs, a page assembled from them, and a page
 * kept to the documents fusion ranked. See {@link #attachFusedReporting}.
 *
 */
@Log4j2
public class HybridQuerySearchRequestFilter implements ActionFilter {

    /**
     * Value to disable batched reduction.
     * Setting batchedReduceSize to Integer.MAX_VALUE effectively disables batched reduction
     * since the buffer will never reach this threshold.
     */
    private static final int DISABLE_BATCHED_REDUCE = Integer.MAX_VALUE;

    /**
     * Order of this filter in the filter chain.
     * Lower values execute first. We use 0 to ensure this runs early.
     */
    @Override
    public int order() {
        return 0;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        // only intercept search actions
        if (SearchAction.NAME.equals(action) && request instanceof SearchRequest) {
            // A classic hybrid that no search pipeline would combine runs in fused mode with the default techniques, on a copy
            // of the request: the caller's request stays as written. First, because it decides which of the paths below the
            // request takes: a request that now carries fusion needs neither classic workaround, and attachFusedReporting
            // attaches to the copy's query.
            SearchRequest searchRequest = DefaultFusion.applyTo((SearchRequest) request);
            if (searchRequest != request) {
                request = (Request) searchRequest;
            }

            if (containsWrappedClassicHybridQuery(searchRequest)) {
                listener.onFailure(new IllegalArgumentException(HybridQueryUtil.HYBRID_QUERY_MUST_BE_TOP_LEVEL_MESSAGE));
                return;
            }

            // These workarounds apply to CLASSIC hybrid only. Resolver (fused) mode self-erases at the coordinator into
            // a standard bool query and never produces the sentinel CompoundTopDocs format, so it is DFS-compatible and
            // safe with batched reduction — the mode-aware check below skips it.
            if (containsClassicHybridQuery(searchRequest)) {
                if (searchRequest.searchType() == SearchType.DFS_QUERY_THEN_FETCH) {
                    listener.onFailure(new IllegalArgumentException(HybridQueryUtil.HYBRID_QUERY_DFS_SEARCH_TYPE_NOT_SUPPORTED_MESSAGE));
                    return;
                }
                if (searchRequest.getBatchedReduceSize() != DISABLE_BATCHED_REDUCE) {
                    log.debug(
                        String.format(
                            Locale.ROOT,
                            "Hybrid query detected, disabling batched reduction to prevent 'topDocs already consumed' error. "
                                + "Original batched_reduce_size: %d, new value: %d. "
                                + "Note: batched_reduce_size is not honored for hybrid queries.",
                            searchRequest.getBatchedReduceSize(),
                            DISABLE_BATCHED_REDUCE
                        )
                    );
                    searchRequest.setBatchedReduceSize(DISABLE_BATCHED_REDUCE);
                }
            }
        }
        chain.proceed(task, action, request, attachFusedReporting(action, request, listener));
    }

    /**
     * The response listener to proceed with: when a request carries at least one fused {@code hybrid} and there is something
     * for it to report, hand the relevant hybrids consumers writing into request-scoped mergers — the legs' profile trees,
     * what the coordinator itself spent fanning them out and fusing them, the per-leg breakdown behind each fused score, and
     * whether a soft {@code timeout} truncated a leg — and wrap the listener so what those mergers collected reaches the
     * response. Otherwise the caller's own listener, unchanged.
     *
     * <p>No side channel is needed: the {@link HybridQueryBuilder} instances reachable from {@code source().query()} here
     * are the same instances rewrite round 1 runs on, so attaching to them directly is enough. Nothing happens when there is
     * nothing to report, and nothing happens to the response when nothing was ever collected.
     *
     * <p>The three reports attach on different conditions, because they answer to different things:
     * <ul>
     *   <li>{@code profile} — every fused hybrid the request fans out, since each gets its own labelled entry in the
     *       profile section.</li>
     *   <li>{@code explain} — only when the fused hybrid <b>is</b> the request's top-level query, because a hit's
     *       explanation is a single tree describing that hit's score: for a fused hybrid nested inside a container (or one of
     *       several siblings) the fused score is an input to the enclosing query's own scoring, not the hit's score, and
     *       replacing the tree would describe the wrong thing. Those requests keep core's own explanation, which correctly
     *       describes the query round 2 ran.</li>
     *   <li>{@code timed_out} — every fused hybrid, and <b>not</b> conditional on the request having asked for a diagnostic:
     *       a leg the timeout truncated narrows the window every client's ranking comes out of, so it is part of the answer
     *       rather than part of the instrumentation. It is instead conditional on {@link #mayHitASoftTimeout}, so that a
     *       request which cannot time out costs nothing.</li>
     * </ul>
     *
     * <p>Three more consumers change the response itself rather than report on it, and attach only when the fused hybrid
     * is the request's top-level query, since what each carries is the request's own count or page:
     * <ul>
     *   <li>{@code hits.total} derived from the legs — when the request wants a count beyond the window and its shape
     *       leaves the Tail nothing else to do ({@link #mayDeriveTotalHitsFromLegs}).</li>
     *   <li>the page assembled from the legs, the fast path — when the request's shape could be answered from the legs
     *       alone ({@link #mayTakeFastPath}).</li>
     *   <li>the page kept to the ranked window — when the request pages the fused ranking and round 2 may carry the Tail
     *       ({@link #mayKeepThePageToTheRanking}).</li>
     * </ul>
     *
     * <p>This runs before search request processors do, so it decides on the hybrids the request carries <b>as submitted,
     * with {@code profile}, {@code explain}, {@code timeout} and the rest of the request's shape as submitted</b>. A
     * pipeline that replaces or wraps the query — or changes any of them — is outside that boundary. For the reports, the
     * request still answers correctly; it simply carries no fused detail. The totals and fast-path consumers re-check what
     * they rely on at the rewrite and otherwise leave round 2 to answer. Whether the page is kept to the ranked window is
     * decided here too, and that one shows in the page: a hybrid that core's {@code filter_query} wraps in a {@code bool},
     * or a request whose sort or Tail a processor changes after this decided, can come back with round 2's page as it is,
     * Tail-only documents at score {@code 0} included (see {@link #mayKeepThePageToTheRanking}).
     */
    @SuppressWarnings("unchecked")
    private <Request extends ActionRequest, Response extends ActionResponse> ActionListener<Response> attachFusedReporting(
        final String action,
        final Request request,
        final ActionListener<Response> listener
    ) {
        if (SearchAction.NAME.equals(action) == false || (request instanceof SearchRequest) == false) {
            return listener;
        }
        SearchSourceBuilder source = ((SearchRequest) request).source();
        if (Objects.isNull(source) || Objects.isNull(source.query())) {
            return listener;
        }
        boolean profiled = source.profile();
        boolean mayTimeOut = mayHitASoftTimeout(source);
        // explain() is a nullable Boolean on the source — unset means "not explained", so it cannot be unboxed.
        boolean explained = Boolean.TRUE.equals(source.explain());
        // A fused request carrying a rescore reaches the coordinator with unranked documents demoted to the guard's
        // sentinel score; that has to be mapped back before the response is handed on. See FusedRescoreScoreNormalizer.
        boolean rescored = Objects.nonNull(source.rescores()) && source.rescores().isEmpty() == false;
        boolean countsBeyondWindow = mayDeriveTotalHitsFromLegs(source);
        boolean fastPathShape = mayTakeFastPath(source);
        boolean trimsToRankedPage = mayKeepThePageToTheRanking(source);
        // A profiled request keeps two rounds, but its page is the page its unprofiled twin would return, so it can teach
        // the fetch gate the same _source size — and its coordinator entry reports that twin's verdict, which is then
        // about a warmed gate on the next unprofiled request rather than a cold one (see FastPathDecision).
        boolean profiledFastPathTwin = profiled && mayTakeFastPathWithoutProfile(source);
        if (profiled == false
            && mayTimeOut == false
            && explained == false
            && rescored == false
            && countsBeyondWindow == false
            && fastPathShape == false
            && trimsToRankedPage == false) {
            return listener;
        }
        FusedHybridFinder finder = new FusedHybridFinder();
        // accept, not visit: the finder has to be the only thing driving the descent, or a builder that recurses in its own
        // visit would carry the walk past the fused hybrid the finder just stopped at.
        finder.accept(source.query());
        if (finder.found.isEmpty()) {
            return listener;
        }
        FusedLegProfileMerger legProfileMerger = null;
        if (profiled) {
            legProfileMerger = new FusedLegProfileMerger();
        }
        FusedLegTimeoutMerger timeoutMerger = null;
        if (mayTimeOut) {
            timeoutMerger = new FusedLegTimeoutMerger();
        }
        for (int i = 0; i < finder.found.size(); i++) {
            HybridQueryBuilder hybrid = finder.found.get(i);
            if (Objects.nonNull(legProfileMerger)) {
                // One label per hybrid, shared by both consumers: the legs' entries and the coordinator's entry for the same
                // hybrid have to name it the same way for the profile section to read as one query.
                String hybridLabel = String.format(Locale.ROOT, "hybrid_%d", i);
                hybrid.legProfileConsumer(legProfileMerger.forHybrid(hybridLabel));
                hybrid.fusionTimingConsumer(legProfileMerger.forHybridTiming(hybridLabel));
                // A profiled request keeps two rounds, so no hits consumer marks the request's own hybrid for the rewrite;
                // this does, for the coordinator entry's fast_path report alone (see FastPathDecision). The finder visits
                // the root first, so found.get(0) is the request's own query when it is a fused hybrid.
                hybrid.fastPathReportRoot(i == 0 && hybrid == source.query());
            }
            if (Objects.nonNull(timeoutMerger)) {
                hybrid.legTimeoutConsumer(timeoutMerger.consumer());
            }
        }
        FusedExplanationMerger explanationMerger = null;
        // Identity, not instanceof: the finder stops at a fused hybrid, so a top-level one is necessarily the only one found,
        // and the check is exactly "the hit's score is this hybrid's fused score".
        if (explained && finder.found.get(0) == source.query()) {
            explanationMerger = new FusedExplanationMerger();
            finder.found.get(0).fusedExplanationConsumer(explanationMerger.consumer());
        }
        // Passing the gate above is not the same as having something to report: an explained request whose fused hybrid is
        // nested reaches here with no merger attached at all, since explain deliberately declines a hybrid that is not the
        // request's own query. Hand the caller's listener back untouched rather than wrapping it to do nothing.
        // The guard is installed only for a fused hybrid that IS the request's own query — the position guard in
        // HybridQueryBuilder refuses a rescore alongside any other shape — so that identity test is the condition under
        // which a sentinel, or the guard's first-pass marker, can appear in the hits.
        //
        // It is exact only given something core does not guarantee. This filter reads the source as SUBMITTED, while the
        // guard is installed during the rewrite, and search request processors run in between: TransportSearchAction calls
        // transformRequest first and rewrites only inside its callback. A processor that ADDS a rescore to a fused request,
        // or that replaces the source with a fused hybrid and a rescore, installs a guard this gate had already declined to
        // handle, and both the band and the marker then reach the response undecoded. neural_sparse_two_phase_processor
        // adds a rescorer but walks only bool and neural clauses, so it never fires on a fused hybrid;
        // agentic_query_translator, however, replaces the source in place with whatever query its agent returns, which can
        // be a fused hybrid with a rescore. That path is a known gap of this gate. Re-check this whenever a request
        // processor learns to write source.query() or source.rescores().
        // A total can be derived from the legs only for the request's own query — nested, the legs' union is not what the
        // enclosing clause counts. mayDeriveTotalHitsFromLegs already required the root to be a fused hybrid, and the finder
        // visits the root first, so found.get(0) is that root. The consumer's presence is what lets the rewrite drop the
        // Tail for totals at all (see HybridFusionOrchestrator#buildFusedQuery), so an unregistered filter changes nothing.
        FusedTotalHitsMerger totalHitsMerger = null;
        if (countsBeyondWindow) {
            // mayDeriveTotalHitsFromLegs required the root to be a fused hybrid, and the finder visits the root first, so
            // found.get(0) is the request's own query — the only one a leg-derived total may be attached to.
            totalHitsMerger = new FusedTotalHitsMerger();
            finder.found.get(0).fusedTotalHitsConsumer(totalHitsMerger.consumer());
        }
        // The fast path answers from the legs alone and swaps the page in here; like the totals, only for the request's own
        // query, and its presence is what lets the rewrite skip round 2 at all (see HybridFusionOrchestrator#buildFusedResult).
        FusedHitsMerger hitsMerger = null;
        if (fastPathShape && finder.found.get(0) == source.query()) {
            hitsMerger = new FusedHitsMerger();
            finder.found.get(0).fusedHitsConsumer(hitsMerger.consumer());
        }
        // A fused page ends at the ranked documents; like the two above, only for the request's own query, which
        // mayKeepThePageToTheRanking already required the root to be — the finder visits it first, so it is found.get(0).
        FusedRankedPageTrimmer rankedPageTrimmer = null;
        if (trimsToRankedPage) {
            rankedPageTrimmer = new FusedRankedPageTrimmer();
            finder.found.get(0).fusedRankedPageConsumer(rankedPageTrimmer.consumer());
        }
        final boolean guardInstalled = rescored && finder.found.get(0) == source.query();
        if (Objects.isNull(legProfileMerger)
            && Objects.isNull(timeoutMerger)
            && Objects.isNull(explanationMerger)
            && Objects.isNull(totalHitsMerger)
            && Objects.isNull(hitsMerger)
            && Objects.isNull(rankedPageTrimmer)
            && guardInstalled == false) {
            return listener;
        }
        final FusedLegProfileMerger profiles = legProfileMerger;
        final FusedLegTimeoutMerger timeouts = timeoutMerger;
        final FusedExplanationMerger explanations = explanationMerger;
        final FusedTotalHitsMerger totals = totalHitsMerger;
        final FusedHitsMerger assembled = hitsMerger;
        final FusedRankedPageTrimmer rankedPage = rankedPageTrimmer;
        return ActionListener.wrap(response -> {
            if ((response instanceof SearchResponse) == false) {
                listener.onResponse(response);
                return;
            }
            SearchResponse merged = (SearchResponse) response;
            // First, before anything annotates hits: on the fast path round 2 ran empty and the page assembled from the
            // legs is the response's hits. On the two-round path nothing was assembled and this is a no-op.
            if (Objects.nonNull(assembled)) {
                merged = assembled.getMergedResponse(merged);
            }
            // Then, still before anything annotates hits: drop the Tail-only documents round 2 put on a page reaching past
            // the ranked window, so every later step sees the hits that are returned. A no-op on an assembled page. The
            // search pipeline's response processors are not among those steps: core ran them before this listener, on
            // round 2's page as it was (see FusedRankedPageTrimmer).
            if (Objects.nonNull(rankedPage)) {
                merged = rankedPage.getMergedResponse(merged);
            }
            // One rebuild carrying both overrides, rather than one per report: each rebuild has to re-pass every field of
            // the response it is replacing, so chaining them would multiply the places a newly-added core field could be
            // dropped from. Never clears timed_out — the response's own flag is an input to the OR, not something to
            // overwrite: round 2 can time out on its own.
            merged = FusedResponseRebuilder.rebuild(
                merged,
                Objects.nonNull(profiles) ? profiles.mergedProfileResults(merged) : null,
                merged.isTimedOut() || (Objects.nonNull(timeouts) && timeouts.anyLegTimedOut())
            );
            // Three steps, in this order and after the rebuild, so each lands on the response actually returned — every one
            // of them reaches the hits by reference, and the normalizer's own rebuild passes the same SearchHit instances
            // through. Decode the guard's band first, so the explanation merger compares each tree with the score the caller
            // will see and a fallback node names that score. Then merge, which replaces the guard's first-pass marker on the
            // hits fusion ranked. Then strip the markers left anywhere else — the guard marks every first pass it explains,
            // including those of inner hits, top_hits buckets and completion suggestions that ask for explain on their own,
            // and whether or not the request itself was explained (see FusedFirstPassMarker).
            if (guardInstalled) {
                merged = FusedRescoreScoreNormalizer.normalize(merged, FusedWindowGuardRescorerBuilder.UNRANKED_SCORE);
            }
            if (Objects.nonNull(explanations)) {
                merged = explanations.getMergedResponse(merged);
            }
            if (guardInstalled) {
                FusedFirstPassMarker.stripAll(merged);
            }
            // Last, on the response that is actually returned: the derived hits.total replaces round 2's own, which counted
            // the fused window because the Tail was dropped. A rewrite that kept the Tail derived nothing, and this is a no-op.
            if (Objects.nonNull(totals)) {
                merged = totals.getMergedResponse(merged);
            }
            // What this request's page actually weighed, per index: the fast path's fetch-volume gate learns the
            // _source size of a returned document from here, on either path — the two-round page carries the same
            // _source the assembled one would — so that a request whose shape it could answer is refused when the
            // documents are too large to over-fetch, text included (see ObservedSourceSizes).
            if (Objects.nonNull(assembled) || profiledFastPathTwin) {
                ObservedSourceSizes.record(source, merged.getHits());
            }
            listener.onResponse((Response) merged);
        }, listener::onFailure);
    }

    /**
     * Whether the request's page may have to be kept to a fused hybrid's ranked window: its top-level query is a fused
     * hybrid, the request pages the fused ranking ({@code HybridQueryBuilder#requestPagesTheFusedRanking}), and round 2
     * may carry the Tail, the only way a document fusion did not rank reaches the page
     * ({@code HybridQueryBuilder#requestShapeMayKeepTheTail}) — a Top-only request's page holds ranked documents alone, so
     * leaving it out costs nothing.
     *
     * <p>Decided on the request as submitted, and only the first two conditions are re-checked, by the rewrite, on the
     * request core executes. A search request processor that takes either away between here and there — core's
     * {@code filter_query} wraps the hybrid, or a processor sorts by a field — therefore leaves the page as round 2
     * returns it, as it would for the same request submitted in that shape. The third is read here alone: a processor that
     * adds the Tail after this declined — sets {@code track_total_hits}, adds an aggregation — leaves Tail-only documents
     * at score {@code 0} on the page, since nothing was attached for the rewrite to publish to, and so does one that
     * supplies either of the first two after this declined (drops a field sort). One that takes the Tail away leaves a
     * trimmer with nothing to drop.
     *
     * <p>A fused hybrid that is a direct leg of an enclosing fused hybrid is the top-level query of its own leg sub-search,
     * which re-enters this filter (see {@link FusedHybridFinder}), so it is gated here too. Its leg request has no sort,
     * aggregation, highlight or collapse, and counts totals only when the enclosing rewrite asked its legs to: then its
     * round 2 may keep the Tail and its page is trimmed; otherwise it is Top-only. Either way the enclosing fusion is
     * handed the nested ranking alone. A fused hybrid inside a container query — at the request's root or in a leg — is
     * not the top-level query and is not trimmed: the container decides which of its hits match and how they score, so
     * the ranked window is not the page's ranking.
     */
    private static boolean mayKeepThePageToTheRanking(final SearchSourceBuilder source) {
        if ((source.query() instanceof HybridQueryBuilder) == false) {
            return false;
        }
        HybridQueryBuilder hybrid = (HybridQueryBuilder) source.query();
        return Objects.nonNull(hybrid.fusion())
            && HybridQueryBuilder.requestPagesTheFusedRanking(source)
            && HybridQueryBuilder.requestShapeMayKeepTheTail(source);
    }

    /**
     * Whether the request could be answered from a fused hybrid's legs alone, with no round 2: its top-level query is a
     * fused hybrid and its shape has nothing round 2 is needed for (see {@code HybridQueryBuilder#requestShapeAllowsFastPath}
     * — no aggregations, highlight, sort, collapse, search_after, min_score, rescore, script_fields, profile or exact
     * totals). O(fields) like the totals gate; the leg-side and pipeline checks happen in the rewrite, where the legs and
     * the resolved pipeline are known.
     */
    private static boolean mayTakeFastPath(final SearchSourceBuilder source) {
        if ((source.query() instanceof HybridQueryBuilder) == false || Objects.isNull(((HybridQueryBuilder) source.query()).fusion())) {
            return false;
        }
        return HybridQueryBuilder.requestShapeAllowsFastPath(source);
    }

    /** {@link #mayTakeFastPath} for the request as it would be without {@code profile: true}. */
    private static boolean mayTakeFastPathWithoutProfile(final SearchSourceBuilder source) {
        if ((source.query() instanceof HybridQueryBuilder) == false || Objects.isNull(((HybridQueryBuilder) source.query()).fusion())) {
            return false;
        }
        return HybridQueryBuilder.requestShapeAllowsFastPathWithoutProfile(source);
    }

    /**
     * Whether the request could have its {@code hits.total} answered from the legs instead of the Tail: its top-level
     * query is a fused hybrid, it wants a count beyond the fused window — totals unset (core's default threshold) or an
     * integer threshold — and its shape leaves the Tail nothing else to do (aggregations, highlight, a sort other than
     * {@code _score} descending, collapse, {@code search_after} and {@code min_score} all keep the Tail whatever the legs
     * report, so for them there is nothing to attach and no reason to ask the legs to count). O(1) on purpose, like
     * {@link #mayHitASoftTimeout}: this gate runs on every search, and the query-tree walk that follows is only worth
     * paying for a request that can actually use the result. {@code false} for totals disabled (round 2 is Top-only already)
     * and for exact totals (only the Tail can count the union exactly).
     */
    private static boolean mayDeriveTotalHitsFromLegs(final SearchSourceBuilder source) {
        if ((source.query() instanceof HybridQueryBuilder) == false || Objects.isNull(((HybridQueryBuilder) source.query()).fusion())) {
            return false;
        }
        Integer trackTotalHitsUpTo = source.trackTotalHitsUpTo();
        boolean countsBeyondWindow = Objects.isNull(trackTotalHitsUpTo)
            || (trackTotalHitsUpTo != SearchContext.TRACK_TOTAL_HITS_DISABLED
                && trackTotalHitsUpTo != SearchContext.TRACK_TOTAL_HITS_ACCURATE);
        return countsBeyondWindow && HybridQueryBuilder.requestShapeAllowsDerivedTotalHits(source);
    }

    /**
     * Whether a leg of this request could be cut short by a soft {@code timeout}, and therefore whether it is worth walking
     * the query to find fused hybrids to watch. False for the overwhelming majority of searches, which set no timeout at all
     * — and that is the point: without this gate every search reaching this filter would pay a query-tree walk to discover
     * something that could not have happened.
     *
     * <p>Reads the request's own {@code timeout} only. The cluster-wide {@code search.default_search_timeout} would apply to
     * a leg sub-search as much as to any other search and is <b>not</b> covered here: it is unset by default, and consulting
     * it means holding cluster settings and re-reading them per request on a path whose whole justification is that it is
     * free. A cluster that sets it and a request that relies on it will see the response's own {@code timed_out} for round 2
     * and no fused contribution. The gap shows in the page as well as in the flag: a leg the cluster default truncated
     * narrows the ranked window, and because a fused page ends at its ranked documents, a page reaching past them can come
     * back short or empty with {@code timed_out: false}, which reads exactly like the end of the ranking.
     */
    private static boolean mayHitASoftTimeout(final SearchSourceBuilder source) {
        return Objects.nonNull(source.timeout());
    }

    /**
     * Collects the fused {@code hybrid} queries this request fans out itself, in walk order. Descends for itself and keys
     * by identity, because core's {@code visit} implementations disagree about recursing — see
     * {@code HybridQueryBuilder.LegSearchCounter}, which uses the same shape for the fan-out ceiling — and reads a
     * {@code neural_knn}'s filter, which its {@code visit} does not expose ({@link HybridQueryBuilder#neuralKnnFilter}).
     *
     * <p>The walk stops at a fused hybrid rather than descending into it. A fused hybrid below another one is a leg of
     * that one, and a leg sub-search is a search action of its own: it re-enters this filter, gets its own merger, and
     * labels its legs itself, so the outer request must not number it too. That is what makes {@code hybrid_N} mean "the
     * Nth fused hybrid this request fans out" — a contiguous numbering over siblings, with nesting expressed by the label
     * path a leg's entries carry rather than by the index. Classic hybrids are walked through, since they fan nothing out;
     * one that holds a fused hybrid is refused later, in its own rewrite, and this walk runs before that. Stopping is only
     * sound while this visitor owns the whole descent, so it has to be entered by handing the query to {@link #accept} —
     * {@code query.visit(finder)} would let the query's own {@code visit} carry on into its children after {@code accept}
     * declined to.
     */
    private static final class FusedHybridFinder implements QueryBuilderVisitor {
        private final Set<QueryBuilder> entered = Collections.newSetFromMap(new IdentityHashMap<>());
        private final List<HybridQueryBuilder> found = new ArrayList<>();

        @Override
        public void accept(final QueryBuilder queryBuilder) {
            if (entered.add(queryBuilder) == false) {
                return;
            }
            if (queryBuilder instanceof HybridQueryBuilder && Objects.nonNull(((HybridQueryBuilder) queryBuilder).fusion())) {
                found.add((HybridQueryBuilder) queryBuilder);
                return;
            }
            queryBuilder.visit(this);
            QueryBuilder neuralKnnFilter = HybridQueryBuilder.neuralKnnFilter(queryBuilder);
            if (Objects.nonNull(neuralKnnFilter)) {
                accept(neuralKnnFilter);
            }
        }

        @Override
        public QueryBuilderVisitor getChildVisitor(final BooleanClause.Occur occur) {
            return this;
        }
    }

    /**
     * Find a classic hybrid below another query builder before conversion to Lucene queries. This catches branches that
     * Lucene wrappers do not expose, notably the negative branch of a boosting query.
     */
    private boolean containsWrappedClassicHybridQuery(final SearchRequest searchRequest) {
        if (Objects.isNull(searchRequest.source()) || Objects.isNull(searchRequest.source().query())) {
            return false;
        }
        QueryBuilder query = searchRequest.source().query();
        if (query instanceof HybridQueryBuilder || isCollapseInnerHitsExpansionShape(query)) {
            return false;
        }
        WrappedClassicHybridFinder finder = new WrappedClassicHybridFinder();
        finder.accept(query);
        return finder.found;
    }

    /**
     * Core expands collapse inner hits through an internal bool query containing the original hybrid in {@code must}
     * and one group constraint in {@code filter} or {@code must_not}. The shard searcher already recognizes and safely
     * transforms this shape. Letting the generic wrapped-query check reject it would break supported collapse requests.
     */
    private boolean isCollapseInnerHitsExpansionShape(final QueryBuilder query) {
        if ((query instanceof BoolQueryBuilder) == false) {
            return false;
        }
        BoolQueryBuilder boolQuery = (BoolQueryBuilder) query;
        if (boolQuery.must().size() != 1
            || boolQuery.should().isEmpty() == false
            || boolQuery.filter().size() + boolQuery.mustNot().size() != 1) {
            return false;
        }
        QueryBuilder mustQuery = boolQuery.must().getFirst();
        return mustQuery instanceof HybridQueryBuilder hybridQueryBuilder && Objects.isNull(hybridQueryBuilder.fusion());
    }

    private static final class WrappedClassicHybridFinder implements QueryBuilderVisitor {
        private final Set<QueryBuilder> entered = Collections.newSetFromMap(new IdentityHashMap<>());
        private boolean found;

        @Override
        public void accept(final QueryBuilder queryBuilder) {
            if (found || entered.add(queryBuilder) == false) {
                return;
            }
            if (queryBuilder instanceof HybridQueryBuilder hybridQueryBuilder && Objects.isNull(hybridQueryBuilder.fusion())) {
                found = true;
                return;
            }
            // A classic hybrid inside a nested query is a supported scorer path and protects the #1946 regression.
            if (queryBuilder instanceof NestedQueryBuilder) {
                return;
            }
            queryBuilder.visit(this);
            QueryBuilder neuralKnnFilter = HybridQueryBuilder.neuralKnnFilter(queryBuilder);
            if (Objects.nonNull(neuralKnnFilter)) {
                accept(neuralKnnFilter);
            }
        }

        @Override
        public QueryBuilderVisitor getChildVisitor(final BooleanClause.Occur occur) {
            return this;
        }
    }

    /**
     * Check if the search request's top-level query is a CLASSIC hybrid query (i.e. a {@link HybridQueryBuilder} with no
     * {@code fusion} block). Resolver (fused) mode is intentionally excluded — it needs neither the DFS rejection nor
     * the batched-reduce disable, since it self-erases into a standard query.
     *
     * @param searchRequest the search request to check
     * @return true if the request's top-level query is a classic (non-fused) hybrid query
     */
    private boolean containsClassicHybridQuery(SearchRequest searchRequest) {
        if (Objects.isNull(searchRequest.source())) {
            return false;
        }

        QueryBuilder query = searchRequest.source().query();
        if ((query instanceof HybridQueryBuilder) == false) {
            return false;
        }

        // Fused mode self-erases at the coordinator; the classic-only workarounds must not apply to it.
        return Objects.isNull(((HybridQueryBuilder) query).fusion());
    }
}
