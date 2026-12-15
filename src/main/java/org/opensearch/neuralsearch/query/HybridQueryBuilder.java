/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TotalHits;
import org.opensearch.Version;
import org.opensearch.action.search.MultiSearchResponse;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.CheckedConsumer;
import org.opensearch.common.SetOnce;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.LoggingDeprecationHandler;
import org.opensearch.common.logging.HeaderWarning;
import org.opensearch.core.ParseField;
import org.opensearch.ExceptionsHelper;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.ParsingException;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentLocation;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.query.AbstractQueryBuilder;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.InnerHitContextBuilder;
import org.opensearch.index.query.MatchNoneQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryCoordinatorContext;
import org.opensearch.index.query.QueryRewriteContext;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.index.query.Rewriteable;
import org.opensearch.index.query.QueryShardException;
import org.opensearch.index.query.TemplateQueryBuilder;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.index.query.QueryBuilderVisitor;
import org.opensearch.search.SearchService;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.ScoreSortBuilder;
import org.opensearch.search.sort.SortBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.transport.client.Client;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.log4j.Log4j2;
import org.opensearch.neuralsearch.fusion.ScalarNormalizer;
import org.opensearch.neuralsearch.fusion.ScalarNormalizers;
import org.opensearch.neuralsearch.processor.NormalizationProcessor;
import org.opensearch.neuralsearch.processor.RRFProcessor;
import org.opensearch.neuralsearch.processor.normalization.ScoreNormalizationFactory;
import org.opensearch.neuralsearch.processor.normalization.L2ScoreNormalizationTechnique;
import org.opensearch.neuralsearch.processor.normalization.ZScoreNormalizationTechnique;
import org.opensearch.neuralsearch.search.FusedLegTimeoutMerger;
import org.opensearch.neuralsearch.search.FusedHitsMerger;
import org.opensearch.neuralsearch.search.FusedRankedPageTrimmer;
import org.opensearch.neuralsearch.search.FusedTotalHitsMerger;
import org.opensearch.neuralsearch.search.explain.FusedDocExplanations;
import org.opensearch.neuralsearch.search.explain.FusedExplanationMerger;
import org.opensearch.neuralsearch.search.profile.FastPathDecision;
import org.opensearch.neuralsearch.search.profile.FusedCoordinatorTimings;
import org.opensearch.neuralsearch.search.profile.FusedLegProfileMerger;
import org.opensearch.neuralsearch.stats.events.EventStatName;
import org.opensearch.neuralsearch.util.NeuralSearchClusterUtil;
import org.opensearch.neuralsearch.stats.events.EventStatsManager;

import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_ENABLED;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES;
import static org.opensearch.neuralsearch.common.MinClusterVersionUtil.MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY;
import static org.opensearch.neuralsearch.common.MinClusterVersionUtil.isClusterOnOrAfterMinReqVersionForPaginationInHybridQuery;
import static org.opensearch.neuralsearch.common.MinClusterVersionUtil.isVersionOnOrAfterMinReqVersionForFusedModeInHybridQuery;
import org.opensearch.neuralsearch.processor.combination.GeometricMeanScoreCombinationTechnique;
import org.opensearch.neuralsearch.processor.combination.HarmonicMeanScoreCombinationTechnique;
import org.opensearch.neuralsearch.processor.combination.ScoreCombinationUtil;

/**
 * Class abstract creation of a Query type "hybrid". Hybrid query will allow execution of multiple sub-queries and
 * collects score for each of those sub-query.
 */
@Log4j2
@Getter
@Setter
@Accessors(chain = true, fluent = true)
@NoArgsConstructor
public final class HybridQueryBuilder extends AbstractQueryBuilder<HybridQueryBuilder> {
    public static final String NAME = "hybrid";

    private static final ParseField QUERIES_FIELD = new ParseField("queries");
    private static final ParseField FILTER_FIELD = new ParseField("filter");
    private static final ParseField PAGINATION_DEPTH_FIELD = new ParseField("pagination_depth");
    private static final ParseField FUSION_FIELD = new ParseField("fusion");
    private static final String WEIGHTS_KEY = "weights";
    private static final ParseField WEIGHTS_FIELD = new ParseField(WEIGHTS_KEY);

    private final List<QueryBuilder> queries = new ArrayList<>();

    private Integer paginationDepth;

    /**
     * Request-level combination weights, one per {@link #queries} entry. The field belongs to the hybrid query and has
     * the same meaning in both execution modes: classic phase-results processing and fused coordinator rewrite each
     * create an immutable per-request combination technique without mutating the configured pipeline.
     */
    private List<Float> weights;

    /**
     * Resolver (fused) mode config: the raw inline {@code fusion} block from the query body, or the empty block
     * {@link DefaultFusion} sets on a copy of a classic hybrid that no search pipeline would combine. Its <b>presence</b> is
     * the resolver on/off flag; its <b>shape</b> carries the config. {@code null} = classic hybrid (byte-identical wire
     * form). A string {@code "pipeline"} is normalized to {@code {source: "pipeline"}} at parse.
     *
     * <p>A well-formed {@code fusion} block drives execution: {@link #doRewrite} routes to {@link #doRewriteFused}, which
     * fans the legs out and self-erases into a standard query on the coordinator.
     *
     * <p>Serialized over the transport wire behind a peer-stream-version gate, so a request carrying {@code fusion} keeps
     * a wire form a pre-fused-mode node can still read: the field is written only when the peer understands it, and its
     * absence costs a single {@code false} boolean.
     */
    private Map<String, Object> fusion;

    /**
     * Round-1 → round-2 bridge for the resolver (fused) mode. The async leg {@code MultiSearch} registered in
     * {@link #doRewriteFused} sets the self-erased standard query here; the next rewrite round returns it. {@code null}
     * on a freshly parsed builder (classic path never touches it).
     */
    private Supplier<QueryBuilder> fusedSupplier;

    /**
     * Fusion config projected onto this builder by an <b>enclosing</b> fused hybrid, when this builder is one of its legs.
     * A leg sub-search runs with the search pipeline pinned to {@code _none} (see
     * {@link CandidateScope#newLegRequest}), so a nested fused hybrid cannot resolve its own config from
     * the leg request; the enclosing rewrite hands down the config it already resolved from the user's request instead.
     * Only ever set on a private copy made by {@link #withResolvedFusionSpec}, never parsed, never serialized, and
     * deliberately absent from {@link #doEquals}/{@link #doHashCode} — exactly like {@link #fusedSupplier}.
     */
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private FusionSpec resolvedFusionSpec;

    /**
     * The request's {@code rescore}, confined to this hybrid's fused window at round 1 by {@link FusedRescoreScope}. Carried
     * on the marker for one reason: round 2 verifies the confinement landed on the request core is dispatching before it
     * hands the fused query over. {@code null} when the request has no rescore, and — like {@link #fusedSupplier} and
     * {@link #resolvedFusionSpec} — never parsed, never serialized, absent from {@link #doEquals}/{@link #doHashCode}.
     */
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private FusedRescoreScope fusedRescoreScope;

    /**
     * Set on a copy once the coordinator has accepted the request-level options of the builder it was made from, so the
     * rewrite rounds that follow — the rebuilt classic builder, the fused marker — do not repeat
     * {@link #requireValidRequestOptions}: a classic hybrid with a {@code neural} leg rewrites at least twice, and the
     * answer cannot change between rounds of one request. Carried by {@link #copyRequestOptionsTo} to those two copies and
     * cleared on a nested-leg copy, which its own leg request validates. Never parsed, never serialized, absent from
     * {@link #doEquals}/{@link #doHashCode}, like {@link #fusedSupplier}.
     */
    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private boolean requestOptionsAccepted;

    /**
     * Set only on the copy {@link DefaultFusion} makes of a classic hybrid that no search pipeline would combine: the request
     * source as the caller submitted it, whose query is the classic hybrid this builder copies with {@code fusion: {}}. Its
     * presence says that the fusion block came from the coordinator rather than from the request; it is read to explain a
     * fused-mode refusal or failure in those terms, and for the profile's {@code default_fusion} flag. Never parsed, never
     * serialized, absent from {@link #doEquals}/{@link #doHashCode}, like {@link #requestOptionsAccepted} — so a search request
     * processor that rebuilds the source from its JSON turns the copy into an explicit {@code fusion: {}}, answered and
     * counted as one.
     */
    @Getter(AccessLevel.PACKAGE)
    @Setter(AccessLevel.NONE)
    private SearchSourceBuilder submittedSource;

    /**
     * Where to publish this fused hybrid's leg profile trees. The setter is {@code HybridQuerySearchRequestFilter}'s attach
     * point: it runs before the coordinator rewrite and hands over a consumer when the request asks for {@code profile}, so
     * that the leg sub-searches run profiled and their trees reach the response. {@code null} — the normal case — means the
     * legs run unprofiled, exactly as an unprofiled request does. Never parsed, never serialized, absent from
     * {@link #doEquals}/{@link #doHashCode}, like {@link #fusedSupplier}.
     */
    private FusedLegProfileMerger.LegProfileConsumer legProfileConsumer;

    /**
     * Where to publish what the coordinator itself spent on this fused hybrid. Attached by the same setter call site, under
     * the same condition, as {@link #legProfileConsumer}: the two together are what make a profiled fused request account
     * for its whole {@code took} rather than only its shards. {@code null} — the normal case — means the spans are still
     * measured (a handful of {@code nanoTime} calls) and simply discarded. Never parsed, never serialized, absent from
     * {@link #doEquals}/{@link #doHashCode}.
     */
    private FusedLegProfileMerger.CoordinatorTimingConsumer fusionTimingConsumer;

    /**
     * Where to report that a leg of this fused hybrid was truncated by a soft {@code timeout}, so the response can say its
     * answer is incomplete. Attached by {@code HybridQuerySearchRequestFilter} on a <b>different</b> condition from the two
     * above: not "the request asked for a diagnostic" but "a soft timeout is possible at all", because a narrowed fusion
     * window changes the ranking every client sees and not only what a profiled request reports. {@code null} means nothing
     * reports it and the response carries core's own {@code timed_out} for round 2 alone. Never parsed, never serialized,
     * absent from {@link #doEquals}/{@link #doHashCode}.
     */
    private FusedLegTimeoutMerger.LegTimeoutConsumer legTimeoutConsumer;

    /**
     * Where to report the {@code hits.total} the fused rewrite derived from its legs, when that let round 2 run without the
     * Tail — see {@code HybridFusionOrchestrator#totalHitsFromLegs}. Attached by {@code HybridQuerySearchRequestFilter}
     * only when this hybrid is the request's own query and the request wants a count beyond the window: nested, the legs'
     * union is not what an enclosing clause would count. Its presence is what permits dropping the Tail for totals —
     * {@code null} keeps the Tail exactly as before, so where the filter is not registered nothing changes. Never parsed,
     * never serialized, absent from {@link #doEquals}/{@link #doHashCode}.
     */
    private FusedTotalHitsMerger.TotalHitsConsumer fusedTotalHitsConsumer;

    /**
     * Where to hand the page assembled from the legs when round 2 is not needed at all — the fast path, see
     * {@code HybridFusionOrchestrator#buildFusedResult}. Attached by {@code HybridQuerySearchRequestFilter} only when this
     * hybrid is the request's own query and the request's shape allows the fast path
     * ({@link #requestShapeAllowsFastPath}); its presence is what permits the fast path at all — {@code null} runs round 2
     * exactly as before, so where the filter is not registered nothing changes. Never parsed, never serialized, absent
     * from {@link #doEquals}/{@link #doHashCode}.
     */
    private FusedHitsMerger.HitsConsumer fusedHitsConsumer;

    /**
     * Where to hand the ranked window so the page can be kept to it — a fused page ends where the ranked documents end
     * rather than being filled with Tail-only documents at score {@code 0} (see {@code FusedRankedPageTrimmer}). Attached
     * by {@code HybridQuerySearchRequestFilter} only when this hybrid is the request's own query, the request pages the
     * fused ranking ({@link #requestPagesTheFusedRanking}) and its round 2 may carry the Tail
     * ({@link #requestShapeMayKeepTheTail}) — a Top-only page holds ranked documents alone. A fused hybrid that is a
     * direct leg of an enclosing one is the query of its own leg sub-search and is gated the same way there, so the
     * enclosing fusion is handed the nested ranking alone. {@code null} leaves the page as round 2 returns it. Never
     * parsed, never serialized, absent from {@link #doEquals}/{@link #doHashCode}.
     */
    private FusedRankedPageTrimmer.RankedDocsConsumer fusedRankedPageConsumer;

    /**
     * Set by {@code HybridQuerySearchRequestFilter} on a <b>profiled</b> request when this fused hybrid is the request's
     * own query. A profiled request never takes the fast path (round 2's tree is part of what it reports), so no
     * {@link #fusedHitsConsumer} is attached and the rewrite could not otherwise tell the request's own hybrid from a
     * nested one; this lets the coordinator profile entry report the fast-path verdict of the same request without
     * {@code profile} (see {@link FastPathDecision}). Never read for anything but that report.
     */
    private boolean fastPathReportRoot;

    /**
     * Where to publish the per-leg breakdown behind each fused score. The counterpart of {@link #legProfileConsumer} for
     * {@code explain}: attached by {@code HybridQuerySearchRequestFilter} before the rewrite when the request asks to be
     * explained, so the legs run explained and {@code FusedExplanationMerger} can rebuild the tree on the response.
     * {@code null} — the normal case — means the legs run unexplained and round 2's own explanation stands. Never parsed,
     * never serialized, absent from {@link #doEquals}/{@link #doHashCode}.
     */
    private FusedExplanationMerger.FusedExplanationConsumer fusedExplanationConsumer;

    public static final int MAX_NUMBER_OF_SUB_QUERIES = 5;
    private static final int LOWER_BOUND_OF_PAGINATION_DEPTH = 0;
    private static final int DEFAULT_FUSION_WINDOW_SIZE = 100;
    private static final ScoreCombinationUtil SCORE_COMBINATION_UTIL = new ScoreCombinationUtil();
    /** The one clause the Tail filter takes in the self-erased bool, alongside one should-clause per ranked doc. */
    private static final int TAIL_CLAUSE_RESERVE = 1;

    // Allowed top-level keys inside a `fusion` object; anything else is a parse-time 400.
    private static final String FUSION_KEY_SOURCE = "source";
    private static final String FUSION_KEY_NORMALIZATION = "normalization";
    private static final String FUSION_KEY_COMBINATION = "combination";
    private static final String FUSION_KEY_WINDOW_SIZE = "window_size";
    /** {@code combination.parameters}, the clause the long-form weights live under. */
    private static final String FUSION_KEY_PARAMETERS = "parameters";
    private static final String FUSION_SOURCE_PIPELINE = "pipeline";

    // Error message templates for reuse across REST and gRPC paths
    public static final String ERROR_MSG_QUERIES_REQUIRED = "[%s] requires 'queries' field with at least one clause";
    public static final String ERROR_MSG_MAX_QUERIES_EXCEEDED = "Number of sub-queries exceeds maximum supported by [%s] query";
    public static final String ERROR_MSG_BOOST_NOT_SUPPORTED = "[%s] query does not support [%s]";
    public static final String ERROR_MSG_FILTER_MUST_BE_QUERY_OBJECT = "[%s] query's [%s] field must be a query object";
    public static final String ERROR_MSG_FUSION_REACHED_SHARD =
        "[%s] query [%s] (resolver/fused mode) must self-erase at the coordinator and must not reach a shard";
    public static final String ERROR_MSG_MIXED_HYBRID_NESTING =
        "a [%s] query without [%s] cannot be nested in a [%s] query with [%s], or the other way around; use [%s] on both";
    /**
     * What anything fused mode says about a classic hybrid that runs with the default fusion ({@link DefaultFusion}) starts
     * with: the request never wrote {@code fusion}, so what fused mode says about it needs to say why fused mode ran.
     */
    private static final String DEFAULT_FUSION_EXPLANATION =
        "[%s] query without [%s] runs in fusion mode with the default techniques when no [%s] or [%s] applies to the request";
    /**
     * A refusal from the first round of the coordinator rewrite: fused mode will not serve the request's shape and classic
     * mode would have, so attaching one of those processors is a remedy.
     */
    private static final String ERROR_MSG_DEFAULT_FUSION = DEFAULT_FUSION_EXPLANATION
        + "; attach a search pipeline with one of these processors to run it in classic mode. In fusion mode: %s";
    /**
     * A leg of the fan-out failed at a status that says the request itself is at fault — a query the shards reject, a model
     * that is gone, an index that does not exist. The explanation without a remedy: classic mode would run the same
     * sub-query and fail the same way, so pointing at a search pipeline would promise a cure that does not exist.
     */
    private static final String ERROR_MSG_DEFAULT_FUSION_LEG = DEFAULT_FUSION_EXPLANATION + ". In fusion mode: %s";
    /**
     * A leg of the fan-out failed at a retryable or server status — a queue rejection, a breaker trip, an unavailable
     * shard. Fused mode searches once per sub-query where classic mode searches once, so the fan-out's own cost can be
     * what pushed the request over, and running it in classic mode is then a real remedy rather than a false promise.
     */
    private static final String ERROR_MSG_DEFAULT_FUSION_FAN_OUT_COST = DEFAULT_FUSION_EXPLANATION
        + ". Fusion mode searches once per sub-query where classic mode searches once, so this can be the fan-out's own "
        + "cost; attach a search pipeline with one of these processors to run it in classic mode. In fusion mode: %s";
    private static final String ERROR_MSG_DEFAULT_FUSION_TURNED_OFF =
        "fusion mode was turned off on this cluster ([%s] is false) while this request was in flight; retry it";
    private static final String ERROR_MSG_DEFAULT_FUSION_OLD_NODE =
        "a node older than [%s] joined the cluster while this request was in flight; retry it";

    public HybridQueryBuilder(StreamInput in) throws IOException {
        super(in);
        queries.addAll(readQueries(in));
        if (isClusterOnOrAfterMinReqVersionForPaginationInHybridQuery()) {
            paginationDepth = in.readOptionalInt();
        }
        // Gate the fused-mode fields on the actual peer stream version (not the cluster-min-version singleton) so the
        // read format matches exactly what the writing node wrote, regardless of singleton state at this instant.
        if (isVersionOnOrAfterMinReqVersionForFusedModeInHybridQuery(in.getVersion())) {
            if (in.readBoolean()) {
                fusion = in.readMap();
            }
            if (in.readBoolean()) {
                weights = Collections.unmodifiableList(in.readList(StreamInput::readFloat));
            }
        }
    }

    /**
     * Serialize this query object into input stream
     * @param out stream that we'll be used for serialization
     * @throws IOException
     */
    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        writeQueries(out, queries);
        if (isClusterOnOrAfterMinReqVersionForPaginationInHybridQuery()) {
            out.writeOptionalInt(paginationDepth);
        }
        // Gate the fused-mode fields on the actual peer stream version so the wire format is symmetric with the reader.
        if (isVersionOnOrAfterMinReqVersionForFusedModeInHybridQuery(out.getVersion())) {
            // Presence flag then the map — absence writes only a false boolean, keeping the classic wire form compact.
            boolean hasFusion = Objects.nonNull(fusion);
            out.writeBoolean(hasFusion);
            if (hasFusion) {
                out.writeMap(fusion);
            }
            boolean hasWeights = Objects.nonNull(weights);
            out.writeBoolean(hasWeights);
            if (hasWeights) {
                out.writeCollection(weights, StreamOutput::writeFloat);
            }
        }
    }

    /**
     * Add one sub-query
     * @param queryBuilder
     * @return
     */
    public HybridQueryBuilder add(QueryBuilder queryBuilder) {
        if (Objects.isNull(queryBuilder)) {
            throw new IllegalArgumentException(String.format(Locale.ROOT, "inner %s query clause cannot be null", NAME));
        }
        queries.add(queryBuilder);
        return this;
    }

    /**
     * Function to support filter on HybridQueryBuilder filter.
     * If the filter is null, then we do nothing and return.
     * Otherwise, we push down the filter to queries list.
     * @param filter the filter parameter
     * @return HybridQueryBuilder itself
     */
    public QueryBuilder filter(QueryBuilder filter) {
        if (validateFilterParams(filter) == false) {
            return this;
        }
        ListIterator<QueryBuilder> iterator = queries.listIterator();
        while (iterator.hasNext()) {
            QueryBuilder query = iterator.next();
            // set the query again because query.filter(filter) can return new query.
            iterator.set(query.filter(filter));
        }
        return this;
    }

    /**
     * Create builder object with a content of this hybrid query
     * @param builder
     * @param params
     * @throws IOException
     */
    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(NAME);
        builder.startArray(QUERIES_FIELD.getPreferredName());
        for (QueryBuilder queryBuilder : queries) {
            queryBuilder.toXContent(builder, params);
        }
        builder.endArray();
        // TODO https://github.com/opensearch-project/neural-search/issues/1097
        if (Objects.nonNull(paginationDepth)) {
            builder.field(PAGINATION_DEPTH_FIELD.getPreferredName(), paginationDepth);
        }
        if (Objects.nonNull(weights)) {
            builder.field(WEIGHTS_FIELD.getPreferredName(), weights);
        }
        if (Objects.nonNull(fusion)) {
            builder.field(FUSION_FIELD.getPreferredName(), fusion);
        }
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    /**
     * Create query object for current hybrid query using shard context
     * @param queryShardContext context object that used to create hybrid query
     * @return hybrid query object
     * @throws IOException
     */
    @Override
    protected Query doToQuery(QueryShardContext queryShardContext) throws IOException {
        // Safety net: fused mode self-erases at the coordinator (doRewriteFused) into a standard query, so a fused
        // builder must never reach a shard's doToQuery. If it does, the coordinator rewrite was skipped — fail loudly
        // rather than silently running classic scoring.
        if (Objects.nonNull(fusion)) {
            throw new IllegalStateException(
                String.format(Locale.ROOT, ERROR_MSG_FUSION_REACHED_SHARD, NAME, FUSION_FIELD.getPreferredName())
            );
        }
        Collection<Query> queryCollection = toQueries(queries, queryShardContext);
        if (queryCollection.isEmpty()) {
            return Queries.newMatchNoDocsQuery(String.format(Locale.ROOT, "no clauses for %s query", NAME));
        }
        validatePaginationDepth(paginationDepth, queryShardContext);
        HybridQueryContext hybridQueryContext = HybridQueryContext.builder().paginationDepth(paginationDepth).build();
        return new HybridQuery(queryCollection, hybridQueryContext);
    }

    /**
     * Creates HybridQueryBuilder from xContent.
     * Example of a json for Hybrid Query:
     * {
     *      "query": {
     *          "hybrid": {
     *              "queries": [
     *                  {
     *                      "neural": {
     *                          "text_knn": {
     *                                    "query_text": "Hello world",
     *                                    "model_id": "dcsdcasd",
     *                                    "k": 10
     *                                }
     *                            }
     *                   },
     *                   {
     *                      "term": {
     *                          "text": "keyword"
     *                       }
     *                    }
     *               ],
     *               "filter": {
     *                  "term": {
     *                      "text": "keyword"
     *                  }
     *               }
     *          }
     *     }
     * }
     *
     * To combine multiple filter clauses, wrap them in a bool query:
     * {
     *     "filter": {
     *         "bool": {
     *             "must": [
     *                 {"term": {"field1": "value1"}},
     *                 {"term": {"field2": "value2"}}
     *             ]
     *         }
     *     }
     * }
     *
     * @param parser parser that has been initialized with the query content
     * @return new instance of HybridQueryBuilder
     * @throws IOException
     */
    public static HybridQueryBuilder fromXContent(XContentParser parser) throws IOException {
        float boost = AbstractQueryBuilder.DEFAULT_BOOST;

        Integer paginationDepth = null;
        Map<String, Object> fusion = null;
        List<?> requestWeights = null;
        XContentLocation requestWeightsLocation = null;
        final List<QueryBuilder> queries = new ArrayList<>();
        QueryBuilder filter = null;
        String queryName = null;

        String currentFieldName = null;
        XContentParser.Token token;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token == XContentParser.Token.FIELD_NAME) {
                currentFieldName = parser.currentName();
            } else if (token == XContentParser.Token.START_OBJECT) {
                if (QUERIES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queries.add(parseInnerQueryBuilder(parser));
                } else if (FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    filter = parseInnerQueryBuilder(parser);
                } else if (FUSION_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    fusion = parser.map();
                } else if (WEIGHTS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    throw new ParsingException(parser.getTokenLocation(), weightsMessage(FusionSpec.WEIGHTS_MUST_BE_NUMBERS));
                } else {
                    throwUnsupportedFieldParsingException(parser, currentFieldName);
                }
            } else if (token == XContentParser.Token.START_ARRAY) {
                if (QUERIES_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    while (token != XContentParser.Token.END_ARRAY) {
                        if (queries.size() == MAX_NUMBER_OF_SUB_QUERIES) {
                            throw new ParsingException(
                                parser.getTokenLocation(),
                                String.format(Locale.ROOT, ERROR_MSG_MAX_QUERIES_EXCEEDED, NAME)
                            );
                        }
                        queries.add(parseInnerQueryBuilder(parser));
                        token = parser.nextToken();
                    }
                } else if (WEIGHTS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    // Checked after the loop, once the sub-query count is known. The location is kept so the refusal
                    // points at this field rather than at the end of the object.
                    requestWeightsLocation = parser.getTokenLocation();
                    requestWeights = parser.list();
                } else if (FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    throwUnsupportedFilterParsingException(parser);
                } else {
                    throwUnsupportedFieldParsingException(parser, currentFieldName);
                }
            } else {
                if (AbstractQueryBuilder.BOOST_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    boost = parser.floatValue();
                    // regular boost functionality is not supported, user should use score normalization methods to manipulate with scores
                    if (boost != DEFAULT_BOOST) {
                        log.error("[{}] query does not support provided value {} for [{}]", NAME, boost, BOOST_FIELD);
                        throw new ParsingException(parser.getTokenLocation(), "[{}] query does not support [{}]", NAME, BOOST_FIELD);
                    }
                } else if (AbstractQueryBuilder.NAME_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    queryName = parser.text();
                } else if (PAGINATION_DEPTH_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    paginationDepth = parser.intValue();
                } else if (FUSION_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    // `"fusion": "pipeline"` == `"fusion": { "source": "pipeline" }`. Presence still
                    // enables the resolver; the config comes from the attached pipeline.
                    String source = parser.text();
                    if (FUSION_SOURCE_PIPELINE.equals(source) == false) {
                        throw new ParsingException(
                            parser.getTokenLocation(),
                            String.format(
                                Locale.ROOT,
                                "[%s] query [%s] as a string must be [%s], got [%s]",
                                NAME,
                                FUSION_FIELD.getPreferredName(),
                                FUSION_SOURCE_PIPELINE,
                                source
                            )
                        );
                    }
                    Map<String, Object> normalized = new HashMap<>();
                    normalized.put(FUSION_KEY_SOURCE, source);
                    fusion = normalized;
                } else if (WEIGHTS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    // An explicit null is the key left out — how a client that serializes every optional field writes
                    // "no request weights". Any other scalar is a malformed list.
                    if (token != XContentParser.Token.VALUE_NULL) {
                        throw new ParsingException(parser.getTokenLocation(), weightsMessage(FusionSpec.WEIGHTS_MUST_BE_NUMBERS));
                    }
                } else if (FILTER_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    throwUnsupportedFilterParsingException(parser);
                } else {
                    throwUnsupportedFieldParsingException(parser, currentFieldName);
                }
            }
        }

        if (queries.isEmpty()) {
            throw new ParsingException(parser.getTokenLocation(), String.format(Locale.ROOT, ERROR_MSG_QUERIES_REQUIRED, NAME));
        }

        if (Objects.nonNull(fusion)) {
            validateFusion(fusion, paginationDepth, parser);
        }
        List<Float> parsedWeights = null;
        if (Objects.nonNull(requestWeights)) {
            try {
                parsedWeights = requireValidWeights(requestWeights, queries.size(), fusion);
            } catch (IllegalArgumentException e) {
                throw new ParsingException(requestWeightsLocation, e.getMessage(), e);
            }
        }

        HybridQueryBuilder compoundQueryBuilder = new HybridQueryBuilder();
        compoundQueryBuilder.queryName(queryName);
        compoundQueryBuilder.boost(boost);
        compoundQueryBuilder.weights(parsedWeights);
        compoundQueryBuilder.fusion(fusion);
        if (isClusterOnOrAfterMinReqVersionForPaginationInHybridQuery()) {
            compoundQueryBuilder.paginationDepth(paginationDepth);
        }

        boolean hasInnerHits = false;
        for (QueryBuilder query : queries) {
            if (Objects.isNull(filter)) {
                compoundQueryBuilder.add(query);
            } else {
                compoundQueryBuilder.add(query.filter(filter));
            }

            // Check if children have inner hits for stats
            if (hasInnerHits == false) {
                Map<String, InnerHitContextBuilder> innerHits = new HashMap<>();
                InnerHitContextBuilder.extractInnerHits(query, innerHits);
                hasInnerHits = innerHits.isEmpty() == false;
            }
        }

        boolean hasFilter = Objects.nonNull(filter);
        boolean hasPagination = Objects.nonNull(paginationDepth);
        // `fusion` is the parsed block, set on compoundQueryBuilder above: its presence is what makes this resolver mode.
        updateQueryStats(hasFilter, hasPagination, hasInnerHits, Objects.nonNull(fusion));
        return compoundQueryBuilder;
    }

    /**
     * Whether a request of this shape could have its {@code hits.total} derived from a fused hybrid's legs instead of round
     * 2's Tail — the source-only part of that decision, for callers outside this package
     * ({@code HybridQuerySearchRequestFilter}). See {@code HybridFusionOrchestrator#requestShapeAllowsDerivedTotalHits}.
     */
    public static boolean requestShapeAllowsDerivedTotalHits(final SearchSourceBuilder source) {
        return HybridFusionOrchestrator.requestShapeAllowsDerivedTotalHits(source);
    }

    /**
     * Whether a request of this shape could be answered by a fused hybrid from its legs alone, with no round 2 — the
     * source-only part of that decision, for callers outside this package ({@code HybridQuerySearchRequestFilter}). See
     * {@code HybridFusionOrchestrator#requestShapeAllowsFastPath} for the three classes of feature that rule it out.
     */
    public static boolean requestShapeAllowsFastPath(final SearchSourceBuilder source) {
        return HybridFusionOrchestrator.requestShapeAllowsFastPath(source);
    }

    /**
     * {@link #requestShapeAllowsFastPath} for the request as it would be without {@code profile: true}: whether the shape
     * of a profiled request's unprofiled twin allows the fast path. For {@code HybridQuerySearchRequestFilter}, which is
     * in another package.
     */
    public static boolean requestShapeAllowsFastPathWithoutProfile(final SearchSourceBuilder source) {
        return Objects.isNull(HybridFusionOrchestrator.requestShapeFastPathRefusal(source, true));
    }

    /**
     * Whether a request of this shape pages through the fused ranking itself: no sort, or one led by {@code _score}
     * descending. Only then does every ranked document come before every Tail-only one in round 2's order, so keeping the
     * ranked documents leaves each page a contiguous slice of the ranking. Ranked documents come first because each Top
     * clause carries its document's fused score floored at {@code HybridFusionOrchestrator#MIN_RANKED_SCORE}, above the
     * {@code 0} a Tail-only document scores; under a {@code rescore}, whose own weights can take a ranked document to
     * {@code 0} or below, {@code FusedWindowGuardRescorer} keeps every ranked document in a band above every unranked one.
     * For {@code HybridQuerySearchRequestFilter}, which is in another package.
     */
    public static boolean requestPagesTheFusedRanking(final SearchSourceBuilder source) {
        if (Objects.isNull(source)) {
            return false;
        }
        if (Objects.isNull(source.sorts()) || source.sorts().isEmpty()) {
            return true;
        }
        SortBuilder<?> first = source.sorts().get(0);
        return first instanceof ScoreSortBuilder && first.order() == SortOrder.DESC;
    }

    /**
     * Whether round 2 of a request of this shape may carry the Tail — the only way a Tail-only document reaches a page.
     * Asked before the legs have run, so it answers for the fewest ranked documents there could be: an integer
     * {@code track_total_hits} counts as wanting totals beyond the window. A Top-only shape (totals off, and no
     * aggregations, highlighting, field sort or collapse expansion) never carries it. For
     * {@code HybridQuerySearchRequestFilter}, which is in another package.
     */
    public static boolean requestShapeMayKeepTheTail(final SearchSourceBuilder source) {
        return HybridFusionOrchestrator.needsTail(source, 0);
    }

    protected QueryBuilder doRewrite(QueryRewriteContext queryShardContext) throws IOException {
        // Where the request is accepted: on the coordinator, on the round that first sees the builder. A shard only receives
        // what a coordinator accepted, and core rewrites before toQuery, so nothing downstream needs the check again; the
        // copies the rounds after run on are marked accepted by copyRequestOptionsTo.
        QueryCoordinatorContext coordinatorContext = queryShardContext.convertToCoordinatorContext();
        if (Objects.nonNull(coordinatorContext) && requestOptionsAccepted == false) {
            requireValidRequestOptions(coordinatorContext);
        }
        // Resolver (fused) mode self-erases at the coordinator into a standard query (see doRewriteFused). Classic mode
        // keeps the existing per-sub-query rewrite below.
        if (Objects.nonNull(fusion)) {
            if (Objects.isNull(submittedSource)) {
                return doRewriteFused(queryShardContext);
            }
            // A classic hybrid running with the default fusion: a refusal speaks of fused mode, which the request never asked
            // for, so it says why fused mode ran and how to run the query in classic mode instead.
            try {
                return doRewriteFused(queryShardContext);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(defaultFusionMessage(ERROR_MSG_DEFAULT_FUSION, e.getMessage()), e);
            }
        }
        // Ahead of rewriting the sub-queries: a fused hybrid among them would register its leg fan-out in its own rewrite,
        // and then self-erase into a standard query that the nested-hybrid check on the shard does not recognize.
        requireNoNestedHybridOfOtherMode(queries, false, queryShardContext);
        HybridQueryBuilder newBuilder = new HybridQueryBuilder();
        boolean changed = false;
        for (QueryBuilder query : queries) {
            QueryBuilder result = query.rewrite(queryShardContext);
            if (result != query) {
                changed = true;
            }
            newBuilder.add(result);
        }
        if (changed) {
            copyRequestOptionsTo(newBuilder);
            return newBuilder;
        } else {
            return this;
        }
    }

    /**
     * Every per-query option a copy of this builder carries, in one place, so that the next one is added here and cannot be
     * missed at one of the copy sites — the silent-drop class of bug a request-level option has to guard against. The
     * copies: the classic rebuild in {@link #doRewrite}, the fused marker in {@link #doRewriteFused},
     * {@link #withResolvedFusionSpec}, and {@link #withDefaultFusion}. The sub-queries and the never-serialized round-1 state
     * are each site's own business.
     */
    private void copyRequestOptionsTo(final HybridQueryBuilder target) {
        target.queryName(queryName);
        target.boost(boost);
        if (isClusterOnOrAfterMinReqVersionForPaginationInHybridQuery()) {
            target.paginationDepth(paginationDepth);
        }
        target.weights(weights);
        target.fusion(fusion);
        // A copy is only ever made by a coordinator rewrite that has just run, or inherited, the acceptance. The nested-leg
        // copy clears this (see withResolvedFusionSpec).
        target.requestOptionsAccepted = true;
    }

    /**
     * The request-level options as a builder assembled in code — or read off the wire — carries them, checked where the
     * request is accepted. REST parsing has already refused an ordinary request's malformed {@code fusion} keys and
     * {@code weights} with a {@link ParsingException}; this repeats the same rules for the other constructors and adds
     * the two checks only the coordinator can make for classic {@code weights}: they must sit on the request's top-level
     * query, and a phase-results processor must be there to read them — otherwise they would be silently ignored at
     * HTTP 200.
     */
    private void requireValidRequestOptions(final QueryCoordinatorContext coordinatorContext) {
        if (Objects.nonNull(fusion)) {
            String unknownKey = firstUnknownFusionKey(fusion);
            if (Objects.nonNull(unknownKey)) {
                throw new IllegalArgumentException(unknownFusionKeyMessage(unknownKey));
            }
        }
        if (Objects.isNull(weights)) {
            return;
        }
        requireValidWeights(weights, queries.size(), fusion);
        if (Objects.isNull(fusion)) {
            requireRequestTopLevelQuery(coordinatorContext);
            requireScoreHybridizationProcessor(coordinatorContext);
        }
    }

    /**
     * Classic weights are read from the request's top-level query and from nowhere else
     * ({@link HybridQueryUtil#classicRequestWeights}), so a weighted classic hybrid anywhere else in the request — a
     * {@code post_filter}, an aggregation's filter, a rescore query, a clause of another query — would have them silently
     * ignored. Refused instead. Compared against the request's query by identity (or equality, for a copy): core installs
     * the rewritten source on the request only after the last round, so on the round that first sees a builder the request
     * still holds the very object that was parsed, and the rounds after run on a copy already marked accepted. That parsed
     * object may be a {@code wrapper} or {@code template} holding the hybrid; those are read through
     * ({@link #resolveHeldQuery}), because the request's query becomes what they hold.
     */
    private void requireRequestTopLevelQuery(final QueryCoordinatorContext coordinatorContext) {
        if ((coordinatorContext.getSearchRequest() instanceof SearchRequest) == false) {
            return;
        }
        SearchSourceBuilder source = ((SearchRequest) coordinatorContext.getSearchRequest()).source();
        QueryBuilder requestQuery = Objects.isNull(source) ? null : resolveHeldQuery(source.query(), coordinatorContext);
        if (requestQuery == this || this.equals(requestQuery)) {
            return;
        }
        throw new IllegalArgumentException(
            String.format(
                Locale.ROOT,
                "[%s] query [%s] only apply to the request's top-level [%s] query: a [%s] query carrying them anywhere else — a "
                    + "post_filter, an aggregation filter, a rescore query, a clause of another query, whether written there or "
                    + "moved there by a search request processor — has nothing that reads them",
                NAME,
                WEIGHTS_FIELD.getPreferredName(),
                NAME,
                NAME
            )
        );
    }

    /**
     * What the request's top-level query becomes once the holders around it rewrite: a {@code wrapper} is parsed, a
     * {@code template} is rendered with the request's variables, until something else is reached — the same reading
     * {@link NestedHybridModeFinder} does. Core installs that result as the request's query, which is where
     * {@link HybridQueryUtil#classicRequestWeights} reads at phase-results time, so it is what a weighted hybrid is compared
     * with. A wrapper carrying its own boost or name rewrites into a {@code bool} around what it holds, so it resolves to
     * itself (the hybrid will not be top-level); so does a holder that cannot be read, whose own rewrite reports why.
     */
    private static QueryBuilder resolveHeldQuery(final QueryBuilder query, final QueryRewriteContext context) {
        QueryBuilder current = query;
        for (int depth = 0; depth < Rewriteable.MAX_REWRITE_ROUNDS; depth++) {
            boolean plainWrapper = current instanceof WrapperQueryBuilder
                && current.boost() == DEFAULT_BOOST
                && Objects.isNull(current.queryName());
            if (plainWrapper == false && (current instanceof TemplateQueryBuilder) == false) {
                return current;
            }
            try {
                current = readHeldQuery(current, context);
            } catch (IOException | RuntimeException e) {
                return current;
            }
        }
        return current;
    }

    /**
     * The query a {@code wrapper} or {@code template} holds, read without rewriting it: the wrapper's source is parsed, the
     * template's own rewrite substitutes the request's variables and parses the result.
     */
    private static QueryBuilder readHeldQuery(final QueryBuilder holder, final QueryRewriteContext context) throws IOException {
        if (holder instanceof TemplateQueryBuilder) {
            return holder.rewrite(context);
        }
        byte[] source = ((WrapperQueryBuilder) holder).source();
        try (
            XContentParser parser = MediaTypeRegistry.xContent(source)
                .xContent()
                .createParser(context.getXContentRegistry(), LoggingDeprecationHandler.INSTANCE, source)
        ) {
            return parseInnerQueryBuilder(parser);
        }
    }

    /**
     * Classic mode combines in the attached pipeline's {@code normalization-processor} or {@code score-ranker-processor},
     * which is what reads top-level {@code hybrid.weights}; without one the request would return raw, unweighted scores
     * at HTTP 200 as if the key were absent. Refused the way {@code fusion: "pipeline"} refuses a pipeline it cannot fuse
     * from. Only the coordinator knows the pipeline, so this runs there; see
     * {@link FusionConfigResolver#resolvedPipelineHasScoreHybridizationProcessor} for what it can and cannot see.
     */
    private static void requireScoreHybridizationProcessor(final QueryCoordinatorContext coordinatorContext) {
        if ((coordinatorContext.getSearchRequest() instanceof SearchRequest) == false) {
            return;
        }
        SearchRequest searchRequest = (SearchRequest) coordinatorContext.getSearchRequest();
        if (FusionConfigResolver.resolvedPipelineHasScoreHybridizationProcessor(searchRequest)) {
            return;
        }
        throw new IllegalArgumentException(
            String.format(
                Locale.ROOT,
                "[%s] query [%s] requires a normalization or score-ranker processor: the resolved search pipeline (named "
                    + "with search_pipeline, defined inline, or the index default, which a request that names no index never "
                    + "runs) has none, so nothing would read the weights. Attach one, or add [%s] to fuse without a pipeline",
                NAME,
                WEIGHTS_FIELD.getPreferredName(),
                FUSION_FIELD.getPreferredName()
            )
        );
    }

    /**
     * Coordinator-side self-erase for the resolver (fused) mode. Runs only on the coordinator (where
     * {@link QueryRewriteContext#convertToCoordinatorContext()} is non-null); on a shard it is a no-op and
     * {@link #doToQuery} throws, so the coordinator rewrite is the sole entry.
     *
     * <ul>
     *   <li><b>Round 1</b>: resolve the {@link FusionSpec} (inline block, else the attached pipeline), confine the
     *       request's {@code rescore} to the window the legs are about to produce ({@link FusedRescoreScope}), fire the
     *       legs as a parallel {@code MultiSearch} via {@link QueryRewriteContext#registerAsyncAction}, and return a
     *       marker carrying a {@link SetOnce}-backed supplier.</li>
     *   <li><b>Round 2</b>: the async action has produced the standard query — return it ({@link HybridFusionQueryBuilder} or
     *       {@code match_none}).</li>
     * </ul>
     *
     * <p>Round 1 is also the only place anything about the request is written back, and the rescore confinement is why:
     * core rewrites the query and the rescore list in that order within one pass, so a rescore can only be reached from
     * inside the query's own rewrite. Everything else here reads the request and returns.
     */
    private QueryBuilder doRewriteFused(QueryRewriteContext queryRewriteContext) throws IOException {
        // Only the match set is wanted (this builder is a leg inside an enclosing fused query's Tail): contribute what the
        // legs match and do not fan them out again — they already ran, as the enclosing query's leg sub-search. Checked
        // ahead of everything else: it is the one case where the correct answer is to do no work at all.
        if (MatchSetRewriteContext.isMatchSetOnly(queryRewriteContext)) {
            return matchSetQuery();
        }
        // Being prepared as a leg of an enclosing fused query (FusedLegResolver brings the legs to their fixpoints ahead of
        // the fan-out): stay as written. This hybrid runs as its own leg sub-search's request query, where its own rewrite
        // resolves its legs and fans them out; taking the preparation for a request of its own would fan out here instead
        // and self-erase before the enclosing fan-out fired. See LegPreparationRewriteContext.
        if (LegPreparationRewriteContext.isPreparingLegs(queryRewriteContext)) {
            return this;
        }
        // Round 2: the async self-erase already produced the standard query — swap to it (or stay put until it lands).
        if (Objects.nonNull(fusedSupplier)) {
            QueryBuilder fused = fusedSupplier.get();
            if (Objects.isNull(fused)) {
                return this;
            }
            // Before handing the query over: the rescore confinement installed at round 1 has to be on the request core is
            // actually dispatching. It is checked here because this is the first moment after core's own pass over the
            // rescore list, and it fails the request rather than answering it — see FusedRescoreScope.
            if (Objects.nonNull(fusedRescoreScope)) {
                fusedRescoreScope.requireReachedTheExecutedRequest();
            }
            return fused;
        }
        QueryCoordinatorContext coordinatorContext = queryRewriteContext.convertToCoordinatorContext();
        if (Objects.isNull(coordinatorContext)) {
            return this;
        }
        // DefaultFusion decided before core resolved the search pipeline. A default-fusion copy that has lost fused mode since
        // then says so, rather than pointing at a [fusion] block the request never had.
        if (Objects.nonNull(submittedSource)) {
            if (fusedModeEnabled() == false) {
                throw new IllegalArgumentException(
                    String.format(Locale.ROOT, ERROR_MSG_DEFAULT_FUSION_TURNED_OFF, HYBRID_FUSION_ENABLED.getKey())
                );
            }
            if (clusterSupportsFusedMode() == false) {
                throw new IllegalArgumentException(
                    String.format(Locale.ROOT, ERROR_MSG_DEFAULT_FUSION_OLD_NODE, MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY)
                );
            }
        }
        // The operator's own switch ahead of the cluster's capability: on a cluster that is both lagging and switched off,
        // the version refusal would send them to upgrade nodes for a feature they never turned on.
        requireFusedModeIsEnabled();
        // Before anything about the request itself: a cluster that cannot run round 2 on every shard cannot run fused mode
        // at all. Ahead of the SearchRequest cast on purpose — _explain and _validate/query rewrite on the coordinator with
        // a non-search request and are dispatched still-fused, so they need the same refusal.
        requireClusterSupportsFusedMode();
        if ((coordinatorContext.getSearchRequest() instanceof SearchRequest) == false) {
            return this;
        }
        SearchRequest searchRequest = (SearchRequest) coordinatorContext.getSearchRequest();

        // First, ahead of the budget it makes countable: fused mode fans out from wherever core rewrites it, so it is only
        // safe where the request's own query is.
        requireFusedQueryIsPartOfRequestQuery(searchRequest);
        // Then, before any config resolution: the whole request's fan-out has to be within the cluster's budget. A body
        // whose only purpose is to multiply sub-searches should cost one tree walk, not a pipeline lookup per hybrid.
        validateFusedLegSearchBudget(searchRequest);
        // Then the hybrids below this one: a hybrid without fusion in a leg would run inside that leg's sub-search, which
        // runs without a search pipeline, so its scores would never be normalized.
        requireNoNestedHybridOfOtherMode(queries, true, queryRewriteContext);
        // And, when the request carries a rescore, this hybrid has to be the request's own query — a rescore is confined to
        // the fused window, which is the request's ranking only then. Refused here, before any fan-out.
        requireFusedHybridIsRequestQueryWhenRescoring(searchRequest);
        // Then the request's own shape, in one place: what each leg inherits, and a refusal for the shapes fused mode
        // cannot answer correctly. Ahead of every check that resolves index metadata — config resolution reads the
        // targeted indices' default pipelines, and the window ceiling reads their max_result_window — because a request
        // naming a remote index dies in index resolution with `no such index [cluster:index]`, which would hide this
        // class's explanation of why fused mode refuses cross-cluster search at all.
        CandidateScope candidateScope = CandidateScope.from(searchRequest);

        FusionSpec baseFusionSpec = resolveFusionSpec(searchRequest);
        if (Objects.isNull(baseFusionSpec)) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "[%s] query [%s: %s] requires a normalization or score-ranker processor: the resolved search pipeline "
                        + "(from ?search_pipeline= or index.search.default_pipeline) has none (a missing pipeline id is "
                        + "rejected earlier by core). Drop [%s] to fuse with the built-in defaults, or name the techniques "
                        + "inline. A fused [%s] nested inside another compound query (for example [bool] or [dis_max]) "
                        + "within a leg of an enclosing fused [%s] must not read from the pipeline, because a leg "
                        + "sub-search runs with the search pipeline disabled",
                    NAME,
                    FUSION_KEY_SOURCE,
                    FUSION_SOURCE_PIPELINE,
                    FUSION_KEY_SOURCE,
                    NAME,
                    NAME
                )
            );
        }
        // Scope: the whole score-normalization family (min_max, z_score, l2) combined by any of the three means, plus
        // rank-based rrf. Which pairings are legal is NOT this set's business -- the classic compatibility matrix decides
        // that, and z_score x {geometric, harmonic} is the pairing it refuses.
        requireSupportedTechniques(baseFusionSpec);
        // Request weights (`hybrid.weights`) go over whatever the block or the pipeline resolved — the techniques stay the
        // base's. Everything below that fuses, validates or reports reads this spec; the one exception is the projection
        // onto nested legs, which hands down the base (see projectResolvedConfigOntoLegs below).
        FusionSpec fusionSpec = overlayRequestWeights(baseFusionSpec, weights);

        // Both ceilings a window has to fit under, resolved once: each leg fires size=window per shard, so a window above
        // index.max_result_window would fail in the legs (mirroring classic hybrid's pagination_depth ceiling), and the
        // self-erased query holds one bool clause per ranked document, so a window above the clause ceiling would fail on
        // every shard in round 2 — a different and much lower limit, and the only one otherwise discovered at query time.
        WindowCeilings ceilings = WindowCeilings.resolve(searchRequest);
        // Classic hybrid bounds pagination_depth by index.max_result_window on the shard, which a fused query never
        // reaches, so the depth gets the same ceiling here — whether it sizes the window, is overridden by window_size, or
        // sits below the default. Checked first, so a depth over the ceiling is reported as the depth the user wrote.
        if (Objects.nonNull(paginationDepth)) {
            final int depth = paginationDepth;
            ceilings.requireWithinMaxResultWindow(depth, () -> depthSubject(depth));
        }
        int window = effectiveWindowSize(ceilings);
        // What the window's ceiling errors name: the value the user wrote, when one did size the window. The default, and
        // the floor a smaller depth is raised to, are clamped to the ceilings by effectiveWindowSize and cannot exceed them
        // except in a degenerate configuration (a clause ceiling below one), which is reported as the default. Built only
        // when a check fails: this runs on every fused request.
        boolean depthIsTheWindow = hasExplicitWindowSize() == false && Objects.nonNull(paginationDepth) && window == paginationDepth;
        Supplier<String> windowSubject = () -> windowSubject(window, depthIsTheWindow);
        if (depthIsTheWindow == false) {
            ceilings.requireWithinMaxResultWindow(window, windowSubject);
        }
        ceilings.requireWithinClauseCeiling(window, windowSubject);
        // The default bent to a ceiling (effectiveWindowSize) and is the window: nothing the user wrote sized it, and the
        // ranking is shallower than the default — silently, since every leg and round 2 succeed. A request over `logs-*`
        // where one index sets index.max_result_window: 10 fuses a window of 10 for all of them; before the clamp that was
        // a 400. Say so in a Warning header, the way a partial leg result is reported, and only on this path.
        if (hasExplicitWindowSize() == false && depthIsTheWindow == false && window < DEFAULT_FUSION_WINDOW_SIZE) {
            HeaderWarning.addWarning(
                String.format(
                    Locale.ROOT,
                    "[%s] query [%s] window lowered from %d to %d by %s; set [%s.%s] to choose it",
                    NAME,
                    FUSION_FIELD.getPreferredName(),
                    DEFAULT_FUSION_WINDOW_SIZE,
                    window,
                    ceilings.describeLowest(),
                    FUSION_FIELD.getPreferredName(),
                    FUSION_KEY_WINDOW_SIZE
                )
            );
        }
        List<QueryBuilder> legs = queries;
        // Validate weights (range, sum, count) before the leg fan-out — a bad weights array otherwise burns a full
        // MultiSearch before the combiner is built in the async callback.
        HybridFusionOrchestrator.validateFusionParams(fusionSpec, legs.size());

        // Counted here, and the position is the point. Not at parse time, because with `fusion: "pipeline"` the techniques
        // come from the resolved search pipeline and are unknown until now (see resolveFusionSpec). And not one line
        // earlier: validateFusionParams is the LAST refusal before the leg fan-out, so counting above it would attribute a
        // technique execution to requests that go on to fail with a 400 -- a mismatched `weights` array, a window past
        // index.max_result_window, a window past the clause ceiling. Those are ordinary user mistakes, so the inflation
        // would not be rare.
        //
        // Reached exactly once per fused request: every earlier return in this method is taken before it -- a nested hybrid
        // rewritten as an enclosing query's match set, the round-2 re-entry guard, a non-SearchRequest rewrite
        // (_explain, _validate/query), and every refusal above. It therefore counts requests that reached the fan-out, with
        // a fusion block or with the default fusion (DefaultFusion). HYBRID_QUERY_FUSION_REQUESTS is counted at parse time
        // from bodies that carry a fusion block, so neither bounds the other: it includes requests refused in between, and
        // these series include classic hybrids that ran with the default fusion.
        updateFusionTechniqueStats(fusionSpec);

        // The legs are resolved to their coordinator fixpoints inside the fan-out action below (FusedLegResolver), and the
        // fan-out, the Tail and the count round all read the RESOLVED legs — so a `neural` leg's inference, like anything
        // else a leg does asynchronously on the coordinator, happens once per request rather than once in the leg sub-search
        // and again when the Tail that carries the leg verbatim is rewritten. What is decided here, before the resolution,
        // reads the legs as written: the fast-path verdict below looks at names and inner_hits, both of which a rewrite
        // carries over to the resolved builder (AbstractQueryBuilder#rewrite inherits _name and boost).
        //
        // The nested fused legs among them still need the resolved config handed down: the fanned-out legs run with the
        // pipeline disabled, while the Tail is rewritten against the user's request, which still carries the pipeline. The
        // BASE config, not the one carrying this query's request weights: a nested fused leg has its own number of
        // sub-queries, so this query's weights are either the wrong count for it (a 400 in the leg's own rewrite) or, worse,
        // the right count and the wrong values. Weights are per hybrid; a nested leg states its own, the same way it keeps
        // its own pagination_depth. Projected onto the resolved legs, inside the action.

        // Last, and the only write-back to the request source: rescore is never propagated to a leg, so it runs on the shard
        // against the query this self-erases into — where the Tail's non-scoring matches are rescore candidates too, and a
        // rescore query matching one would lift a document fusion never ranked. Confining each rescore query to the fused
        // window keeps a rescore able to reorder the hybrid's hits but unable to add to them. It has to happen here, on the
        // pass that fires the legs rather than in the callback that receives them, because core snapshots the rescore list
        // later in this same pass — FusedRescoreScope carries the not-yet-known window in as a placeholder instead. After
        // every validation above, so a refused request leaves the source untouched.
        FusedRescoreScope rescoreScope = FusedRescoreScope.install(searchRequest.source());

        // With a consumer attached the request asked to be profiled, so the legs run profiled too and their trees go to
        // the merger that builds the response's profile section.
        if (Objects.nonNull(legProfileConsumer)) {
            candidateScope.enableLegProfiling();
        }

        // Every consumer below was attached by HybridQuerySearchRequestFilter against the request as submitted, and the
        // filter attached the explain, totals, hits and ranked-page consumers only where this hybrid was the request's own
        // query. Core runs the search pipeline's request processors between that filter and this rewrite (TransportSearchAction:
        // transformRequest, then rewriteAndFetch in its callback), and a processor may have wrapped this very instance —
        // core's filter_query does exactly that (bool{must:[<this>], filter:[…]}) — or changed the request's shape. The
        // consumer then stays attached to a hybrid that is no longer the query, so its presence proves nothing about
        // position or shape any more: both are re-derived here, on the request core is actually executing. A hybrid that
        // is not the request's query keeps every consumer unused, which each merger treats as "nothing to merge".
        // The source is non-null here: requireFusedQueryIsPartOfRequestQuery above refused a request without one.
        final boolean isRequestQuery = searchRequest.source().query() == this;
        // The totals consumer a processor-nested hybrid hands on is null, exactly as a user-nested hybrid's is: whatever the
        // legs happen to count, no total is derived for a query that is not the request's.
        final FusedTotalHitsMerger.TotalHitsConsumer totalHitsConsumerForThisQuery = isRequestQuery ? fusedTotalHitsConsumer : null;
        // The page, likewise: it ends at the ranked documents, which only holds as a contiguous slice while this hybrid is
        // the request's query and the request still orders by the score it produces. So a hybrid a request processor has
        // wrapped — core's filter_query — keeps round 2's page, Tail-only documents at score 0 included, as one the user
        // wrote inside a container does: that bool's filter never reached the legs, so round 2 drops the ranked documents
        // it rejects, and cutting the page at the ranked documents could leave it all but empty (the hybrid's own `filter`
        // is what filters every leg before fusion ranks). Whether round 2 may keep the Tail is not re-read: where the filter
        // attached nothing because round 2 was going to be Top-only, a processor that has since turned the Tail on leaves
        // the page untrimmed too (see HybridQuerySearchRequestFilter#mayKeepThePageToTheRanking). And unlike the count and
        // the fast path below, the trim is not refused for a pipeline with response processors: they run before it, on
        // round 2's page as it is (see FusedRankedPageTrimmer).
        final FusedRankedPageTrimmer.RankedDocsConsumer rankedPageConsumerForThisQuery = isRequestQuery
            && requestPagesTheFusedRanking(searchRequest.source()) ? fusedRankedPageConsumer : null;

        // Same contract for explain: with a consumer attached the request asked to be explained, so the legs explain their
        // hits and the fused breakdown replaces round 2's own explanation of the substituted query — but only while this
        // hybrid still is the request's query, whose score the explanation describes.
        if (Objects.nonNull(fusedExplanationConsumer) && isRequestQuery) {
            candidateScope.enableLegExplain();
        }

        // And for totals: with a consumer attached this hybrid is the request's query, its shape leaves the Tail nothing to
        // do but count, and the request wants a count beyond the window — so the legs count up to the threshold, the one
        // input that can let round 2 drop its Tail (see HybridFusionOrchestrator#totalHitsFromLegs). The count is armed
        // only where it can be used: nothing to count toward (totals off, exact, or a threshold inside the window), a page
        // that reaches past the window (the ranked count is at most the window, so such a page keeps the Tail whatever the
        // legs report), or a search pipeline with response processors (they run before the derived count could reach the
        // response, and would read round 2's window-sized total instead) all leave the legs as they were. The request's
        // shape is re-read here rather than trusted from the consumer's presence: the filter decided it before the search
        // pipeline's request processors ran, and one that adds an aggregation between the two would otherwise have the legs
        // count for a Tail this rewrite is about to keep anyway. The page bound is conservative since FusedRankedPageTrimmer
        // (rankedPageConsumerForThisQuery above); HybridFusionOrchestrator.decideFastPathAfterLegs says why, and names
        // this arming as one of the sites that move together when it is lifted.
        if (Objects.nonNull(totalHitsConsumerForThisQuery)) {
            Integer legTotalHitsThreshold = HybridFusionOrchestrator.legTotalHitsThreshold(searchRequest.source(), window);
            if (Objects.nonNull(legTotalHitsThreshold)
                && HybridFusionOrchestrator.requestShapeAllowsDerivedTotalHits(searchRequest.source())
                && HybridFusionOrchestrator.requestedPageEnd(searchRequest.source()) <= window
                && FusionConfigResolver.resolvedPipelineHasResponseProcessors(searchRequest) == false) {
                candidateScope.enableLegTotalHits(legTotalHitsThreshold);
            }
        }

        // The fast path: a consumer was attached because, as submitted, this hybrid was the request's query in a shape that
        // needs no shard-side round over the fused ranking; both are re-checked here against the executing request (see
        // isRequestQuery above and HybridFusionOrchestrator#requestShapeAllowsFastPath). What is left to check is the legs — a named leg
        // or one declaring inner_hits is answered exactly only by round 2 — and the
        // pipeline: response processors run before an assembled page could reach the response and would see round 2's
        // empty one. Last, and only once everything else passed, the fetch volume: the legs would fetch legs × window
        // documents where round 2 fetches the page, a loss once the extra documents weigh more than the round saved is
        // worth. Their weight is the _source size observed on earlier responses of this shape plus the embedding payload
        // the mapping declares for requested fields (ReturnedEmbeddingFields — a lookup, hence last); an index not yet
        // observed under this _source filter fails closed to two rounds, whose page is the first observation. When all of
        // that holds, the legs fetch the user's fields so the page can be assembled from them, and round 2 is not needed
        // unless the legs' answers force it (buildFusedResult decides that once they are in).
        //
        // The checks are one verdict (FastPathDecision) so that what arms the fast path and what the profile reports
        // about it are the same evaluation. Whether this hybrid is the request's own query is re-derived above
        // (isRequestQuery) rather than trusted from the consumer's presence, and the request's shape is re-read by the
        // verdict, for the reason given for totals above: a search request processor that wraps this hybrid or adds, say,
        // an aggregation between the filter and this rewrite must keep round 2, whose aggregations the assembled page
        // cannot carry. The consumer's presence stays part of the arming condition — it is what says the filter's wrapper
        // is there to swap the page in. A profiled request has no consumer (profile keeps two rounds) but may carry
        // fastPathReportRoot, so its verdict is still evaluated, for the report alone. That verdict deliberately reads the
        // shape as if unprofiled (it describes the unprofiled twin), so arming re-reads the shape with profile honoured:
        // a request processor may have set profile after the filter (core's script processor can), and a profiled
        // request never takes the fast path.
        boolean rootHybrid = (Objects.nonNull(fusedHitsConsumer) || fastPathReportRoot) && isRequestQuery;
        FastPathDecision fastPath = HybridFusionOrchestrator.decideFastPathBeforeLegs(searchRequest, legs, window, rootHybrid);
        boolean fastPathArmed = Objects.nonNull(fusedHitsConsumer)
            && fastPath.allowsSoFar()
            && HybridFusionOrchestrator.requestShapeAllowsFastPath(searchRequest.source());
        if (fastPathArmed) {
            candidateScope.enableLegFetch(searchRequest.source());
        }

        // Always measured, published only when something asked for it. The spans are a handful of nanoTime calls against a
        // fan-out that costs milliseconds, so gating the measurement would buy nothing and would make the profiled and
        // unprofiled code paths differ in more than what they report.
        FusedCoordinatorTimings timings = new FusedCoordinatorTimings().windowSize(window)
            .normalizationTechnique(fusionSpec.normalizationTechnique())
            .combinationTechnique(fusionSpec.combinationTechnique())
            .fastPath(fastPath)
            .defaultFusion(Objects.nonNull(submittedSource));
        // Always constructed, for the same reason, but filled only when the legs actually explained — an unexplained
        // request's legs return no explanations, so this stays empty and is discarded.
        FusedDocExplanations explanations = new FusedDocExplanations();

        SetOnce<QueryBuilder> fused = new SetOnce<>();
        // What happens once every leg has answered: fusion over the legs' RESOLVED forms and their responses, the optional
        // count round, and round 2's query. A local rather than the async action itself so that the action below can resolve
        // and run the legs first (FusedLegResolver) and hand what came back here; the body is the fan-out's continuation as
        // it has always been, reading the resolved legs wherever it used to read the legs as written, except for whether the
        // Tail may materialize a leg, which is still read off the leg as written. The legs' responses arrive in the
        // MultiSearchResponse shape the fan-out always produced, in leg order.
        LegsRunConsumer onLegsRun = (resolvedLegs, multiSearchResponse, client, listener) -> {
            // Fusion, given whatever the union count came to: the counted union when a lazy count-only round ran,
            // else null. Everything after the legs lives here so that the count round — which is conditional, and
            // whose answer fusion needs — can be awaited in between without the fusion being written twice.
            CheckedConsumer<TotalHits, Exception> fuseAndFinish = countedUnion -> {
                // `this` goes onto the substitute as the query it replaced: core overwrites the request's source with
                // the rewritten query, so without it a response processor reading source().query() sees only the fused
                // window. Read in the response phase alone — see HybridFusionQueryBuilder#originalQuery().
                HybridFusionOrchestrator.FusedResult result = HybridFusionOrchestrator.buildFusedResult(
                    searchRequest.source(),
                    multiSearchResponse,
                    legs,
                    resolvedLegs,
                    fusionSpec,
                    window,
                    timings,
                    explanations,
                    this,
                    totalHitsConsumerForThisQuery,
                    fastPathArmed,
                    countedUnion
                );
                QueryBuilder fusedQuery = result.substitute();
                // The assembled page (or null: round 2 runs and its hits stand) goes to the filter's wrapper, which
                // swaps it in before anything else annotates the response's hits.
                if (Objects.nonNull(fusedHitsConsumer)) {
                    fusedHitsConsumer.accept(result.assembledHits());
                }
                // Only round 2 can fill a page with Tail-only documents. An assembled page holds the ranked window
                // alone, and with nothing ranked round 2 is a match_none that returns no hits.
                if (Objects.nonNull(rankedPageConsumerForThisQuery) && fusedQuery instanceof HybridFusionQueryBuilder) {
                    HybridFusionQueryBuilder rankedWindow = (HybridFusionQueryBuilder) fusedQuery;
                    rankedPageConsumerForThisQuery.accept(
                        rankedWindow.rankedIndices(),
                        rankedWindow.rankedIds(),
                        rankedWindow.rankedShards()
                    );
                }
                // Hand the now-known window to the placeholders installed above. Mutates nothing the request holds:
                // the placeholders are already in it, and core rewrites them into the window on its next pass.
                if (Objects.nonNull(rescoreScope)) {
                    rescoreScope.resolve(fusedQuery);
                }
                fused.set(fusedQuery);
                // After the fused query is built, so the phases it measures are all closed. A leg failure throws above
                // and fails the request, so a published entry always describes a completed fusion.
                if (Objects.nonNull(fusionTimingConsumer)) {
                    fusionTimingConsumer.accept(timings);
                }
                // Likewise published only once the window is final: what is described has to be what round 2 will rank.
                if (Objects.nonNull(fusedExplanationConsumer)) {
                    fusedExplanationConsumer.accept(explanations);
                }
                listener.onResponse(null);
            };
            SearchRequest countRequest;
            try {
                collectLegProfiles(multiSearchResponse);
                collectLegTimings(multiSearchResponse, timings);
                // Reported here rather than after the fusion, because this one does not describe the fusion: it says the
                // candidate set fusion was given is short, which is already settled and stays true however the fusion
                // goes. Publishing it before fusion runs also means it is on the record for a response only fusion's own
                // failure could prevent, and such a request fails outright.
                if (Objects.nonNull(legTimeoutConsumer)) {
                    legTimeoutConsumer.accept(timings.anyLegTimedOut());
                }
                // The lazy union count: one size:0 round over the legs' disjunction, issued only for the shapes
                // HybridFusionOrchestrator#unionCountRequest accepts — every leg back exact and below the threshold,
                // the requested page inside what the legs ranked, and a count the window cannot supply.
                // Issued for an ARMED request only, which is what fastPathArmed gates. Armed, settling the total is
                // what lets round 2 be dropped outright, so one extra round buys a whole round back. Un-armed, round 2
                // runs whatever happens, so the count is a THIRD round doing work its Tail would have done inside
                // round 2 — and measured on WANDS with two lexical legs and `sort: [{_score: desc}]` (count-eligible,
                // fast-path-refused), keeping the Tail wins or ties: +5 ms cold to issue the count against +3 ms to
                // keep the Tail, level warm, identical hits.total, flat classic control. The count IS fully
                // request-cacheable, but a cache hit still costs the round trip, so caching brings it level rather
                // than ahead.
                // Beyond that gate leg shape is still not a filter: a lexical leg and an ANN leg that filled its
                // window are both re-executed by the Tail this replaces, so counting them costs no extra graph walk.
                // The per-leg refusals for cost are a short `neural` leg that still carries its inference (a leg
                // resolved here, a `neural_knn` with its vector, does not) and a leg that holds a fused hybrid, whose
                // fan-out the count's own search would run again — see that method for why.
                SearchRequest unionCountSearch = HybridFusionOrchestrator.unionCountRequest(
                    candidateScope,
                    searchRequest.source(),
                    resolvedLegs,
                    multiSearchResponse.getResponses(),
                    window,
                    fastPathArmed
                );
                if (Objects.isNull(unionCountSearch)) {
                    recordWhetherTheTwinWouldHaveCounted(
                        searchRequest,
                        candidateScope,
                        resolvedLegs,
                        multiSearchResponse,
                        window,
                        fastPath
                    );
                    fuseAndFinish.accept(null);
                    return;
                }
                countRequest = unionCountSearch;
            } catch (Exception e) {
                listener.onFailure(e);
                return;
            }
            // Issued OUTSIDE the try above on purpose: that catch fails the request, and a throw from dispatching the
            // count must not fail a request whose legs all succeeded — the count is an optimization, and the fallback a
            // few lines down is to let round 2 count instead. Core routes this to onFailure in practice; this makes the
            // contract hold even if it did not.
            long unionCountStart = System.nanoTime();
            try {
                client.search(countRequest, ActionListener.wrap(countResponse -> {
                    timings.unionCountWaitNanos(System.nanoTime() - unionCountStart);
                    try {
                        // A count is only usable if it saw every shard and finished: a partial or truncated count
                        // understates the union, and reporting an understated total is worse than keeping round 2,
                        // which counts it itself. Null hands the request back to the Tail unchanged. The same
                        // predicate is applied to the legs' own counts — see HybridFusionOrchestrator#answeredCompletely.
                        boolean complete = HybridFusionOrchestrator.answeredCompletely(countResponse);
                        fuseAndFinish.accept(complete ? countResponse.getHits().getTotalHits() : null);
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                    // The count is an optimization, not a result the response needs: round 2 derives the same total
                    // from its own Tail. So a failed count falls back to round 2 rather than failing a request whose
                    // legs all succeeded — the response is the pre-L9 one, which is correct by construction.
                }, countFailure -> {
                    timings.unionCountWaitNanos(System.nanoTime() - unionCountStart);
                    log.debug("fused hybrid union count failed; keeping round 2 for totals", countFailure);
                    try {
                        fuseAndFinish.accept(null);
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                }));
            } catch (Exception dispatchFailure) {
                // Closed here too, so the span measures the attempt rather than reading as "no count was tried". A
                // synchronous dispatch throw is near-instant, so the value is small but not absent — which is the
                // difference a profile reader needs from a request where the gate refused and no round was issued.
                timings.unionCountWaitNanos(System.nanoTime() - unionCountStart);
                log.debug("fused hybrid union count could not be dispatched; keeping round 2 for totals", dispatchFailure);
                try {
                    fuseAndFinish.accept(null);
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            }
        };
        final boolean defaultFusion = Objects.nonNull(submittedSource);
        queryRewriteContext.registerAsyncAction((client, asyncActionListener) -> {
            // A classic hybrid running with the default fusion fails the way doRewrite reports its refusals: saying why fused
            // mode ran, at the failure's own status.
            final ActionListener<?> listener = defaultFusion ? explainingDefaultFusion(asyncActionListener) : asyncActionListener;
            // Each leg to the fixpoint its own coordinator rewrite would reach — a `neural` leg's vector resolved, a
            // `neural_sparse` leg's tokens, a `terms` lookup fetched — and run the moment it is resolved, so a lexical leg
            // runs while a `neural` sibling is still inferring, exactly as the legs overlapped when each resolved inside its
            // own sub-search. Holding the RESOLVED builders is what lets the Tail and the count round reuse them instead of
            // the user's originals, and so what makes a leg's inference happen once per request (see FusedLegResolver for
            // the full account, and for the three fan-out spans it closes on `timings`). A leg's failure — to resolve or to
            // run — is its item's failure in the responses, which groupLegHits reports with the leg's own status; only the
            // machinery's own failure reaches the listener directly.
            FusedLegResolver.resolveAndRun(
                legs,
                queryRewriteContext,
                client,
                candidateScope,
                window,
                leg -> projectResolvedConfigOntoLeg(leg, baseFusionSpec),
                timings,
                ActionListener.wrap(run -> onLegsRun.apply(run.resolvedLegs(), run.responses(), client, listener), listener::onFailure)
            );
        });

        HybridQueryBuilder marker = new HybridQueryBuilder();
        for (QueryBuilder query : queries) {
            marker.add(query);
        }
        copyRequestOptionsTo(marker);
        marker.resolvedFusionSpec = this.resolvedFusionSpec;
        marker.fusedSupplier = fused::get;
        marker.fusedRescoreScope = rescoreScope;
        return marker;
    }

    /**
     * Hands each leg sub-search's profile trees to the merger, keyed by leg index. Does nothing unless the request asked
     * to be profiled. A failed leg has no response and is skipped — the whole request fails on it anyway, in the
     * {@code buildFusedQuery} call immediately below.
     */
    private void collectLegProfiles(final MultiSearchResponse multiSearchResponse) {
        if (Objects.isNull(legProfileConsumer)) {
            return;
        }
        MultiSearchResponse.Item[] items = multiSearchResponse.getResponses();
        for (int legIndex = 0; legIndex < items.length; legIndex++) {
            if (items[legIndex].isFailure()) {
                continue;
            }
            legProfileConsumer.accept(legIndex, items[legIndex].getResponse().getProfileResults());
        }
    }

    /**
     * Records what each leg sub-search reported about itself into {@code timings}, for the {@code debug} section of the
     * coordinator's profile entry.
     *
     * <p>Unconditional, unlike {@link #collectLegProfiles}: these are four values read off a response already in hand, not a
     * profile tree the legs had to be asked to build, so there is nothing to gate. That is also what lets one of the four —
     * each leg's {@code timed_out} — be reported on an unprofiled response, since it is collected whether or not anything
     * asked for the profile entry it renders in. A failed leg is skipped for the same reason as above — it has no response,
     * and the request fails on it in {@code buildFusedQuery} anyway.
     */
    private void collectLegTimings(final MultiSearchResponse multiSearchResponse, final FusedCoordinatorTimings timings) {
        MultiSearchResponse.Item[] items = multiSearchResponse.getResponses();
        for (int legIndex = 0; legIndex < items.length; legIndex++) {
            if (items[legIndex].isFailure()) {
                continue;
            }
            SearchResponse legResponse = items[legIndex].getResponse();
            timings.addLeg(legIndex, legResponse.getTook().millis(), legResponse.getHits().getHits().length, legResponse.isTimedOut());
        }
    }

    /**
     * For a profiled request whose count round was not issued, whether the unprofiled twin's would have been — the one
     * thing the verdict cannot read off its own execution, and what lets it report
     * {@link FastPathDecision#COUNT_ROUND_NOT_RUN_UNDER_PROFILE} instead of the plainer
     * {@link FastPathDecision#COUNT_NOT_SETTLED} (see that class for why {@code would_take} still cannot be {@code true}).
     *
     * <p>Answered by putting the same question to the same gate with {@code fastPathArmed = true} and discarding the
     * request it builds, which costs no round and cannot infer:
     * {@code HybridFusionOrchestrator#unionCountRequest} only builds — its one return is
     * {@code CandidateScope#newUnionCountRequest}, which constructs and mutates no scope state — and whatever a leg
     * would still resolve happens at rewrite, which only dispatching the request would reach. So this cannot cost the
     * inference that the per-leg refusal for a short {@code neural} leg exists to avoid.
     *
     * <p>Asked only where the answer can be read. That is the presence of {@code fusionTimingConsumer} — the channel this
     * verdict is published through, attached by the filter for a profiled request — and <b>not</b> {@code source.profile()},
     * which by this point is the value left by the search pipeline's request processors and so can disagree with what the
     * filter read when it decided to publish anything at all. It also needs the verdict to be unrefused so far: a request
     * already refused before the legs reports that reason, and {@code decideFastPathAfterLegs} returns before it would read
     * this, so computing it would be work whose answer nothing looks at.
     *
     * <p>A throw is swallowed, because un-armed the real call returns at the arming gate before reading the legs while this
     * one runs the whole body, so it can reach code the request itself never did — and a field of a profile must not be able
     * to fail a search.
     */
    private void recordWhetherTheTwinWouldHaveCounted(
        final SearchRequest searchRequest,
        final CandidateScope candidateScope,
        final List<QueryBuilder> legs,
        final MultiSearchResponse multiSearchResponse,
        final int window,
        final FastPathDecision fastPath
    ) {
        if (Objects.isNull(fastPath) || Objects.isNull(fusionTimingConsumer) || fastPath.allowsSoFar() == false) {
            return;
        }
        try {
            fastPath.twinWouldHaveCounted(
                Objects.nonNull(
                    HybridFusionOrchestrator.unionCountRequest(
                        candidateScope,
                        searchRequest.source(),
                        legs,
                        multiSearchResponse.getResponses(),
                        window,
                        true
                    )
                )
            );
        } catch (RuntimeException unanswerable) {
            log.debug("fused hybrid could not establish whether the unprofiled twin would have counted", unanswerable);
        }
    }

    /**
     * This query's match set, as a plain {@code bool{should: legs}} that costs no fan-out.
     *
     * <p>Equal to what the fused query matches, clause for clause. A fused hybrid compiles to
     * {@code bool{ should: [Top...], filter: Tail }} with no {@code minimum_should_match}, so its matches are its Tail's —
     * and the Tail is {@code bool{should: legs}}, the union of the legs. The scores differ (this loses them entirely), which
     * is exactly why this form is only ever used where scores are not read: inside the enclosing query's Tail
     * {@code filter}. A doc that this bool matches while the real fused query would not (or the reverse) does not exist,
     * with one exception: a radial k-NN leg handed over here is rewritten under the enclosing request and takes that
     * request's size, while the fused query's own resolution sizes it at this hybrid's window ({@link FusedLegResolver});
     * where k-NN reads that size, the two match sets can differ.
     *
     * <p>The legs are handed over as-is rather than rewritten here — the caller's rewrite loop keeps going. The one
     * exception is a leg that is itself a fused hybrid: it contributes <i>its</i> match set in this same pass, rather than
     * being left for the next rewrite round. Rewrite descends one level per round ({@code BoolQueryBuilder} rewrites each
     * clause exactly once), and core allows {@link org.opensearch.index.query.Rewriteable#MAX_REWRITE_ROUNDS} rounds for the
     * whole request, so substituting level by level would spend a round per level of nesting — a chain the leg budget admits
     * would exhaust them and fail as an internal error instead of running. Collapsing the chain here makes the cost of a
     * nested chain constant in rounds. Nesting reached through a container leg (a fused hybrid inside a {@code bool} inside
     * a leg) is still substituted a level per round, since only core can rewrite core's containers.
     *
     * <p>{@code match_none} for a legless builder: {@code bool{should: []}} compiles to a {@code MatchAllDocsQuery}, which
     * in a Tail {@code filter} would open the match set to the whole corpus (the same trap
     * {@code HybridFusionOrchestrator#materializedLeg} guards for an empty ANN leg). Parsing rejects an empty
     * {@code queries} array, so this is unreachable from a request — and stated rather than relied upon.
     */
    private QueryBuilder matchSetQuery() {
        if (queries.isEmpty()) {
            return new MatchNoneQueryBuilder();
        }
        BoolQueryBuilder matchSet = new BoolQueryBuilder();
        for (QueryBuilder query : queries) {
            boolean legIsFusedHybrid = query instanceof HybridQueryBuilder && Objects.nonNull(((HybridQueryBuilder) query).fusion());
            matchSet.should(legIsFusedHybrid ? ((HybridQueryBuilder) query).matchSetQuery() : query);
        }
        matchSet.queryName(queryName);
        matchSet.boost(boost);
        return matchSet;
    }

    /**
     * Refuse fused mode when {@link NeuralSearchSettings#HYBRID_FUSION_ENABLED} has been turned off on this cluster.
     *
     * <p>Read live off the cluster settings, like the leg budget, so an operator's update takes effect on the next
     * request. Falls back to the setting's own default when there is no cluster service to read: that is the same value
     * an unconfigured cluster resolves, so an unreadable settings object fans out exactly where a cluster nobody has
     * configured does. The default is on, and this gate keeps no second default of its own, so there is no state in
     * which the two disagree.
     *
     * <p>A refusal rather than a downgrade to classic hybrid, because the two are not the same query: the fusion config
     * a fused request carries in its body has no classic equivalent without a search pipeline, so stripping it would
     * answer 200 with un-normalized scores — and the pre-rewrite {@code HybridQuerySearchRequestFilter} has already
     * decided not to apply classic hybrid's own workarounds to this request.
     */
    private static void requireFusedModeIsEnabled() {
        if (fusedModeEnabled()) {
            return;
        }
        throw new IllegalArgumentException(
            String.format(
                Locale.ROOT,
                "[%s] query [%s] is turned off on this cluster. Set [%s] to true to enable it, or drop the [%s] block and "
                    + "use classic hybrid",
                NAME,
                FUSION_FIELD.getPreferredName(),
                HYBRID_FUSION_ENABLED.getKey(),
                FUSION_FIELD.getPreferredName()
            )
        );
    }

    /**
     * {@link NeuralSearchSettings#HYBRID_FUSION_ENABLED}, read live off the cluster settings; the setting's own default when
     * there are none to read. Shared by {@link #requireFusedModeIsEnabled} and {@link DefaultFusion}, so the two cannot
     * disagree about whether fused mode is on.
     */
    static boolean fusedModeEnabled() {
        ClusterService clusterService = NeuralSearchClusterUtil.instance().getClusterService();
        return Objects.isNull(clusterService) || Objects.isNull(clusterService.getClusterSettings())
            ? HYBRID_FUSION_ENABLED.getDefault(Settings.EMPTY)
            : clusterService.getClusterSettings().get(HYBRID_FUSION_ENABLED);
    }

    /**
     * Whether every node can run round 2: all on {@code MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY} or later. The
     * predicate behind {@link #requireClusterSupportsFusedMode}, for {@link DefaultFusion}; needs the cluster service.
     */
    static boolean clusterSupportsFusedMode() {
        return isVersionOnOrAfterMinReqVersionForFusedModeInHybridQuery(NeuralSearchClusterUtil.instance().getClusterMinVersion());
    }

    /**
     * A fused-mode message, re-stated as one about a classic hybrid that runs with the default fusion.
     *
     * @param template {@link #ERROR_MSG_DEFAULT_FUSION} for a refusal classic mode would have served,
     *                 {@link #ERROR_MSG_DEFAULT_FUSION_FAN_OUT_COST} for a fan-out failure classic mode may avoid,
     *                 {@link #ERROR_MSG_DEFAULT_FUSION_LEG} for one it would have hit as well
     */
    private static String defaultFusionMessage(final String template, final String message) {
        return String.format(
            Locale.ROOT,
            template,
            NAME,
            FUSION_FIELD.getPreferredName(),
            NormalizationProcessor.TYPE,
            RRFProcessor.TYPE,
            message
        );
    }

    /**
     * The async fan-out's listener for a classic hybrid that runs with the default fusion.
     *
     * <p>Re-states fused mode's own account of the fan-out, and only that: a leg's failure, which
     * {@link HybridFusionOrchestrator} raises as an {@link OpenSearchStatusException} carrying the leg's own status. It is
     * the only failure here that speaks of fused mode to a request that never wrote {@code fusion}, so it is the only one
     * that has to say why fused mode ran. Which remedy the message carries follows that status: a leg rejected, a breaker
     * tripped or a shard unavailable can be the fan-out's own cost and classic mode is then a real cure, while a leg the
     * shards refuse outright would fail in classic mode too.
     *
     * <p>A failure fused mode did not author — an internal invariant, such as the orchestrator's own leg-count or
     * {@code _index} guard — is handed back exactly as it came, keeping its own type, status and message rather than being
     * dressed up as something a search pipeline would fix.
     *
     * <p>What this deliberately does not change: a leg's rejection, breaker trip or cancellation still reaches the client
     * as {@code status_exception}, because the orchestrator flattens it to one before this listener sees it, and it does
     * that for an explicit {@code fusion} block too. Carrying the leg's own {@code error.type} to the top level is a
     * change to that behavior for every fused request, not something to decide here.
     */
    static <T> ActionListener<T> explainingDefaultFusion(final ActionListener<T> listener) {
        return new ActionListener<>() {
            @Override
            public void onResponse(final T response) {
                listener.onResponse(response);
            }

            @Override
            public void onFailure(final Exception e) {
                if (e instanceof OpenSearchStatusException == false) {
                    listener.onFailure(e);
                    return;
                }
                RestStatus status = ExceptionsHelper.status(e);
                boolean mayBeTheFanOutsOwnCost = status == RestStatus.TOO_MANY_REQUESTS || status.getStatus() >= 500;
                // No format arguments: LoggerMessageFormat returns the message verbatim, so a {} inside it stays as it is.
                listener.onFailure(
                    new OpenSearchStatusException(
                        defaultFusionMessage(
                            mayBeTheFanOutsOwnCost ? ERROR_MSG_DEFAULT_FUSION_FAN_OUT_COST : ERROR_MSG_DEFAULT_FUSION_LEG,
                            e.getMessage()
                        ),
                        status,
                        e
                    )
                );
            }
        };
    }

    /**
     * Refuse fused mode while any node in the cluster predates it.
     *
     * <p>Round 2 dispatches a {@link HybridFusionQueryBuilder} — a query type introduced together with fused mode — to
     * every shard the request touches, and a node predating that version cannot resolve the {@code hybrid_fusion}
     * {@link org.opensearch.core.common.io.stream.NamedWriteable} name at all, so it fails while deserializing the shard
     * request. That is not a clean error to the client: with {@code allow_partial_search_results} at its default the
     * request still answers 200, with every document on those shards silently missing. A leg fan-out that reached an old
     * node fails the same way, and a still-fused builder dispatched by {@code _explain} / {@code _validate/query} is worse
     * — the {@code fusion} field is gated off the wire, so the old node answers for a <i>classic</i> hybrid instead.
     *
     * <p>Cluster-wide minimum here, where the wire gates on the {@code fusion} field ({@link #doWriteTo} and the
     * {@link StreamInput} constructor) use the peer stream's negotiated version: those pick a serialization format for one
     * known peer, this decides whether the coordinator may enter a path whose recipients are not known yet. Checked at
     * rewrite on the coordinator, before the fan-out, so the refusal costs less than the search it replaces.
     *
     * <p>Over-refuses in one shape — a cluster whose only lagging node holds none of the targeted shards, a
     * cluster-manager-only or coordinating-only node — and that is the intended trade: routing is not knowable at rewrite,
     * and the alternative is answering some of those requests with results silently missing.
     */
    private static void requireClusterSupportsFusedMode() {
        Version clusterMinVersion = NeuralSearchClusterUtil.instance().getClusterMinVersion();
        if (isVersionOnOrAfterMinReqVersionForFusedModeInHybridQuery(clusterMinVersion) == false) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "[%s] query [%s] requires all nodes in the cluster to be on version [%s] or later, but the minimum node "
                        + "version is [%s], so the fused query cannot be dispatched to every shard. Upgrade the remaining "
                        + "nodes, or drop the [%s] block and use classic hybrid",
                    NAME,
                    FUSION_FIELD.getPreferredName(),
                    MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY,
                    clusterMinVersion,
                    FUSION_FIELD.getPreferredName()
                )
            );
        }
    }

    /**
     * Reject a fused {@code hybrid} that is not part of the request's own {@code query}, or that is written inside it but
     * cannot be found in it.
     *
     * <p>Core rewrites six independent positions of a search body against the same coordinator context — {@code query},
     * {@code post_filter}, aggregations, sorts, {@code rescore} and {@code highlight} — so this method is reached for a
     * fused {@code hybrid} written in any of them, and fused mode would fan its legs out from all of them alike. The
     * request's {@code query} is the only one where that is bounded, for two reasons that compound:
     *
     * <ul>
     *   <li>Every guard that counts fan-out counts the request's {@code query} — {@link #validateFusedLegSearchBudget}
     *       walks {@code source().query()} — so a fused hybrid anywhere else is admitted at a counted budget of zero.</li>
     *   <li>A leg sub-search inherits the request's {@code post_filter} verbatim (deliberately — see
     *       {@link CandidateScope}), so a fused hybrid in that position is copied onto every leg it creates, and each leg
     *       re-enters this method with the same body. With an inline {@code fusion} block, which resolves at every level,
     *       that recurses without a fixed point.</li>
     * </ul>
     *
     * <p>Reachability is established by walking the request's query with {@link QueryBuilder#visit}, matching this exact
     * builder, which keeps every legitimate shape: a fused hybrid nested in a {@code bool}, and a fused leg of an enclosing
     * fused hybrid (its leg sub-search carries it as that request's query). Treating "not found" as "assume it is in the
     * query" is what cannot be done — that readmits the unbounded case through
     * {@code {"query": {"wrapper": ...}, "post_filter": {"hybrid": ...}}}, whose {@code post_filter} hybrid is equally
     * invisible.
     *
     * <p>So a fused hybrid the walk cannot see is refused even when it is written inside the {@code query}, and what hides
     * one is a builder that carries a whole query without ever exposing it as a child: a {@code wrapper} query carries its
     * inner query as bytes, and a {@code template} query carries it as an unparsed map that it turns into a builder in a
     * later rewrite round — at which point this request's {@code source()} still holds the {@code template}, because core
     * installs the rewritten source only after the whole rewrite loop has finished. Neither overrides
     * {@link QueryBuilder#visit}, which is the general form of the cause. Container depth is not one of the causes:
     * {@link IdentityFinder} descends the tree itself, so a builder that hands its inner query to {@code accept} without
     * recursing into it — {@code boosting}, {@code script_score} — hides nothing below itself. That set is exactly the set
     * this refusal has to cover, because {@link #countFusedLegSearches} is the same traversal: what is invisible here is
     * counted as zero legs there, which is the condition being guarded against. Refusing is therefore consistent rather
     * than conservative — the shapes given up are the ones whose fan-out cannot be bounded, and each has the same body
     * written without that carrier as its remedy.
     *
     * <p>A {@code wrapper} or {@code template} in a fused hybrid's leg is parsed on this coordinator before the leg
     * sub-search runs ({@link FusedLegResolver}), which would put the hybrid it holds in that sub-search's own query, where
     * this walk finds it. The resolver refuses a leg that declares more leg sub-searches resolved than as written, with this
     * method's message ({@link #notPartOfRequestQueryMessage}).
     *
     * <p>Inside the request's {@code query} this stays looser than what classic mode enforces shard-side
     * ({@code hybrid query must be a top level query and cannot be wrapped into other queries} —
     * {@code org.opensearch.neuralsearch.util.HybridQueryUtil}, which admits only the top level and the first clause of a
     * {@code bool} the engine itself added). In the other positions classic mode does not run its own query phase either:
     * a {@code hybrid} used to filter or to highlight is matched as the disjunction of its clauses, which is the
     * {@code bool} this refusal asks for.
     */
    private void requireFusedQueryIsPartOfRequestQuery(final SearchRequest searchRequest) {
        if (Objects.nonNull(searchRequest.source()) && isReachableFrom(searchRequest.source().query())) {
            return;
        }
        throw new IllegalArgumentException(notPartOfRequestQueryMessage());
    }

    /**
     * The message {@link #requireFusedQueryIsPartOfRequestQuery} refuses with. Package-private for {@link FusedLegResolver},
     * which refuses with it a leg whose resolution brought out a fused hybrid.
     */
    static String notPartOfRequestQueryMessage() {
        return String.format(
            Locale.ROOT,
            "[%s] query [%s] must be part of the request's [query] and reachable within it, so that the leg "
                + "sub-searches it fans out can be counted. It is not: either it is in another position of the body "
                + "— [post_filter], an aggregation filter, a sort, [rescore] or a highlight query, none of which is "
                + "counted — in which case use a [bool] query with the same clauses as [should] there instead, which "
                + "matches what this [%s] matches but scores that disjunction rather than a fused combination; or it "
                + "is inside a query that carries its inner query without exposing it ([wrapper] carries it as bytes, "
                + "[template] as a map it parses in a later rewrite round), in which case write the [%s] directly "
                + "rather than through that query",
            NAME,
            FUSION_FIELD.getPreferredName(),
            NAME,
            NAME
        );
    }

    /**
     * When the request carries a {@code rescore}, require this fused hybrid to be the request's own {@code query} rather
     * than composed into another query.
     *
     * <p>{@link FusedRescoreScope} confines every rescore to this hybrid's fused window, and that window is the request's
     * ranking <i>only</i> when the hybrid is the query. Composed into a {@code bool}, the window is a different set from
     * what the request actually ranks, so confining the rescore to it silently misapplies it rather than erroring:
     * <ul>
     *   <li>a {@code must_not} hybrid's window is the <i>excluded</i> set, disjoint from the surviving results — so the
     *       rescore matches nothing in the result set and is silently inert, dropping the reordering the user asked for;</li>
     *   <li>a {@code should} sibling leaves documents matched only by the other clauses in the result but outside the
     *       window, so the rescore reaches only part of the page;</li>
     *   <li>a second fused hybrid installs its own window over the same rescore, narrowing it to the intersection of the
     *       two windows rather than their union.</li>
     * </ul>
     * Reachable-but-not-the-query is exactly what {@link #requireFusedQueryIsPartOfRequestQuery} still admits (a fused
     * hybrid may filter, or be one clause of a compound query); this is the stricter rule the rescore confinement needs,
     * and only when a rescore is present. The position-aware confinement that would make the composed cases correct is a
     * separate feature; until then they are refused rather than answered inaccurately.
     */
    private void requireFusedHybridIsRequestQueryWhenRescoring(final SearchRequest searchRequest) {
        SearchSourceBuilder source = searchRequest.source();
        if (Objects.isNull(source) || Objects.isNull(source.rescores()) || source.rescores().isEmpty() || this == source.query()) {
            return;
        }
        throw new IllegalArgumentException(
            String.format(
                Locale.ROOT,
                "[%s] a [rescore] with a fused [%s] is only supported when the [%s] is the request's own [query], not "
                    + "composed with other clauses (for example inside a [bool] as a [should], [must] or [must_not], or "
                    + "alongside another fused [%s]): the [rescore] is confined to the fused window, which matches the "
                    + "request's ranking only when the [%s] is the query. Make the [%s] the request's [query], or remove "
                    + "the [rescore]",
                NAME,
                FUSION_FIELD.getPreferredName(),
                NAME,
                NAME,
                NAME,
                NAME
            )
        );
    }

    /**
     * Whether this builder is the given query or one of its descendants, by identity — the tree is walked with
     * {@link QueryBuilder#visit}, and the visitor hands itself back as the child visitor and descends into every builder it
     * is handed, so every depth is searched whether or not the builder above it recurses.
     */
    private boolean isReachableFrom(final QueryBuilder query) {
        if (Objects.isNull(query)) {
            return false;
        }
        IdentityFinder finder = new IdentityFinder(this);
        query.visit(finder);
        return finder.found;
    }

    /**
     * The filter of a {@code neural_knn} query, or {@code null} when {@code queryBuilder} is not one or has none.
     *
     * <p>{@link NeuralKNNQueryBuilder} does not override {@link QueryBuilder#visit}, so a walk sees the builder and nothing
     * below it, while the {@code neural} query it is rewritten from exposes the same filter as a child. A {@code neural} leg
     * on a dense vector field runs in that rewritten form ({@link FusedLegResolver}), so a fused hybrid in its filter sits
     * under a {@code neural_knn} in the leg sub-search. The fused walks read the filter through this and descend into it as
     * into any other child. Public for {@code HybridQuerySearchRequestFilter}, which is in another package.
     */
    public static QueryBuilder neuralKnnFilter(final QueryBuilder queryBuilder) {
        if (queryBuilder instanceof NeuralKNNQueryBuilder neuralKnnQueryBuilder) {
            return neuralKnnQueryBuilder.getKnnQueryBuilder().getFilter();
        }
        return null;
    }

    /**
     * Looks for one exact query builder instance in a query tree.
     *
     * <p>The descent is this visitor's own: {@code accept} calls {@link QueryBuilder#visit} on whatever it is handed,
     * keyed by identity so a builder is entered once however many ways the walk arrives at it. Core's implementations do
     * not agree on descending. Five recurse — {@code bool}, {@code dis_max}, {@code constant_score}, {@code nested} and
     * {@code function_score} call {@code child.visit(subVisitor)} — while {@code boosting}, {@code script_score} and the
     * {@code span_*} builders hand their inner query to {@code accept} and stop there, and the builders that do not
     * override {@code visit} expose nothing at all; of those, a {@code neural_knn}'s filter is read through
     * {@link #neuralKnnFilter}. Trusting them truncates the walk one level below the second group, which
     * {@link #validateFusedLegSearchBudget} reads as an absence of legs rather than as an unknown: a chain of fused
     * hybrids each written one level under a {@code boosting} counted {@code 2 x width} leg sub-searches at every depth,
     * was admitted on that number, and then served {@code width} per level — because each leg sub-search re-roots
     * this same walk at its own leg, where the next level is the root and trivially reachable. The ceiling held per
     * nesting level instead of per request, which is the evasion it exists to prevent.
     *
     * <p>The walk is not cut short once the target is found, deliberately: {@link QueryBuilderVisitor} has no
     * early-termination signal, and every implementation that descends at all does so unconditionally, so even handing
     * back {@link QueryBuilderVisitor#NO_OP_VISITOR} would keep descending — only the comparison would stop, and that
     * already short-circuits. Stopping the traversal itself would mean throwing out of {@code accept} for control flow, for
     * a walk that is linear in a request body the user had to spell out and runs once per fused hybrid at rewrite round 1.
     */
    private static final class IdentityFinder implements QueryBuilderVisitor {
        private final QueryBuilder target;
        private final Set<QueryBuilder> entered = Collections.newSetFromMap(new IdentityHashMap<>());
        private boolean found;

        private IdentityFinder(final QueryBuilder target) {
            this.target = target;
        }

        @Override
        public void accept(final QueryBuilder queryBuilder) {
            if (entered.add(queryBuilder) == false) {
                return;
            }
            found = found || queryBuilder == target;
            queryBuilder.visit(this);
            QueryBuilder neuralKnnFilter = neuralKnnFilter(queryBuilder);
            if (Objects.nonNull(neuralKnnFilter)) {
                accept(neuralKnnFilter);
            }
        }

        @Override
        public QueryBuilderVisitor getChildVisitor(final Occur occur) {
            return this;
        }
    }

    /**
     * Reject a request that would fan out more leg sub-searches than the cluster allows.
     *
     * <p>The counted quantity is <b>declared leg sub-searches</b> — the sum of {@code queries} sizes over every fused
     * {@code hybrid} in the request body — deliberately modelled on {@code indices.query.bool.max_clause_count}: one
     * whole-request count of the units the user actually wrote, checked once at rewrite, against a dynamic cluster
     * setting. Shards are not a factor. A user cannot be asked to reason about legs × shards × nesting: the shard count
     * is a property of the indices they searched, not of the query they wrote, so folding it in would make the same body
     * legal on one cluster and rejected on another, and the number in the error message unreproducible.
     *
     * <p>The default, {@value org.opensearch.neuralsearch.settings.NeuralSearchSettings#DEFAULT_MAX_FUSION_LEG_SEARCHES},
     * is {@link #MAX_NUMBER_OF_SUB_QUERIES} squared — a hybrid may declare 5 legs, so 5 levels of fully-nested hybrids is
     * the shape this admits, and the setting's own floor is {@code MAX_NUMBER_OF_SUB_QUERIES} so that a legal single-level
     * hybrid can never be rejected by it.
     *
     * <p>Counted from the request's own query, not from this builder, so every fused hybrid in a request agrees on one
     * number: sibling hybrids in a {@code bool} each pay for the others, which is the point — the request is what fans
     * out. Nesting is walked through {@link QueryBuilder#visit}, descended by {@link LegSearchCounter} itself so that a
     * builder which exposes a child without recursing into it cannot truncate the count one level below itself. That one
     * number can be read off the request's query alone is what {@link #requireFusedQueryIsPartOfRequestQuery} makes true:
     * it refuses a fused hybrid this same walk cannot see — in another rewritten position of the body, or inside a query
     * that carries its inner query without exposing it. A {@code wrapper} or {@code template} in a leg is rewritten into
     * the query it holds before that leg's sub-search runs ({@link FusedLegResolver}), where a hybrid it held is part of
     * the sub-search's query; the resolver refuses a leg whose resolved form declares more leg sub-searches than the leg as
     * written. So what fans out never exceeds the count, and each leg sub-search's own count of its own leg is a part of it
     * rather than a fresh budget. That leaves total cost linear in the size of the body the user had to spell out, which is
     * the property this guard exists to keep.
     */
    private static void validateFusedLegSearchBudget(final SearchRequest searchRequest) {
        if (Objects.isNull(searchRequest.source())) {
            return;
        }
        int maxLegSearches = maxFusionLegSearches();
        int legSearches = countFusedLegSearches(searchRequest.source().query());
        if (legSearches > maxLegSearches) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "[%s] query [%s] declares %d leg sub-searches in this request, more than [%s] (%d). Each leg of each "
                        + "fused [%s] runs as its own search across the targeted shards; reduce the number of legs or of "
                        + "nested fused [%s] queries, or raise the setting",
                    NAME,
                    FUSION_FIELD.getPreferredName(),
                    legSearches,
                    MAX_FUSION_LEG_SEARCHES.getKey(),
                    maxLegSearches,
                    NAME,
                    NAME
                )
            );
        }
    }

    /**
     * The live value of {@link NeuralSearchSettings#MAX_FUSION_LEG_SEARCHES} on this coordinator. Read from
     * {@link org.opensearch.cluster.service.ClusterService}'s cluster settings so a dynamic update takes effect on the
     * next request; falls back to the default when there is no cluster service to read (no running node — a guardrail
     * must not become a new way to fail).
     */
    private static int maxFusionLegSearches() {
        ClusterService clusterService = NeuralSearchClusterUtil.instance().getClusterService();
        if (Objects.isNull(clusterService) || Objects.isNull(clusterService.getClusterSettings())) {
            return MAX_FUSION_LEG_SEARCHES.getDefault(Settings.EMPTY);
        }
        return clusterService.getClusterSettings().get(MAX_FUSION_LEG_SEARCHES);
    }

    /**
     * Total leg sub-searches the given query declares: the legs of every fused {@code hybrid} in the tree, itself
     * included. Package-private so the count can be asserted per query shape without a cluster.
     */
    static int countFusedLegSearches(final QueryBuilder query) {
        if (Objects.isNull(query)) {
            return 0;
        }
        LegSearchCounter counter = new LegSearchCounter();
        query.visit(counter);
        return counter.legSearches;
    }

    /**
     * Counts the legs of every fused hybrid it is shown. One instance walks the whole tree — it hands itself back as the
     * child visitor and descends into each builder it is handed, so a nested fused hybrid is counted at every depth,
     * including under a builder that exposes a child without recursing into it, and in a {@code neural_knn}'s filter
     * ({@link #neuralKnnFilter}). Keyed by identity, so a builder is counted once however many ways the walk reaches it;
     * a body parsed from a request has a distinct builder per clause, which is what makes that the same thing as
     * counting what the user wrote.
     */
    private static final class LegSearchCounter implements QueryBuilderVisitor {
        private final Set<QueryBuilder> entered = Collections.newSetFromMap(new IdentityHashMap<>());
        private int legSearches;

        @Override
        public void accept(final QueryBuilder queryBuilder) {
            if (entered.add(queryBuilder) == false) {
                return;
            }
            if (queryBuilder instanceof HybridQueryBuilder && Objects.nonNull(((HybridQueryBuilder) queryBuilder).fusion())) {
                legSearches += ((HybridQueryBuilder) queryBuilder).queries().size();
            }
            queryBuilder.visit(this);
            QueryBuilder neuralKnnFilter = neuralKnnFilter(queryBuilder);
            if (Objects.nonNull(neuralKnnFilter)) {
                accept(neuralKnnFilter);
            }
        }

        @Override
        public QueryBuilderVisitor getChildVisitor(final Occur occur) {
            return this;
        }
    }

    /**
     * Refuse a hybrid query of the other mode anywhere among the given sub-queries: a hybrid without {@code fusion} below a
     * fused hybrid ({@code fused} true), or a fused hybrid below a hybrid without {@code fusion}. A fused hybrid nested in a
     * fused hybrid is supported, and a hybrid without {@code fusion} directly under another one (a single-clause {@code bool}
     * counts, because Lucene's rewrite removes it) is refused on the shard.
     *
     * @param rewriteContext the context of this rewrite, used to read the query a {@code wrapper} or {@code template}
     *     sub-query holds without rewriting it: rewriting it would let a fused hybrid there fan out, and a leg search
     *     replaces such a sub-query by the query it holds only after this check has run
     */
    private static void requireNoNestedHybridOfOtherMode(
        final List<QueryBuilder> subQueries,
        final boolean fused,
        final QueryRewriteContext rewriteContext
    ) {
        NestedHybridModeFinder finder = new NestedHybridModeFinder(fused == false, rewriteContext);
        for (QueryBuilder query : subQueries) {
            finder.accept(query);
        }
        if (finder.found) {
            String fusionField = FUSION_FIELD.getPreferredName();
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, ERROR_MSG_MIXED_HYBRID_NESTING, NAME, fusionField, NAME, fusionField, fusionField)
            );
        }
    }

    /**
     * Finds a hybrid query of the given mode at any depth, descending the way {@link LegSearchCounter} does: it hands
     * itself back as the child visitor and descends into each builder it is handed, keyed by identity. It also reads the
     * query a {@code wrapper} or {@code template} query holds, without rewriting it, and a {@code neural_knn}'s filter
     * ({@link #neuralKnnFilter}). Any other query that a builder's own {@code visit} does not hand out, such as the filter
     * of a {@code function_score} function, is not inspected.
     */
    private static final class NestedHybridModeFinder implements QueryBuilderVisitor {
        private final Set<QueryBuilder> entered = Collections.newSetFromMap(new IdentityHashMap<>());
        private final boolean findFused;
        private final QueryRewriteContext rewriteContext;
        private boolean found;

        private NestedHybridModeFinder(final boolean findFused, final QueryRewriteContext rewriteContext) {
            this.findFused = findFused;
            this.rewriteContext = rewriteContext;
        }

        @Override
        public void accept(final QueryBuilder queryBuilder) {
            if (found || entered.add(queryBuilder) == false) {
                return;
            }
            if (queryBuilder instanceof HybridQueryBuilder hybridQueryBuilder
                && Objects.nonNull(hybridQueryBuilder.fusion()) == findFused) {
                found = true;
                return;
            }
            if (queryBuilder instanceof WrapperQueryBuilder || queryBuilder instanceof TemplateQueryBuilder) {
                acceptHeldQuery(queryBuilder);
                return;
            }
            queryBuilder.visit(this);
            QueryBuilder neuralKnnFilter = neuralKnnFilter(queryBuilder);
            if (Objects.nonNull(neuralKnnFilter)) {
                accept(neuralKnnFilter);
            }
        }

        @Override
        public QueryBuilderVisitor getChildVisitor(final Occur occur) {
            return this;
        }

        /**
         * Accepts the query a wrapper or template holds. One that cannot be read is skipped: the wrapper's or template's own
         * rewrite reports it.
         */
        private void acceptHeldQuery(final QueryBuilder holder) {
            QueryBuilder heldQuery;
            try {
                heldQuery = readHeldQuery(holder, rewriteContext);
            } catch (IOException | RuntimeException e) {
                return;
            }
            accept(heldQuery);
        }
    }

    /**
     * Resolve the fusion config for this rewrite, in precedence order:
     * <ol>
     *   <li>the {@code fusion} block on this query body, unless it delegates with {@code source: pipeline} — the block
     *       configures the fusion (technique keys, or the built-in defaults when it names none), and wins outright;</li>
     *   <li>a config projected down by an enclosing fused hybrid ({@link #resolvedFusionSpec}) — this builder is one of
     *       its legs, and the leg request has no pipeline to read;</li>
     *   <li>the search pipeline attached to the request (inline body / {@code ?search_pipeline=} / index default).</li>
     * </ol>
     * {@code null} when none of the three yields a config, which now means only a {@code source: pipeline} block with no
     * pipeline carrying a phase-results processor; the caller fails fast rather than emitting unfused scores.
     */
    private FusionSpec resolveFusionSpec(final SearchRequest searchRequest) {
        if (Objects.nonNull(this.fusion) && hasInlineConfig(this.fusion)) {
            return FusionSpec.fromInlineFusion(this.fusion);
        }
        if (Objects.nonNull(resolvedFusionSpec)) {
            return resolvedFusionSpec;
        }
        return FusionConfigResolver.resolve(searchRequest);
    }

    /**
     * The spec this query fuses by: the resolved base with top-level {@code hybrid.weights} laid over it, or the base
     * itself when the query carries none. Field-level, deliberately: everything in the {@code fusion} block remains
     * block-level, while weights are the one setting a caller tunes per request against techniques it configured once.
     *
     * <p>The long form ({@code fusion.combination.parameters.weights}) is already part of the resolved base; that both forms
     * are never present together is {@link #requireValidWeights}' business, at parse and at the coordinator rewrite, so
     * this is the merge alone.
     */
    static FusionSpec overlayRequestWeights(final FusionSpec base, final List<Float> weights) {
        if (Objects.isNull(weights)) {
            return base;
        }
        float[] perLeg = new float[weights.size()];
        for (int i = 0; i < perLeg.length; i++) {
            perLeg[i] = weights.get(i);
        }
        return base.withWeights(perLeg);
    }

    /** Whether the block carries {@code combination.parameters.weights} — the long form the shorthand must not meet. */
    @SuppressWarnings("unchecked")
    private static boolean hasLongFormWeights(final Map<String, Object> fusion) {
        if (Objects.isNull(fusion) || (fusion.get(FUSION_KEY_COMBINATION) instanceof Map) == false) {
            return false;
        }
        Object parameters = ((Map<String, Object>) fusion.get(FUSION_KEY_COMBINATION)).get(FUSION_KEY_PARAMETERS);
        return parameters instanceof Map && ((Map<String, Object>) parameters).containsKey(WEIGHTS_KEY);
    }

    private static String weightsCarrierConflictMessage() {
        return String.format(
            Locale.ROOT,
            "[%s] query cannot combine [%s] with [%s.%s.%s.%s]: state the weights once",
            NAME,
            WEIGHTS_FIELD.getPreferredName(),
            FUSION_FIELD.getPreferredName(),
            FUSION_KEY_COMBINATION,
            FUSION_KEY_PARAMETERS,
            WEIGHTS_KEY
        );
    }

    /** {@code [hybrid] query [weights] <reason>} — the subject every refusal of the shorthand shares. */
    private static String weightsMessage(final String reason) {
        return String.format(Locale.ROOT, "[%s] query [%s] %s", NAME, WEIGHTS_FIELD.getPreferredName(), reason);
    }

    /**
     * The one statement of the {@code weights} rule: a non-empty list of numbers, one per sub-query, not alongside the long
     * form ({@code fusion.combination.parameters.weights}), each in {@code [0, 1]} and summing to {@code 1}. Returns the
     * weights as the builder carries them. Thrown as {@link IllegalArgumentException}; {@link #fromXContent} wraps that in a
     * {@link ParsingException} at the field's location, and {@link #doRewrite} lets it stand for a builder assembled in
     * code. The reasons are shared with {@link FusionSpec#weightsFromList}, so the long form and the shorthand read the
     * same.
     */
    static List<Float> requireValidWeights(final List<?> weights, final int legCount, final Map<String, Object> fusion) {
        if (hasLongFormWeights(fusion)) {
            throw new IllegalArgumentException(weightsCarrierConflictMessage());
        }
        if (weights.stream().anyMatch(weight -> (weight instanceof Number) == false)) {
            throw new IllegalArgumentException(weightsMessage(FusionSpec.WEIGHTS_MUST_BE_NUMBERS));
        }
        if (weights.isEmpty()) {
            throw new IllegalArgumentException(weightsMessage(FusionSpec.WEIGHTS_MUST_NOT_BE_EMPTY));
        }
        if (weights.size() != legCount) {
            throw new IllegalArgumentException(
                weightsMessage(
                    String.format(Locale.ROOT, "number of weights [%d] must match number of sub-queries [%d]", weights.size(), legCount)
                )
            );
        }
        List<Float> parsed = new ArrayList<>(weights.size());
        for (Object weight : weights) {
            parsed.add(((Number) weight).floatValue());
        }
        SCORE_COMBINATION_UTIL.validateWeights(parsed);
        return Collections.unmodifiableList(parsed);
    }

    /**
     * Hand the already-resolved fusion config down to any leg that is itself a fused hybrid delegating to the pipeline.
     *
     * <p>Legs are fanned out with {@code pipeline=_none} so that per-leg request/response processors do not run
     * ({@link CandidateScope#newLegRequest}); a nested fused hybrid would therefore resolve no config
     * from its own leg request and fail with a message blaming a pipeline the user has correctly configured. Projecting
     * the enclosing config is faithful: resolving from the pipeline is exactly what the nested query would have done,
     * and it is the same request and therefore the same pipeline.
     *
     * <p>Reaches direct legs only, at any nesting depth (each level projects onto its own legs). A fused hybrid buried
     * inside a container query within a leg (e.g. {@code bool{must: hybrid{fusion: {source: pipeline}}}}) is not
     * reachable — {@link QueryBuilder} exposes no generic child accessor — and still fails, now with a message that names
     * the real cause and the two workarounds (drop {@code source}, or name the techniques inline).
     *
     * @return the original list when nothing needed projecting (the common case), else a copy with legs substituted
     */
    static List<QueryBuilder> projectResolvedConfigOntoLegs(final List<QueryBuilder> legs, final FusionSpec resolved) {
        List<QueryBuilder> projected = null;
        for (int i = 0; i < legs.size(); i++) {
            QueryBuilder leg = legs.get(i);
            QueryBuilder projectedLeg = projectResolvedConfigOntoLeg(leg, resolved);
            if (projectedLeg == leg) {
                continue;
            }
            if (Objects.isNull(projected)) {
                projected = new ArrayList<>(legs);
            }
            projected.set(i, projectedLeg);
        }
        return Objects.isNull(projected) ? legs : projected;
    }

    /** As {@link #projectResolvedConfigOntoLegs} for one leg: the leg itself unless it is a fused hybrid delegating to the pipeline. */
    static QueryBuilder projectResolvedConfigOntoLeg(final QueryBuilder leg, final FusionSpec resolved) {
        if ((leg instanceof HybridQueryBuilder) == false) {
            return leg;
        }
        HybridQueryBuilder nested = (HybridQueryBuilder) leg;
        if (Objects.isNull(nested.fusion) || hasInlineConfig(nested.fusion)) {
            return leg;
        }
        return nested.withResolvedFusionSpec(resolved);
    }

    /**
     * The fan-out's continuation ({@link #doRewriteFused}): fusion and round-2 assembly over the legs' resolved forms and
     * their responses, with the client the count round may need and core's listener for the async action.
     */
    @FunctionalInterface
    private interface LegsRunConsumer {
        void apply(List<QueryBuilder> resolvedLegs, MultiSearchResponse responses, Client client, ActionListener<?> listener);
    }

    /**
     * For {@link DefaultFusion}: a copy of this classic hybrid that runs in fused mode with the default techniques, exactly as
     * this query would with {@code fusion: {}}. A copy, because this builder is the caller's and {@code fusion} takes part in
     * {@link #doEquals}. The sub-query instances are shared, so a filter or a DLS restriction already pushed into them stays.
     *
     * @param submitted the request source as the caller submitted it, holding this builder
     */
    HybridQueryBuilder withDefaultFusion(final SearchSourceBuilder submitted) {
        HybridQueryBuilder copy = new HybridQueryBuilder();
        for (QueryBuilder query : queries) {
            copy.add(query);
        }
        copyRequestOptionsTo(copy);
        // The request's own query: its coordinator rewrite accepts the options itself, as it does for a parsed fusion block.
        copy.requestOptionsAccepted = false;
        // Mutable, like the block the parser builds for "fusion": {}.
        copy.fusion = new HashMap<>();
        copy.submittedSource = submitted;
        return copy;
    }

    /**
     * Copy of this builder carrying a fusion config resolved by an enclosing fused hybrid. A copy rather than in-place
     * mutation because the same leg instance is also reused for the Tail, and because {@code fusion} participates in
     * {@link #doEquals}.
     */
    private HybridQueryBuilder withResolvedFusionSpec(final FusionSpec resolved) {
        HybridQueryBuilder copy = new HybridQueryBuilder();
        for (QueryBuilder query : queries) {
            copy.add(query);
        }
        // The nested hybrid's own depth, weights and block, never the enclosing one's.
        copyRequestOptionsTo(copy);
        // This copy becomes the top-level query of a leg sub-search, whose own coordinator rewrite validates it.
        copy.requestOptionsAccepted = false;
        copy.resolvedFusionSpec = resolved;
        // Neither profiling consumer is copied. This copy is a leg of an enclosing fused hybrid, and a leg sub-search
        // re-enters the ActionFilter, which attaches consumers of its own — carrying these over would publish the same
        // trees and the same coordinator entry twice, once under each merger.
        return copy;
    }

    /**
     * True when the {@code fusion} block configures the fusion itself rather than delegating to the attached pipeline.
     *
     * <p>Keys on the absence of {@code source: pipeline}, not on the presence of a technique key: a block that names
     * neither a technique nor a source ({@code fusion: {}} or {@code fusion: {"window_size": N}}) is the
     * built-in-defaults form, and {@link FusionSpec#fromInlineFusion} fills in min_max + arithmetic_mean. Top-level
     * {@code hybrid.weights}, when present, is overlaid after this base is resolved. Reading the pipeline instead would
     * depend on request context the query body does not show — which pipeline the request or the index happens to
     * attach — so it is only ever done when the body asks for it.
     */
    private static boolean hasInlineConfig(final Map<String, Object> fusion) {
        return fusion.containsKey(FUSION_KEY_SOURCE) == false;
    }

    /**
     * Combination techniques wired into the coordinator fusion path. Now every combiner {@code ScoreCombinationFactory}
     * knows, so it no longer narrows anything on its own — which pairings are legal is decided by the classic compatibility
     * matrix in {@link #requireSupportedTechniques}, not here. It stays as the place a future combiner is admitted, and as
     * the check that refuses a name no combiner implements.
     *
     * <p>A technique added here is describable for free: {@code ScoreCombinationTechnique} extends
     * {@code ExplainableTechnique}, so the fused explain path reads {@code describe()} straight off the technique
     * ({@code HybridFusionOrchestrator#recordExplanations}) with no cast, and a combiner that forgot to describe itself
     * is a compile error rather than a {@code ClassCastException} on explained requests only.
     */
    private static final Set<String> FUSED_COMBINATION_TECHNIQUES = Set.of(
        FusionSpec.TECHNIQUE_ARITHMETIC_MEAN,
        FusionSpec.TECHNIQUE_RRF,
        GeometricMeanScoreCombinationTechnique.TECHNIQUE_NAME,
        HarmonicMeanScoreCombinationTechnique.TECHNIQUE_NAME
    );

    /**
     * Fail fast on fusion configs the coordinator path cannot honor, rather than silently mis-fusing. Three checks,
     * ordered so that whichever one fires names the blocker a user can act on:
     * <ol>
     *   <li>the combination technique is inside fused mode's current scope;</li>
     *   <li>the normalization technique has a coordinator-side {@link ScalarNormalizer};</li>
     *   <li>the pairing is one the classic path allows, read from the same matrix classic enforces.</li>
     * </ol>
     * Package-private so the shape-dependent third check can be exercised directly on both shapes; reaching it through
     * {@link #doRewrite} needs a resolvable search pipeline, and so cluster-state metadata.
     */
    static void requireSupportedTechniques(final FusionSpec fusionSpec) {
        final String normalization = fusionSpec.normalizationTechnique();
        final String combination = fusionSpec.combinationTechnique();

        if (FUSED_COMBINATION_TECHNIQUES.contains(combination) == false) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "[%s] query [%s] does not support combination [%s] in fused mode; supported combinations are %s",
                    NAME,
                    FUSION_FIELD.getPreferredName(),
                    combination,
                    new TreeSet<>(FUSED_COMBINATION_TECHNIQUES)
                )
            );
        }

        if (ScalarNormalizers.supportedTechniques().contains(normalization) == false) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "[%s] query [%s] does not support normalization [%s] in fused mode; supported normalizations are %s",
                    NAME,
                    FUSION_FIELD.getPreferredName(),
                    normalization,
                    new TreeSet<>(ScalarNormalizers.supportedTechniques())
                )
            );
        }

        // The score-ranker-processor's own pairing is the one thing the matrix below cannot speak to. That matrix keys on
        // the normalization technique and lists the three means, because it describes the normalization-processor; the
        // score-ranker-processor instead pins the combination to rrf (RRFProcessorFactory) and supplies the rrf
        // normalization itself, so rrf + rrf is the only pairing it can produce. Exempt exactly that, keyed on the shape
        // rather than on the technique names: the same names also arise from a normalization-processor asked to combine
        // rrf-normalized scores by rrf, which classic rejects through this very matrix, so that one must fall through to
        // it. Any *other* normalization alongside rrf is a config contradiction and falls through too, rejected by name.
        if (fusionSpec.shape() == FusionSpec.Shape.SCORE_RANKER_PROCESSOR && FusionSpec.NORMALIZATION_RRF.equals(normalization)) {
            return;
        }

        // Defer to the one compatibility matrix the classic path enforces, so a pairing classic rejects cannot slip in
        // through fused mode. This is now the only thing refusing z_score with geometric or harmonic mean: the scope check
        // above used to reject those combiners outright, which made this branch unreachable, and admitting them is what made
        // it load-bearing. A test asserts the refusal carries THIS message rather than the scope check's, so narrowing the
        // scope set again cannot silently take the case back over.
        final Set<String> classicPairings = ScoreNormalizationFactory.supportedCombinationTechniques(normalization);
        if (classicPairings.contains(combination) == false) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "[%s] query [%s] does not support combination [%s] with normalization [%s]; supported combinations "
                        + "for that normalization are %s",
                    NAME,
                    FUSION_FIELD.getPreferredName(),
                    combination,
                    normalization,
                    new TreeSet<>(classicPairings)
                )
            );
        }
    }

    /**
     * Fused-mode candidate window (top docs per leg): {@code fusion.window_size} when set, else {@code pagination_depth}
     * but never below the default, else the default. {@code pagination_depth} is classic hybrid's name for how deep the
     * candidates reach, so a classic query that adds {@code fusion} keeps paging as deep as it asked to; an explicit
     * {@code window_size} is the fused-mode setting for the same thing, and wins over it.
     *
     * <p>The depth raises the window but never lowers it below what the same query gets without it. Classic's depth is per
     * shard, so a small one still collects many candidates across shards; used as is here, the documentation's own
     * {@code pagination_depth: 10} would fuse a tenth of what the query fuses without the parameter. An explicit
     * {@code window_size} still goes lower.
     *
     * <p>The default, and the floor a smaller depth is raised to, are values the user never wrote, so they bend to the
     * ceilings rather than fail the request: on an index whose {@code index.max_result_window} is 50, or a node whose
     * clause ceiling is lower than the default, the default window is that ceiling (never below 1), and a classic body
     * with {@code pagination_depth: 10} that adds {@code fusion} keeps working as it did without it. What the user wrote —
     * an explicit {@code window_size}, or a depth that is itself over a ceiling — is still refused, naming that value. A
     * default that bent is reported in a {@code Warning} header by {@link #doRewriteFused}, since the shallower ranking is
     * otherwise invisible in a normal 200.
     *
     * <p>The depth is otherwise taken as is, although classic's is per shard and this window is global per leg. Scaling
     * it by the number of shards searched would not stay bounded: every leg already asks every shard for the whole window,
     * so a shard-scaled window grows the request's work with the square of the shard count.
     */
    private int effectiveWindowSize(final WindowCeilings ceilings) {
        if (hasExplicitWindowSize()) {
            return ((Number) fusion.get(FUSION_KEY_WINDOW_SIZE)).intValue();
        }
        int defaultWindow = Math.max(1, Math.min(DEFAULT_FUSION_WINDOW_SIZE, ceilings.lowest()));
        if (Objects.nonNull(paginationDepth)) {
            return Math.max(paginationDepth, defaultWindow);
        }
        return defaultWindow;
    }

    /**
     * The subject of an error that bounds the window — the field and value the user can act on, in the form
     * {@code [field] (value)}: {@code pagination_depth} when it is the window, {@code fusion.window_size} when set. The
     * default is clamped to the ceilings and can only exceed one in a degenerate configuration (a clause ceiling below
     * one); it is then named as the default rather than as a {@code window_size} the request never set. A depth beside it
     * is then the window itself (a positive depth is never below a default of 1), so it is named as the depth.
     */
    private String windowSubject(final int window, final boolean depthIsTheWindow) {
        if (depthIsTheWindow) {
            return depthSubject(paginationDepth);
        }
        if (hasExplicitWindowSize()) {
            return String.format(Locale.ROOT, "[%s.%s] (%d)", FUSION_FIELD.getPreferredName(), FUSION_KEY_WINDOW_SIZE, window);
        }
        return String.format(Locale.ROOT, "the default [%s.%s] (%d)", FUSION_FIELD.getPreferredName(), FUSION_KEY_WINDOW_SIZE, window);
    }

    private static String depthSubject(final int depth) {
        return String.format(Locale.ROOT, "[%s] (%d)", PAGINATION_DEPTH_FIELD.getPreferredName(), depth);
    }

    /** Whether the request names a window itself. Fused-only: every caller runs under {@link #doRewriteFused}. */
    private boolean hasExplicitWindowSize() {
        return fusion.get(FUSION_KEY_WINDOW_SIZE) instanceof Number;
    }

    /**
     * The two ceilings a fused window has to fit under, resolved once per rewrite.
     *
     * <p><b>{@code index.max_result_window}</b>, the lowest over the request's concrete indices (resolved coordinator-side:
     * there is no shard {@link QueryShardContext} at rewrite). Each leg fires {@code size=window} per shard, so a window
     * above it would fail in the legs; classic hybrid enforces the same ceiling on {@code pagination_depth}. An index whose
     * metadata is missing from the cluster state is skipped: it was deleted between the two reads inside
     * {@code getIndexMetadataList}, and core's own index resolution then either fails the search on it (an index named
     * explicitly) or leaves it out (a wildcard, or {@code ignore_unavailable}), so skipping its ceiling lets nothing
     * through.
     *
     * <p><b>The clause ceiling</b>, {@code indices.query.bool.max_clause_count} less the one clause the Tail filter
     * occupies in the same bool. The self-erased query's Top is one {@code should} clause per ranked document in a single
     * {@code bool}, and {@code BooleanQuery.Builder#add} throws {@code TooManyClauses} as soon as one bool exceeds the
     * setting — which defaults to 1024 and is unrelated to {@code index.max_result_window} (default 10000), so without this
     * a {@code window_size} in the thousands parses, fans out, fuses, and only then fails on every shard. Whether a request
     * needs the Tail is only known once the legs have answered, so the window has to fit either way. The setting is a
     * dynamic node setting that {@code SearchService} keeps in sync with Lucene's static, so reading the static here
     * reflects the live value on this coordinator. Necessary, not sufficient: the Tail's own clauses are the user's legs
     * and cannot be counted at rewrite, so a request within this bound can still exceed the ceiling through an enormous
     * leg query. The {@code _index} qualification on each Top clause costs nothing against this bound — on the shard's own
     * index the {@code _index} filter is a MatchAll that {@code BooleanQuery.rewrite} removes, collapsing the clause back
     * to {@code constant_score(ids)}.
     */
    private static final class WindowCeilings {
        private final int maxResultWindow;
        private final String maxResultWindowIndex;
        private final int maxClauseCount;

        private WindowCeilings(final int maxResultWindow, final String maxResultWindowIndex, final int maxClauseCount) {
            this.maxResultWindow = maxResultWindow;
            this.maxResultWindowIndex = maxResultWindowIndex;
            this.maxClauseCount = maxClauseCount;
        }

        static WindowCeilings resolve(final SearchRequest searchRequest) {
            int lowestMaxResultWindow = Integer.MAX_VALUE;
            String lowestIndex = null;
            for (IndexMetadata indexMetadata : NeuralSearchClusterUtil.instance().getIndexMetadataList(searchRequest)) {
                if (Objects.isNull(indexMetadata)) {
                    continue;
                }
                int maxResultWindow = IndexSettings.MAX_RESULT_WINDOW_SETTING.get(indexMetadata.getSettings());
                if (maxResultWindow < lowestMaxResultWindow) {
                    lowestMaxResultWindow = maxResultWindow;
                    lowestIndex = indexMetadata.getIndex().getName();
                }
            }
            return new WindowCeilings(lowestMaxResultWindow, lowestIndex, IndexSearcher.getMaxClauseCount());
        }

        int clauseCeiling() {
            return maxClauseCount - TAIL_CLAUSE_RESERVE;
        }

        /** The tighter of the two, for the default window to bend to. */
        int lowest() {
            return Math.min(maxResultWindow, clauseCeiling());
        }

        /** The ceiling {@link #lowest} is, named for a warning: the setting, its value, and the index when it is an index's. */
        String describeLowest() {
            if (maxResultWindow <= clauseCeiling()) {
                return String.format(
                    Locale.ROOT,
                    "[%s] (%d) of index [%s]",
                    IndexSettings.MAX_RESULT_WINDOW_SETTING.getKey(),
                    maxResultWindow,
                    maxResultWindowIndex
                );
            }
            return String.format(Locale.ROOT, "[%s] (%d)", SearchService.INDICES_MAX_CLAUSE_COUNT_SETTING.getKey(), maxClauseCount);
        }

        /** {@code subject} is the {@code [field] (value)} phrase the error names (see {@code windowSubject}), built only on failure. */
        void requireWithinMaxResultWindow(final int value, final Supplier<String> subject) {
            if (value > maxResultWindow) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "[%s] query %s must be less than or equal to [%s] (%d) for index [%s]",
                        NAME,
                        subject.get(),
                        IndexSettings.MAX_RESULT_WINDOW_SETTING.getKey(),
                        maxResultWindow,
                        maxResultWindowIndex
                    )
                );
            }
        }

        void requireWithinClauseCeiling(final int window, final Supplier<String> subject) {
            if (window > clauseCeiling()) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "[%s] query %s must be less than [%s] (%d): the fused query holds one clause per ranked "
                            + "document plus one for the tail",
                        NAME,
                        subject.get(),
                        SearchService.INDICES_MAX_CLAUSE_COUNT_SETTING.getKey(),
                        maxClauseCount
                    )
                );
            }
        }
    }

    /**
     * Indicates whether some other QueryBuilder object of the same type is "equal to" this one.
     * @param obj
     * @return true if objects are equal
     */
    @Override
    protected boolean doEquals(HybridQueryBuilder obj) {
        if (this == obj) {
            return true;
        }
        if (Objects.isNull(obj)) {
            return false;
        }
        EqualsBuilder equalsBuilder = new EqualsBuilder();
        equalsBuilder.append(queries, obj.queries);
        equalsBuilder.append(paginationDepth, obj.paginationDepth);
        equalsBuilder.append(weights, obj.weights);
        equalsBuilder.append(fusion, obj.fusion);
        return equalsBuilder.isEquals();
    }

    /**
     * Create hash code for current hybrid query builder object
     * @return hash code
     */
    @Override
    protected int doHashCode() {
        return Objects.hash(queries, paginationDepth, weights, fusion);
    }

    /**
     * Returns the name of the writeable object
     * @return
     */
    @Override
    public String getWriteableName() {
        return NAME;
    }

    private List<QueryBuilder> readQueries(StreamInput in) throws IOException {
        return in.readNamedWriteableList(QueryBuilder.class);
    }

    private void writeQueries(StreamOutput out, List<? extends QueryBuilder> queries) throws IOException {
        out.writeNamedWriteableList(queries);
    }

    private Collection<Query> toQueries(Collection<QueryBuilder> queryBuilders, QueryShardContext context) throws QueryShardException {
        List<Query> queries = queryBuilders.stream().map(qb -> {
            try {
                return qb.rewrite(context).toQuery(context);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }).filter(Objects::nonNull).collect(Collectors.toList());
        return queries;
    }

    /**
     * Parse-time (HTTP 400) structural validation of the {@code fusion} block. The value type (string|object) is already
     * enforced by the parser branches; this checks the object's internal consistency:
     * <ul>
     *   <li>unknown top-level key (outside {@code source|normalization|combination|window_size}) → 400;</li>
     *   <li>{@code source: "pipeline"} alongside inline {@code normalization}/{@code combination} → 400 (contradiction:
     *       read-from-pipeline vs inline config);</li>
     *   <li>{@code source} present but not {@code "pipeline"} → 400;</li>
     *   <li>{@code normalization}/{@code combination} present but not an object → 400 (a bare string would otherwise fall
     *       through every {@code instanceof Map} gate in {@link FusionSpec} to the min_max + arithmetic_mean defaults, and
     *       fuse by a technique the user did not ask for — the shorthand {@code "fusion": "pipeline"} one level up makes
     *       {@code "combination": "rrf"} an easy thing to write);</li>
     *   <li>{@code window_size} non-positive → 400 (the upper bounds — {@code index.max_result_window} and the bool clause
     *       ceiling — are checked at rewrite on the coordinator, see {@link #doRewriteFused});</li>
     *   <li>{@code pagination_depth} non-positive → 400. A positive one is accepted, so a classic hybrid query keeps its
     *       syntax when {@code fusion} is added, and, when {@code window_size} is unset, sizes the window — never below
     *       the default (see {@link #effectiveWindowSize}); its upper bounds are checked at rewrite, alongside the
     *       window's.</li>
     * </ul>
     */
    private static void validateFusion(final Map<String, Object> fusion, final Integer paginationDepth, final XContentParser parser) {
        String unknownKey = firstUnknownFusionKey(fusion);
        if (Objects.nonNull(unknownKey)) {
            throw new ParsingException(parser.getTokenLocation(), unknownFusionKeyMessage(unknownKey));
        }

        Object source = fusion.get(FUSION_KEY_SOURCE);
        if (Objects.nonNull(source)) {
            if (FUSION_SOURCE_PIPELINE.equals(source) == false) {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    String.format(
                        Locale.ROOT,
                        "[%s] query [%s.%s] must be [%s]",
                        NAME,
                        FUSION_FIELD.getPreferredName(),
                        FUSION_KEY_SOURCE,
                        FUSION_SOURCE_PIPELINE
                    )
                );
            }
            if (fusion.containsKey(FUSION_KEY_NORMALIZATION) || fusion.containsKey(FUSION_KEY_COMBINATION)) {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    String.format(
                        Locale.ROOT,
                        "[%s] query [%s] cannot combine [%s: %s] with inline [%s]/[%s]",
                        NAME,
                        FUSION_FIELD.getPreferredName(),
                        FUSION_KEY_SOURCE,
                        FUSION_SOURCE_PIPELINE,
                        FUSION_KEY_NORMALIZATION,
                        FUSION_KEY_COMBINATION
                    )
                );
            }
        }

        for (String clause : List.of(FUSION_KEY_NORMALIZATION, FUSION_KEY_COMBINATION)) {
            Object value = fusion.get(clause);
            if (Objects.nonNull(value) && (value instanceof Map) == false) {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    String.format(
                        Locale.ROOT,
                        "[%s] query [%s.%s] must be an object, got [%s]",
                        NAME,
                        FUSION_FIELD.getPreferredName(),
                        clause,
                        value
                    )
                );
            }
        }

        Object windowSize = fusion.get(FUSION_KEY_WINDOW_SIZE);
        if (Objects.nonNull(windowSize)) {
            if ((windowSize instanceof Number) == false) {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    String.format(
                        Locale.ROOT,
                        "[%s] query [%s.%s] must be a positive integer",
                        NAME,
                        FUSION_FIELD.getPreferredName(),
                        FUSION_KEY_WINDOW_SIZE
                    )
                );
            }
            if (((Number) windowSize).intValue() <= 0) {
                throw new ParsingException(
                    parser.getTokenLocation(),
                    String.format(
                        Locale.ROOT,
                        "[%s] query [%s.%s] must be greater than 0",
                        NAME,
                        FUSION_FIELD.getPreferredName(),
                        FUSION_KEY_WINDOW_SIZE
                    )
                );
            }
        }

        // Here rather than on the shard, where classic hybrid checks it: a fused query never reaches doToQuery.
        if (Objects.nonNull(paginationDepth) && paginationDepth <= 0) {
            throw new ParsingException(
                parser.getTokenLocation(),
                String.format(Locale.ROOT, "[%s] query [%s] must be greater than 0", NAME, PAGINATION_DEPTH_FIELD.getPreferredName())
            );
        }
    }

    /**
     * The first key of a {@code fusion} block that is not one of the four it may carry ({@code source},
     * {@code normalization}, {@code combination}, {@code window_size}), or null. Asked at parse for the request body and
     * at the coordinator rewrite for a builder assembled in code — one list of keys for both.
     */
    private static String firstUnknownFusionKey(final Map<String, Object> fusion) {
        for (String key : fusion.keySet()) {
            if (FUSION_KEY_SOURCE.equals(key) == false
                && FUSION_KEY_NORMALIZATION.equals(key) == false
                && FUSION_KEY_COMBINATION.equals(key) == false
                && FUSION_KEY_WINDOW_SIZE.equals(key) == false) {
                return key;
            }
        }
        return null;
    }

    private static String unknownFusionKeyMessage(final String key) {
        return String.format(Locale.ROOT, "[%s] query [%s] contains unknown key [%s]", NAME, FUSION_FIELD.getPreferredName(), key);
    }

    private static void validatePaginationDepth(final Integer paginationDepth, final QueryShardContext queryShardContext) {
        if (Objects.isNull(paginationDepth)) {
            return;
        }
        if (paginationDepth < LOWER_BOUND_OF_PAGINATION_DEPTH) {
            throw new IllegalArgumentException(
                String.format(Locale.ROOT, "pagination_depth should be greater than %s", LOWER_BOUND_OF_PAGINATION_DEPTH)
            );
        }
        // compare pagination depth with OpenSearch setting index.max_result_window
        // see https://opensearch.org/docs/latest/install-and-configure/configuring-opensearch/index-settings/
        int maxResultWindowIndexSetting = queryShardContext.getIndexSettings().getMaxResultWindow();
        if (paginationDepth > maxResultWindowIndexSetting) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "pagination_depth should be less than or equal to %s setting",
                    IndexSettings.MAX_RESULT_WINDOW_SETTING.getKey()
                )
            );
        }
    }

    /**
     * visit method to parse the HybridQueryBuilder by a visitor
     */
    @Override
    public void visit(QueryBuilderVisitor visitor) {
        visitor.accept(this);
        // getChildVisitor of NeuralSearchQueryVisitor return this.
        // therefore any argument can be passed. Here we have used Occcur.MUST as an argument.
        QueryBuilderVisitor subVisitor = visitor.getChildVisitor(Occur.MUST);
        for (QueryBuilder subQueryBuilder : queries) {
            subQueryBuilder.visit(subVisitor);
        }
    }

    /**
     * Extracts the inner hits from the hybrid query tree structure.
     * While it extracts inner hits, child inner hits are inlined into the inner hit builder they belong to.
     * This implementation handles inner hits for all sub-queries within the hybrid query.
     *
     * @param innerHits the map to collect inner hit contexts, where the key is the inner hit name
     *                   and the value is the corresponding inner hit context builder
     */
    @Override
    protected void extractInnerHitBuilders(Map<String, InnerHitContextBuilder> innerHits) {
        for (QueryBuilder queryBuilder : queries) {
            InnerHitContextBuilder.extractInnerHits(queryBuilder, innerHits);
        }
    }

    /**
     * Parse-time usage counters for one hybrid query.
     *
     * <p>{@code HYBRID_QUERY_REQUESTS} is incremented for <b>every</b> hybrid, classic or resolver, so it stays the
     * all-hybrid total; {@code hasFusion} adds the bodies that wrote a {@code fusion} block to their own counter beside it
     * rather than instead of it. How much hybrid runs in the resolver, explicitly or with the default fusion
     * ({@link DefaultFusion}), is read off the per-technique series instead — the sum of the combination series over
     * {@code HYBRID_QUERY_REQUESTS} — so a migration from classic to resolver shows up as a rising share and not as a fall in
     * hybrid usage.
     *
     * <p>Counted at parse time, so it counts <i>requests as submitted</i>. A request refused later at rewrite (fused mode
     * disabled, an unsupported technique, cross-cluster) still counts here, and so do {@code _validate/query} and
     * {@code _explain}, which parse a query without searching. That is pre-existing for the three flags beside it. The
     * per-technique counters are counted at rewrite instead, and also count classic hybrids that run with the default fusion
     * ({@link DefaultFusion}), which {@code hasFusion} does not.
     */
    public static void updateQueryStats(boolean hasFilter, boolean hasPagination, boolean hasInnerHits, boolean hasFusion) {
        EventStatsManager.increment(EventStatName.HYBRID_QUERY_REQUESTS);
        if (hasFusion) {
            EventStatsManager.increment(EventStatName.HYBRID_QUERY_FUSION_REQUESTS);
        }
        if (hasFilter) {
            EventStatsManager.increment(EventStatName.HYBRID_QUERY_FILTER_REQUESTS);
        }
        if (hasPagination) {
            EventStatsManager.increment(EventStatName.HYBRID_QUERY_PAGINATION_REQUESTS);
        }
        if (hasInnerHits) {
            EventStatsManager.increment(EventStatName.HYBRID_QUERY_INNER_HITS_REQUESTS);
        }
    }

    /**
     * Per-technique usage for resolver mode, from the resolved {@link FusionSpec}.
     *
     * <p>Fused-specific rather than reusing {@code NORM_TECHNIQUE_*}/{@code COMB_TECHNIQUE_*}, because those are
     * incremented by the classic search-pipeline processors and merging the two could not answer "which techniques does the
     * resolver get used with". The reachable set is also not classic's: fused mode admits normalization
     * min_max/z_score/l2/<b>rrf</b> and combination arithmetic_mean/rrf/geometric_mean/harmonic_mean, so it <i>can</i>
     * report rrf normalization, for which no classic counter exists.
     *
     * <p><b>One counter per name admitted by {@link #FUSED_COMBINATION_TECHNIQUES} and by the fused normalization
     * allowlist, and that coupling is the thing to keep.</b> Widening either set without adding a counter here does not
     * fail anything — the name falls to the {@code default} arm and the request is counted in no technique series of that
     * kind. Every request that reaches the fan-out adds to exactly one normalization series and one combination series, so
     * the two sums stay equal, and a missing counter shows up as the two sums drifting apart. That is exactly what happened
     * when geometric_mean and harmonic_mean were admitted.
     *
     * <p>The {@code default} arms are still deliberate: an unrecognized name is not counted rather than counted as
     * something else, so the failure mode of the next widening is a missing series instead of an inflated one.
     */
    static void updateFusionTechniqueStats(final FusionSpec fusionSpec) {
        switch (fusionSpec.normalizationTechnique()) {
            case FusionSpec.NORMALIZATION_MIN_MAX -> EventStatsManager.increment(EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS);
            case ZScoreNormalizationTechnique.TECHNIQUE_NAME -> EventStatsManager.increment(
                EventStatName.HYBRID_QUERY_FUSION_NORM_ZSCORE_EXECUTIONS
            );
            case L2ScoreNormalizationTechnique.TECHNIQUE_NAME -> EventStatsManager.increment(
                EventStatName.HYBRID_QUERY_FUSION_NORM_L2_EXECUTIONS
            );
            case FusionSpec.NORMALIZATION_RRF -> EventStatsManager.increment(EventStatName.HYBRID_QUERY_FUSION_NORM_RRF_EXECUTIONS);
            default -> {
            }
        }
        switch (fusionSpec.combinationTechnique()) {
            case FusionSpec.TECHNIQUE_ARITHMETIC_MEAN -> EventStatsManager.increment(
                EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS
            );
            case FusionSpec.TECHNIQUE_RRF -> EventStatsManager.increment(EventStatName.HYBRID_QUERY_FUSION_COMB_RRF_EXECUTIONS);
            case GeometricMeanScoreCombinationTechnique.TECHNIQUE_NAME -> EventStatsManager.increment(
                EventStatName.HYBRID_QUERY_FUSION_COMB_GEOMETRIC_EXECUTIONS
            );
            case HarmonicMeanScoreCombinationTechnique.TECHNIQUE_NAME -> EventStatsManager.increment(
                EventStatName.HYBRID_QUERY_FUSION_COMB_HARMONIC_EXECUTIONS
            );
            default -> {
            }
        }
    }

    private static void throwUnsupportedFilterParsingException(XContentParser parser) {
        throw new ParsingException(
            parser.getTokenLocation(),
            String.format(Locale.ROOT, ERROR_MSG_FILTER_MUST_BE_QUERY_OBJECT, NAME, FILTER_FIELD.getPreferredName())
        );
    }

    private static void throwUnsupportedFieldParsingException(XContentParser parser, String fieldName) {
        log.error(String.format(Locale.ROOT, "[%s] query does not support [%s]", NAME, fieldName));
        throw new ParsingException(parser.getTokenLocation(), String.format(Locale.ROOT, "Field is not supported by [%s] query", NAME));
    }
}
