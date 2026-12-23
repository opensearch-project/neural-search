/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.plugin;

import static org.opensearch.neuralsearch.highlight.SemanticHighlightingConstants.HIGHLIGHTER_TYPE;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_COLLAPSE_DISTINCT_GROUPS_ENABLED;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_ENABLED;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_FAST_PATH_FETCH_BUDGET;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_COLLAPSE_DOCS_PER_GROUP_PER_SUBQUERY;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.RERANKER_MAX_DOC_FIELDS;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.NEURAL_STATS_ENABLED;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.SEMANTIC_INGEST_BATCH_SIZE;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.index.IndexModule;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.codec.CodecServiceFactory;
import org.opensearch.index.mapper.Mapper;
import org.opensearch.indices.breaker.BreakerSettings;
import org.opensearch.ml.client.MachineLearningNodeClient;
import org.opensearch.neuralsearch.highlight.SemanticHighlighter;
import org.opensearch.neuralsearch.highlight.single.SemanticHighlighterEngine;
import org.opensearch.neuralsearch.highlight.single.extractor.QueryTextExtractorRegistry;
import com.google.common.collect.ImmutableList;
import lombok.extern.log4j.Log4j2;
import org.opensearch.action.ActionRequest;
import org.opensearch.neuralsearch.query.NeuralQueryBuilder;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
import org.opensearch.neuralsearch.query.HybridFusionQueryBuilder;
import org.opensearch.neuralsearch.query.FusedWindowGuardRescorerBuilder;
import org.opensearch.neuralsearch.query.NeuralSparseQueryBuilder;
import org.opensearch.neuralsearch.query.NeuralKNNQueryBuilder;
import org.opensearch.neuralsearch.query.AgenticSearchQueryBuilder;
import org.opensearch.neuralsearch.grpc.proto.request.search.query.HybridQueryBuilderProtoConverter;
import org.opensearch.neuralsearch.search.collector.HybridQueryCollectorContextSpecFactory;
import org.opensearch.neuralsearch.search.query.HybridQueryFetchWindowListener;
import org.opensearch.neuralsearch.search.query.HybridQueryPhaseSearcher;
import org.opensearch.neuralsearch.rest.RestNeuralSparseClearCacheHandler;
import org.opensearch.neuralsearch.rest.RestNeuralSparseWarmupHandler;
import org.opensearch.neuralsearch.settings.NeuralSearchSettingsAccessor;
import org.opensearch.neuralsearch.stats.events.EventStatsManager;
import org.opensearch.neuralsearch.stats.info.InfoStatsManager;
import org.opensearch.index.mapper.MappingTransformer;
import org.opensearch.neuralsearch.mapper.SemanticFieldMapper;
import org.opensearch.neuralsearch.mappingtransformer.SemanticMappingTransformer;
import org.opensearch.neuralsearch.ml.resolver.DefaultSemanticModelResolver;
import org.opensearch.neuralsearch.ml.resolver.SemanticModelResolver;
import org.opensearch.neuralsearch.settings.SemanticModelSelectionSettingsAccessor;
import org.opensearch.neuralsearch.processor.factory.SemanticFieldProcessorFactory;
import org.opensearch.plugins.MapperPlugin;
import org.opensearch.search.query.QueryCollectorContextSpecFactory;
import org.opensearch.search.query.QueryPhaseSearcher;
import org.opensearch.neuralsearch.sparse.SparseIndexEventListener;
import org.opensearch.neuralsearch.sparse.SparseSettings;
import org.opensearch.neuralsearch.sparse.cache.CircuitBreakerManager;
import org.opensearch.neuralsearch.sparse.cache.MemoryUsageManager;
import org.opensearch.neuralsearch.sparse.codec.SparseCodecService;
import org.opensearch.plugins.CircuitBreakerPlugin;
import org.opensearch.transport.client.Client;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.settings.SettingsFilter;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.env.NodeEnvironment;

import org.opensearch.ingest.Processor;
import org.opensearch.neuralsearch.executors.HybridQueryExecutor;
import org.opensearch.neuralsearch.ml.MLCommonsClientAccessor;
import org.opensearch.neuralsearch.processor.AgenticQueryTranslatorProcessor;
import org.opensearch.neuralsearch.processor.AgenticContextResponseProcessor;
import org.opensearch.neuralsearch.processor.ExplanationResponseProcessor;
import org.opensearch.neuralsearch.processor.NeuralQueryEnricherProcessor;
import org.opensearch.neuralsearch.processor.NeuralSparseTwoPhaseProcessor;
import org.opensearch.neuralsearch.processor.NormalizationProcessor;
import org.opensearch.neuralsearch.processor.NormalizationProcessorWorkflow;
import org.opensearch.neuralsearch.processor.RRFProcessor;
import org.opensearch.neuralsearch.processor.SparseEncodingProcessor;
import org.opensearch.neuralsearch.processor.TextChunkingProcessor;
import org.opensearch.neuralsearch.processor.TextEmbeddingProcessor;
import org.opensearch.neuralsearch.processor.TextImageEmbeddingProcessor;
import org.opensearch.neuralsearch.processor.combination.ScoreCombinationFactory;
import org.opensearch.neuralsearch.processor.combination.ScoreCombiner;
import org.opensearch.neuralsearch.processor.factory.ExplanationResponseProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.NormalizationProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.RRFProcessorFactory;
import org.opensearch.neuralsearch.highlight.batch.processor.SemanticHighlightingFactory;
import org.opensearch.neuralsearch.highlight.SemanticHighlightingConstants;
import org.opensearch.neuralsearch.processor.factory.TextChunkingProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.RerankProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.SparseEncodingProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.TextEmbeddingProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.TextImageEmbeddingProcessorFactory;
import org.opensearch.neuralsearch.processor.normalization.ScoreNormalizationFactory;
import org.opensearch.neuralsearch.processor.normalization.ScoreNormalizer;
import org.opensearch.neuralsearch.processor.rerank.RerankProcessor;
import org.opensearch.neuralsearch.query.ext.RerankSearchExtBuilder;
import org.opensearch.neuralsearch.query.ext.AgentStepsSearchExtBuilder;
import org.opensearch.neuralsearch.query.ext.SemanticHighlighterExtBuilder;
import org.opensearch.neuralsearch.rest.RestNeuralStatsAction;
import org.opensearch.neuralsearch.sparse.algorithm.ClusterTrainingExecutor;
import org.opensearch.neuralsearch.sparse.common.SparseConstants;
import org.opensearch.neuralsearch.sparse.mapper.SparseVectorFieldMapper;
import org.opensearch.neuralsearch.transport.NeuralStatsAction;
import org.opensearch.neuralsearch.transport.NeuralStatsTransportAction;
import org.opensearch.neuralsearch.transport.NeuralSparseClearCacheAction;
import org.opensearch.neuralsearch.transport.NeuralSparseClearCacheTransportAction;
import org.opensearch.neuralsearch.transport.NeuralSparseWarmupAction;
import org.opensearch.neuralsearch.transport.NeuralSparseWarmupTransportAction;

import org.opensearch.neuralsearch.util.NeuralSearchClusterUtil;
import org.opensearch.neuralsearch.util.PipelineServiceUtil;
import org.opensearch.neuralsearch.search.HybridQuerySearchRequestFilter;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.EnginePlugin;
import org.opensearch.plugins.ExtensiblePlugin;
import org.opensearch.plugins.IngestPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.plugins.SearchPipelinePlugin;
import org.opensearch.plugins.SearchPlugin;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.rest.RestController;
import org.opensearch.rest.RestHandler;
import org.opensearch.script.ScriptService;
import org.opensearch.search.fetch.subphase.highlight.Highlighter;
import org.opensearch.search.pipeline.SearchPhaseResultsProcessor;
import org.opensearch.search.rescore.RescorerBuilder;
import org.opensearch.search.pipeline.SearchRequestProcessor;
import org.opensearch.search.pipeline.SearchResponseProcessor;
import org.opensearch.search.pipeline.SystemGeneratedProcessor;
import org.opensearch.threadpool.ExecutorBuilder;
import org.opensearch.threadpool.FixedExecutorBuilder;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.watcher.ResourceWatcherService;

import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_LIMIT;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_NAME;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_OVERHEAD;
import static org.opensearch.neuralsearch.settings.NeuralSearchSettings.SEMANTIC_MODEL_SELECTION_MODEL_ID;

/**
 * Neural Search plugin class
 */
@Log4j2
public class NeuralSearch extends Plugin
    implements
        ActionPlugin,
        MapperPlugin,
        SearchPlugin,
        IngestPlugin,
        ExtensiblePlugin,
        SearchPipelinePlugin,
        EnginePlugin,
        CircuitBreakerPlugin {
    private MLCommonsClientAccessor clientAccessor;
    private NamedXContentRegistry xContentRegistry;
    private NormalizationProcessorWorkflow normalizationProcessorWorkflow;
    private NeuralSearchSettingsAccessor settingsAccessor;
    private PipelineServiceUtil pipelineServiceUtil;
    private InfoStatsManager infoStatsManager;
    private ClusterService clusterService;
    private SemanticMappingTransformer semanticMappingTransformer;
    private SemanticModelResolver modelResolver;
    private final SemanticHighlighter semanticHighlighter;
    private final ScoreNormalizationFactory scoreNormalizationFactory = new ScoreNormalizationFactory();
    private final ScoreCombinationFactory scoreCombinationFactory = new ScoreCombinationFactory();
    public static final String EXPLANATION_RESPONSE_KEY = "explanation_response";
    public static final String NEURAL_BASE_URI = "/_plugins/_neural";

    public NeuralSearch() {
        this.semanticHighlighter = new SemanticHighlighter();
    }

    @Override
    public Collection<Object> createComponents(
        final Client client,
        final ClusterService clusterService,
        final ThreadPool threadPool,
        final ResourceWatcherService resourceWatcherService,
        final ScriptService scriptService,
        final NamedXContentRegistry xContentRegistry,
        final Environment environment,
        final NodeEnvironment nodeEnvironment,
        final NamedWriteableRegistry namedWriteableRegistry,
        final IndexNameExpressionResolver indexNameExpressionResolver,
        final Supplier<RepositoriesService> repositoriesServiceSupplier
    ) {
        this.clusterService = clusterService;
        // Create clientAccessor first as it's needed by other components
        clientAccessor = new MLCommonsClientAccessor(new MachineLearningNodeClient(client));

        NeuralSearchClusterUtil.instance().initialize(clusterService, indexNameExpressionResolver);
        NeuralQueryBuilder.initialize(clientAccessor);
        NeuralSparseQueryBuilder.initialize(clientAccessor);
        HybridQueryExecutor.initialize(threadPool);
        normalizationProcessorWorkflow = new NormalizationProcessorWorkflow(new ScoreNormalizer(), new ScoreCombiner());
        settingsAccessor = new NeuralSearchSettingsAccessor(clusterService, environment.settings());
        pipelineServiceUtil = new PipelineServiceUtil(clusterService);
        infoStatsManager = new InfoStatsManager(NeuralSearchClusterUtil.instance(), settingsAccessor, pipelineServiceUtil);
        EventStatsManager.instance().initialize(settingsAccessor);
        this.xContentRegistry = xContentRegistry;
        ClusterTrainingExecutor.getInstance().initialize(threadPool);

        // Initialize SemanticHighlighterEngine for legacy non-batch highlighting
        QueryTextExtractorRegistry queryTextExtractorRegistry = new QueryTextExtractorRegistry();
        SemanticHighlighterEngine semanticHighlighterEngine = SemanticHighlighterEngine.builder()
            .mlCommonsClient(clientAccessor)
            .queryTextExtractorRegistry(queryTextExtractorRegistry)
            .build();

        // Initialize the semantic highlighter
        this.semanticHighlighter.initialize(semanticHighlighterEngine);

        // Create model resolver for semantic field model_selection support. It resolves the model_id from the
        // plugins.neural_search.model_selection.model_id.* cluster settings.
        SemanticModelSelectionSettingsAccessor modelSelectionSettingsAccessor = new SemanticModelSelectionSettingsAccessor(clusterService);
        modelResolver = new DefaultSemanticModelResolver(modelSelectionSettingsAccessor);
        if (semanticMappingTransformer != null) {
            semanticMappingTransformer.setModelResolver(modelResolver);
        }

        // Create and provide the Hybrid query converter for gRPC transport
        HybridQueryBuilderProtoConverter hybridQueryConverter = new HybridQueryBuilderProtoConverter();

        // initialize SparseSettings
        SparseSettings.state().initialize(clusterService, environment.settings());

        return List.of(clientAccessor, EventStatsManager.instance(), infoStatsManager, hybridQueryConverter);
    }

    @Override
    public List<QuerySpec<?>> getQueries() {
        return Arrays.asList(
            new QuerySpec<>(NeuralQueryBuilder.NAME, NeuralQueryBuilder::new, NeuralQueryBuilder::fromXContent),
            new QuerySpec<>(HybridQueryBuilder.NAME, HybridQueryBuilder::new, HybridQueryBuilder::fromXContent),
            new QuerySpec<>(NeuralSparseQueryBuilder.NAME, NeuralSparseQueryBuilder::new, NeuralSparseQueryBuilder::fromXContent),
            new QuerySpec<>(NeuralKNNQueryBuilder.NAME, NeuralKNNQueryBuilder::new, NeuralKNNQueryBuilder::fromXContent),
            new QuerySpec<>(AgenticSearchQueryBuilder.NAME, AgenticSearchQueryBuilder::new, AgenticSearchQueryBuilder::fromXContent),
            new QuerySpec<>(HybridFusionQueryBuilder.NAME, HybridFusionQueryBuilder::new, HybridFusionQueryBuilder::fromXContent)
        );
    }

    /**
     * The fused-mode rescore guard's wire form, and deliberately ONLY its wire form.
     *
     * <p>{@link FusedWindowGuardRescorerBuilder} wraps the request's own rescorer chain so that a rescore cannot change
     * which documents a fused hybrid is allowed to return. The coordinator installs it during the fused rewrite, so the
     * shard has to be able to deserialize it — but no user should be able to write it. Registering it here, as a named
     * writeable under the {@link RescorerBuilder} category, gives the shard exactly that and nothing more.
     *
     * <p>The alternative, {@code SearchPlugin#getRescorers()}, would also add a {@code NamedXContentRegistry} entry in
     * the same call, and that entry is what makes a rescorer name parseable from a request body — turning an internal
     * wrapper into public request syntax the plugin would then have to support.
     */
    @Override
    public List<NamedWriteableRegistry.Entry> getNamedWriteables() {
        return List.of(
            new NamedWriteableRegistry.Entry(
                RescorerBuilder.class,
                FusedWindowGuardRescorerBuilder.NAME,
                FusedWindowGuardRescorerBuilder::new
            )
        );
    }

    @Override
    public List<RestHandler> getRestHandlers(
        Settings settings,
        RestController restController,
        ClusterSettings clusterSettings,
        IndexScopedSettings indexScopedSettings,
        SettingsFilter settingsFilter,
        IndexNameExpressionResolver indexNameExpressionResolver,
        Supplier<DiscoveryNodes> nodesInCluster
    ) {
        RestNeuralStatsAction restNeuralStatsAction = new RestNeuralStatsAction(settingsAccessor, NeuralSearchClusterUtil.instance());
        RestNeuralSparseWarmupHandler restNeuralSparseWarmupCacheHandler = new RestNeuralSparseWarmupHandler(
            NeuralSearchClusterUtil.instance().getClusterService(),
            indexNameExpressionResolver
        );
        RestNeuralSparseClearCacheHandler restNeuralSparseClearCacheHandler = new RestNeuralSparseClearCacheHandler(
            NeuralSearchClusterUtil.instance().getClusterService(),
            indexNameExpressionResolver
        );
        return ImmutableList.of(restNeuralStatsAction, restNeuralSparseWarmupCacheHandler, restNeuralSparseClearCacheHandler);
    }

    @Override
    public List<ActionHandler<? extends ActionRequest, ? extends ActionResponse>> getActions() {
        return Arrays.asList(
            new ActionHandler<>(NeuralStatsAction.INSTANCE, NeuralStatsTransportAction.class),
            new ActionHandler<>(NeuralSparseWarmupAction.INSTANCE, NeuralSparseWarmupTransportAction.class),
            new ActionHandler<>(NeuralSparseClearCacheAction.INSTANCE, NeuralSparseClearCacheTransportAction.class)
        );
    }

    @Override
    public List<ExecutorBuilder<?>> getExecutorBuilders(Settings settings) {
        return List.of(
            HybridQueryExecutor.getExecutorBuilder(settings),
            new FixedExecutorBuilder(
                settings,
                SparseConstants.THREAD_POOL_NAME,
                SparseSettings.DEFAULT_INDEX_THREAD_QTY,
                -1,
                SparseConstants.THREAD_POOL_NAME,
                false
            )
        );
    }

    @Override
    public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
        // clientAccessor is already initialized in createComponents
        if (Objects.isNull(clientAccessor)) {
            // Fallback initialization if createComponents wasn't called (e.g., in some test scenarios)
            clientAccessor = new MLCommonsClientAccessor(new MachineLearningNodeClient(parameters.client));
        }
        return Map.of(
            TextEmbeddingProcessor.TYPE,
            new TextEmbeddingProcessorFactory(
                parameters.client,
                clientAccessor,
                parameters.env,
                parameters.ingestService.getClusterService()
            ),
            SparseEncodingProcessor.TYPE,
            new SparseEncodingProcessorFactory(
                parameters.client,
                clientAccessor,
                parameters.env,
                parameters.ingestService.getClusterService()
            ),
            TextImageEmbeddingProcessor.TYPE,
            new TextImageEmbeddingProcessorFactory(
                parameters.client,
                clientAccessor,
                parameters.env,
                parameters.ingestService.getClusterService()
            ),
            TextChunkingProcessor.TYPE,
            new TextChunkingProcessorFactory(parameters.env, parameters.ingestService.getClusterService(), parameters.analysisRegistry)
        );
    }

    @Override
    public Optional<QueryPhaseSearcher> getQueryPhaseSearcher() {
        return Optional.of(new HybridQueryPhaseSearcher());
    }

    @Override
    public Map<String, org.opensearch.search.pipeline.Processor.Factory<SearchPhaseResultsProcessor>> getSearchPhaseResultsProcessors(
        Parameters parameters
    ) {
        return Map.of(
            NormalizationProcessor.TYPE,
            new NormalizationProcessorFactory(normalizationProcessorWorkflow, scoreNormalizationFactory, scoreCombinationFactory),
            RRFProcessor.TYPE,
            new RRFProcessorFactory(normalizationProcessorWorkflow, scoreNormalizationFactory, scoreCombinationFactory)
        );
    }

    @Override
    public List<Setting<?>> getSettings() {
        // The sparse settings are contributed by SparseSettings.state() below rather
        // than listed here, so the set can depend on whether the native engine is
        // available. SEMANTIC_MODEL_SELECTION_MODEL_ID is unrelated and stays static.
        List<Setting<?>> settings = new ArrayList<>();
        settings.addAll(
            Arrays.asList(
                RERANKER_MAX_DOC_FIELDS,
                NEURAL_STATS_ENABLED,
                SEMANTIC_INGEST_BATCH_SIZE,
                HYBRID_COLLAPSE_DOCS_PER_GROUP_PER_SUBQUERY,
                HYBRID_COLLAPSE_DISTINCT_GROUPS_ENABLED,
                NEURAL_CIRCUIT_BREAKER_LIMIT,
                NEURAL_CIRCUIT_BREAKER_OVERHEAD,
                SEMANTIC_MODEL_SELECTION_MODEL_ID,
                MAX_FUSION_LEG_SEARCHES,
                HYBRID_FUSION_ENABLED,
                HYBRID_FUSION_FAST_PATH_FETCH_BUDGET
            )
        );
        settings.addAll(SparseSettings.state().getSettings());
        return Collections.unmodifiableList(settings);
    }

    @Override
    public Settings additionalSettings() {
        // System processor for batch semantic highlighting is not enabled by default
        // Users must explicitly enable it in opensearch.yml:
        // search.pipeline.enabled_system_generated_factories:
        // ["org.opensearch.neuralsearch.highlight.SemanticHighlightingProcessorFactory"]
        return Settings.EMPTY;
    }

    @Override
    public Map<String, org.opensearch.search.pipeline.Processor.Factory<SearchRequestProcessor>> getRequestProcessors(
        Parameters parameters
    ) {
        return Map.of(
            NeuralQueryEnricherProcessor.TYPE,
            new NeuralQueryEnricherProcessor.Factory(),
            NeuralSparseTwoPhaseProcessor.TYPE,
            new NeuralSparseTwoPhaseProcessor.Factory(),
            AgenticQueryTranslatorProcessor.TYPE,
            new AgenticQueryTranslatorProcessor.Factory(clientAccessor, xContentRegistry, settingsAccessor)
        );
    }

    @Override
    public Map<String, org.opensearch.search.pipeline.Processor.Factory<SearchResponseProcessor>> getResponseProcessors(
        Parameters parameters
    ) {
        return Map.of(
            RerankProcessor.TYPE,
            new RerankProcessorFactory(clientAccessor, parameters.searchPipelineService.getClusterService()),
            ExplanationResponseProcessor.TYPE,
            new ExplanationResponseProcessorFactory(),
            AgenticContextResponseProcessor.TYPE,
            new AgenticContextResponseProcessor.Factory()
        );
    }

    @Override
    public Map<String, SystemGeneratedProcessor.SystemGeneratedFactory<SearchResponseProcessor>> getSystemGeneratedResponseProcessors(
        Parameters parameters
    ) {
        NeuralSearchClusterUtil.instance().setSearchPipelineService(parameters.searchPipelineService);

        // System-generated semantic highlighting processor that automatically applies when semantic highlighting is detected
        return Map.of(SemanticHighlightingConstants.SYSTEM_FACTORY_TYPE, new SemanticHighlightingFactory(clientAccessor));
    }

    @Override
    public List<SearchPlugin.SearchExtSpec<?>> getSearchExts() {
        return List.of(
            new SearchExtSpec<>(
                RerankSearchExtBuilder.PARAM_FIELD_NAME,
                in -> new RerankSearchExtBuilder(in),
                parser -> RerankSearchExtBuilder.parse(parser)
            ),
            new SearchExtSpec<>(AgentStepsSearchExtBuilder.AGENT_STEPS_FIELD_NAME, in -> new AgentStepsSearchExtBuilder(in), parser -> {
                throw new UnsupportedOperationException("AgentStepsSearchExtBuilder should not be parsed from request");
            }),
            new SearchExtSpec<>(
                SemanticHighlighterExtBuilder.NAME,
                in -> new SemanticHighlighterExtBuilder(in),
                parser -> SemanticHighlighterExtBuilder.parse(parser)
            )
        );
    }

    @Override
    public Optional<CodecServiceFactory> getCustomCodecServiceFactory(IndexSettings indexSettings) {
        if (indexSettings.getValue(SparseSettings.IS_SPARSE_INDEX_SETTING)) {
            return Optional.of(SparseCodecService::new);
        }
        return Optional.empty();
    }

    /**
     * Register hybrid semantic highlighter that supports both batch and non-batch modes
     * - Batch mode: Requires system processor to be explicitly enabled
     * - Non-batch mode: Uses legacy highlighting for backward compatibility
     */
    @Override
    public Map<String, Highlighter> getHighlighters() {
        return Collections.singletonMap(HIGHLIGHTER_TYPE, semanticHighlighter);
    }

    @Override
    public Map<String, Mapper.TypeParser> getMappers() {
        return Map.of(
            SemanticFieldMapper.CONTENT_TYPE,
            new SemanticFieldMapper.TypeParser(),
            SparseVectorFieldMapper.CONTENT_TYPE,
            new SparseVectorFieldMapper.SparseTypeParser()
        );
    }

    @Override
    public List<MappingTransformer> getMappingTransformers() {
        semanticMappingTransformer = new SemanticMappingTransformer(clientAccessor, xContentRegistry);
        if (modelResolver != null) {
            semanticMappingTransformer.setModelResolver(modelResolver);
        }
        return List.of(semanticMappingTransformer);
    }

    @Override
    public Map<String, Processor.Factory> getSystemIngestProcessors(Processor.Parameters parameters) {
        return Map.of(
            SemanticFieldProcessorFactory.PROCESSOR_FACTORY_TYPE,
            new SemanticFieldProcessorFactory(
                clientAccessor,
                parameters.env,
                parameters.ingestService.getClusterService(),
                parameters.analysisRegistry,
                parameters.client
            )
        );
    }

    public void onIndexModule(IndexModule indexModule) {
        indexModule.addSearchOperationListener(new HybridQueryFetchWindowListener());
        if (SparseSettings.IS_SPARSE_INDEX_SETTING.get(indexModule.getSettings())) {
            indexModule.addIndexEventListener(new SparseIndexEventListener());
        }
    }

    @Override
    public BreakerSettings getCircuitBreaker(Settings settings) {
        return new BreakerSettings(
            NEURAL_CIRCUIT_BREAKER_NAME,
            NEURAL_CIRCUIT_BREAKER_LIMIT.get(settings).getBytes(),
            NEURAL_CIRCUIT_BREAKER_OVERHEAD.get(settings),
            CircuitBreaker.Type.MEMORY,
            CircuitBreaker.Durability.PERMANENT
        );
    }

    @Override
    public void setCircuitBreaker(CircuitBreaker circuitBreaker) {
        CircuitBreakerManager.setCircuitBreaker(circuitBreaker);
        MemoryUsageManager.getInstance().setLimitAndOverhead(new ByteSizeValue(circuitBreaker.getLimit()), circuitBreaker.getOverhead());
    }

    @Override
    public List<QueryCollectorContextSpecFactory> getCollectorContextSpecFactories() {
        return List.of(new HybridQueryCollectorContextSpecFactory());
    }

    /**
     * Register action filters to intercept search requests.
     */
    @Override
    public List<ActionFilter> getActionFilters() {
        return List.of(new HybridQuerySearchRequestFilter());
    }
}
