/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.plugin;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.OpenSearchExecutors;
import org.opensearch.common.util.concurrent.OpenSearchThreadPoolExecutor;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.env.Environment;
import org.opensearch.index.mapper.Mapper;
import org.opensearch.index.mapper.MappingTransformer;
import org.opensearch.indices.IndicesService;
import org.opensearch.indices.breaker.BreakerSettings;
import org.opensearch.ingest.IngestService;
import org.opensearch.ingest.Processor;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.neuralsearch.mapper.SemanticFieldMapper;
import org.opensearch.neuralsearch.mappingtransformer.SemanticMappingTransformer;
import org.opensearch.neuralsearch.search.HybridQuerySearchRequestFilter;
import org.opensearch.neuralsearch.search.query.HybridQueryFetchWindowListener;
import org.opensearch.neuralsearch.processor.NeuralQueryEnricherProcessor;
import org.opensearch.neuralsearch.processor.NeuralSparseTwoPhaseProcessor;
import org.opensearch.neuralsearch.processor.NormalizationProcessor;
import org.opensearch.neuralsearch.processor.RRFProcessor;
import org.opensearch.neuralsearch.processor.AgenticContextResponseProcessor;
import org.opensearch.neuralsearch.processor.SparseEncodingProcessor;
import org.opensearch.neuralsearch.processor.TextEmbeddingProcessor;
import org.opensearch.neuralsearch.processor.AgenticQueryTranslatorProcessor;
import org.opensearch.neuralsearch.processor.factory.NormalizationProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.RRFProcessorFactory;
import org.opensearch.neuralsearch.processor.factory.SemanticFieldProcessorFactory;
import org.opensearch.neuralsearch.processor.rerank.RerankProcessor;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.neuralsearch.query.FusedWindowGuardRescorerBuilder;
import org.opensearch.search.rescore.RescorerBuilder;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
import org.opensearch.neuralsearch.query.NeuralQueryBuilder;
import org.opensearch.neuralsearch.query.NeuralSparseQueryBuilder;
import org.opensearch.neuralsearch.query.OpenSearchQueryTestCase;
import org.opensearch.neuralsearch.settings.NeuralSearchSettings;
import org.opensearch.neuralsearch.sparse.algorithm.ClusterTrainingExecutor;
import org.opensearch.neuralsearch.sparse.cache.CircuitBreakerManager;
import org.opensearch.neuralsearch.sparse.common.SparseConstants;
import org.opensearch.neuralsearch.sparse.mapper.SparseVectorFieldMapper;
import org.opensearch.neuralsearch.sparse.SparseIndexEventListener;
import org.opensearch.neuralsearch.sparse.SparseSettings;
import org.opensearch.index.IndexModule;
import org.opensearch.index.shard.IndexEventListener;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.codec.CodecServiceFactory;
import java.util.Optional;
import org.opensearch.plugins.SearchPipelinePlugin;
import org.opensearch.plugins.SearchPlugin;
import org.opensearch.plugins.SearchPlugin.SearchExtSpec;
import org.opensearch.search.pipeline.Processor.Factory;
import org.opensearch.search.pipeline.SearchPhaseResultsProcessor;
import org.opensearch.search.pipeline.SearchPipelineService;
import org.opensearch.search.pipeline.SearchRequestProcessor;
import org.opensearch.search.pipeline.SearchResponseProcessor;
import org.opensearch.threadpool.ExecutorBuilder;
import org.opensearch.threadpool.FixedExecutorBuilder;
import org.opensearch.threadpool.ThreadPool;

public class NeuralSearchTests extends OpenSearchQueryTestCase {

    private static final int NEW_THREAD_COUNT = Math.max(OpenSearchExecutors.allocatedProcessors(Settings.EMPTY) / 2, 1);
    private static final int CURRENT_THREAD_COUNT = 6;
    private static final int EXPECTED_EXECUTOR_BUILDERS_COUNT = 2;

    private NeuralSearch plugin;

    @Mock
    private SearchPipelineService searchPipelineService;
    private SearchPipelinePlugin.Parameters searchParameters;
    @Mock
    private IngestService ingestService;
    private Processor.Parameters ingestParameters;
    @Mock
    private ClusterService clusterService;
    @Mock
    private ThreadPool threadPool;
    @Mock
    private Environment environment;

    @Before
    public void setup() {
        MockitoAnnotations.openMocks(this);

        plugin = new NeuralSearch();

        when(searchPipelineService.getClusterService()).thenReturn(clusterService);
        searchParameters = new SearchPipelinePlugin.Parameters(null, null, null, null, null, null, searchPipelineService, null, null, null);
        ingestParameters = new Processor.Parameters(null, null, null, null, null, null, ingestService, null, null, null);
        when(threadPool.executor(anyString())).thenReturn(OpenSearchExecutors.newDirectExecutorService());
    }

    public void testCreateComponents() {
        // clientAccessor can not be null, and this is the only way to access it from this test
        plugin.getProcessors(ingestParameters);

        Settings settings = Settings.builder().build();
        Environment environment = mock(Environment.class);
        when(environment.settings()).thenReturn(settings);

        // Mock ClusterSettings
        ClusterSettings clusterSettings = new ClusterSettings(
            settings,
            Set.of(
                NeuralSearchSettings.NEURAL_STATS_ENABLED,
                NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_LIMIT,
                NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_OVERHEAD,
                SparseSettings.SPARSE_ALGO_PARAM_INDEX_THREAD_QTY_SETTING,
                NeuralSearchSettings.HYBRID_FUSION_ENABLED
            )
        );
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        // SparseSettings reads the initial thread qty straight off the cluster service
        when(clusterService.getSettings()).thenReturn(settings);

        Collection<Object> components = plugin.createComponents(
            null,
            clusterService,
            threadPool,
            null,
            null,
            null,
            environment,
            null,
            null,
            null,
            null
        );

        assertEquals(4, components.size());
    }

    /**
     * The fused rescore guard is registered as a named WRITEABLE and deliberately NOT as a rescorer spec: a
     * {@code getRescorers()} registration would also add an XContent entry, which is what makes a rescorer name
     * parseable from a request body — turning an internal wrapper into public request syntax. The shard needs the
     * writeable to deserialize the builder the coordinator installs; nothing needs the parser.
     */
    public void testNamedWriteables_registerTheFusedRescoreGuardWithoutMakingItRequestSyntax() {
        List<NamedWriteableRegistry.Entry> entries = plugin.getNamedWriteables();

        assertNotNull(entries);
        assertTrue(
            "the guard's wire form must be registered under the RescorerBuilder category",
            entries.stream()
                .anyMatch(
                    entry -> RescorerBuilder.class.equals(entry.categoryClass) && FusedWindowGuardRescorerBuilder.NAME.equals(entry.name)
                )
        );
        assertTrue(
            "the guard must not be registered as a rescorer spec, which would make its name user-typeable",
            plugin.getRescorers().stream().noneMatch(spec -> FusedWindowGuardRescorerBuilder.NAME.equals(spec.getName().getPreferredName()))
        );
        // Route-agnostic, because the assertion above can only ever pass: the plugin does not override getRescorers(), so
        // it walks an empty list. What actually has to hold is that NO registration route contributes an XContent entry for
        // the name — getRescorers() is one route, Plugin#getNamedXContent() is another into the very same registry that
        // parses search bodies.
        assertTrue(
            "no registration route may make the guard's name parseable from a request body",
            plugin.getNamedXContent()
                .stream()
                .noneMatch(entry -> FusedWindowGuardRescorerBuilder.NAME.equals(entry.name.getPreferredName()))
        );
    }

    public void testQuerySpecs() {
        List<SearchPlugin.QuerySpec<?>> querySpecs = plugin.getQueries();

        assertNotNull(querySpecs);
        assertFalse(querySpecs.isEmpty());
        assertTrue(querySpecs.stream().anyMatch(spec -> NeuralQueryBuilder.NAME.equals(spec.getName().getPreferredName())));
        assertTrue(querySpecs.stream().anyMatch(spec -> HybridQueryBuilder.NAME.equals(spec.getName().getPreferredName())));
        assertTrue(querySpecs.stream().anyMatch(spec -> NeuralSparseQueryBuilder.NAME.equals(spec.getName().getPreferredName())));
    }

    public void testProcessors() {
        Settings settings = Settings.builder().build();
        Environment environment = mock(Environment.class);
        when(environment.settings()).thenReturn(settings);
        Processor.Parameters processorParams = new Processor.Parameters(
            environment,
            null,
            null,
            null,
            null,
            null,
            mock(IngestService.class),
            null,
            null,
            mock(IndicesService.class)
        );
        Map<String, Processor.Factory> processors = plugin.getProcessors(processorParams);
        assertNotNull(processors);
        assertNotNull(processors.get(TextEmbeddingProcessor.TYPE));
        assertNotNull(processors.get(SparseEncodingProcessor.TYPE));
    }

    public void testSearchPhaseResultsProcessors() {
        Map<String, org.opensearch.search.pipeline.Processor.Factory<SearchPhaseResultsProcessor>> searchPhaseResultsProcessors = plugin
            .getSearchPhaseResultsProcessors(searchParameters);
        assertNotNull(searchPhaseResultsProcessors);
        assertEquals(2, searchPhaseResultsProcessors.size());
        // assert normalization processor conditions
        assertTrue(searchPhaseResultsProcessors.containsKey("normalization-processor"));
        org.opensearch.search.pipeline.Processor.Factory<SearchPhaseResultsProcessor> scoringProcessor = searchPhaseResultsProcessors.get(
            NormalizationProcessor.TYPE
        );
        assertTrue(scoringProcessor instanceof NormalizationProcessorFactory);
        // assert rrf processor conditions
        assertTrue(searchPhaseResultsProcessors.containsKey("score-ranker-processor"));
        org.opensearch.search.pipeline.Processor.Factory<SearchPhaseResultsProcessor> rankingProcessor = searchPhaseResultsProcessors.get(
            RRFProcessor.TYPE
        );
        assertTrue(rankingProcessor instanceof RRFProcessorFactory);
    }

    public void testGetSettings() {
        List<Setting<?>> settings = plugin.getSettings();
        // 8 static settings, 4 contributed by SparseSettings.state(), 3 fused-mode settings.
        assertEquals(15, settings.size());
        // getSettings() folds in SparseSettings.state().getSettings() rather than
        // listing the sparse settings inline, so assert they actually arrive --
        // a bare count passes even if that call is dropped, as long as something
        // else was added in the same change.
        assertTrue(settings.containsAll(SparseSettings.state().getSettings()));
        assertTrue(settings.contains(NeuralSearchSettings.HYBRID_COLLAPSE_DISTINCT_GROUPS_ENABLED));
        // A setting the plugin defines but never registers here cannot be set on a cluster at all, dynamically or in
        // opensearch.yml — the fused fan-out budget would silently stay at its default, and fused mode's kill switch
        // could never be turned off.
        assertTrue(settings.contains(NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES));
        assertTrue(settings.contains(NeuralSearchSettings.HYBRID_FUSION_ENABLED));
    }

    public void testRequestProcessors() {
        Map<String, org.opensearch.search.pipeline.Processor.Factory<SearchRequestProcessor>> processors = plugin.getRequestProcessors(
            searchParameters
        );
        assertNotNull(processors);
        assertNotNull(processors.get(NeuralQueryEnricherProcessor.TYPE));
        assertNotNull(processors.get(NeuralSparseTwoPhaseProcessor.TYPE));
        assertNotNull(processors.get(AgenticQueryTranslatorProcessor.TYPE));
    }

    public void testResponseProcessors() {
        Map<String, Factory<SearchResponseProcessor>> processors = plugin.getResponseProcessors(searchParameters);
        assertNotNull(processors);
        assertNotNull(processors.get(RerankProcessor.TYPE));
        assertNotNull(processors.get(AgenticContextResponseProcessor.TYPE));
    }

    public void testSearchExts() {
        List<SearchExtSpec<?>> searchExts = plugin.getSearchExts();

        assertEquals(3, searchExts.size());

        // Confirm semantic_highlighting_batch is registered with a working reader.
        // Iterate readers; round-trip a builder; the matching reader instantiates the right type.
        boolean found = false;
        for (SearchExtSpec<?> spec : searchExts) {
            try {
                org.opensearch.common.io.stream.BytesStreamOutput out = new org.opensearch.common.io.stream.BytesStreamOutput();
                new org.opensearch.neuralsearch.query.ext.SemanticHighlighterExtBuilder(true).writeTo(out);
                org.opensearch.core.common.io.stream.StreamInput in = out.bytes().streamInput();
                org.opensearch.search.SearchExtBuilder rebuilt = spec.getReader().read(in);
                if (rebuilt instanceof org.opensearch.neuralsearch.query.ext.SemanticHighlighterExtBuilder) {
                    assertTrue(((org.opensearch.neuralsearch.query.ext.SemanticHighlighterExtBuilder) rebuilt).isEnabled());
                    found = true;
                    break;
                }
            } catch (Exception ignored) {
                // wrong reader for this stream, move on
            }
        }
        assertTrue("semantic_highlighting_batch ext not registered with a working reader", found);
    }

    public void testExecutionBuilders() {
        Settings settings = Settings.builder().build();
        Environment environment = mock(Environment.class);
        when(environment.settings()).thenReturn(settings);
        final List<ExecutorBuilder<?>> executorBuilders = plugin.getExecutorBuilders(settings);

        assertNotNull(executorBuilders);
        assertFalse(executorBuilders.isEmpty());
        assertEquals("Unexpected number of executor builders are registered", 2, executorBuilders.size());
        assertTrue(executorBuilders.get(0) instanceof FixedExecutorBuilder);
    }

    public void testGetMappers_shouldReturnMappers() {
        final Map<String, Mapper.TypeParser> typeParserMap = plugin.getMappers();
        assertEquals(2, typeParserMap.size());
        assertTrue(typeParserMap.get(SparseVectorFieldMapper.CONTENT_TYPE) instanceof SparseVectorFieldMapper.SparseTypeParser);
        assertTrue(typeParserMap.get(SemanticFieldMapper.CONTENT_TYPE) instanceof SemanticFieldMapper.TypeParser);
    }

    public void testGetMappingTransformers_shouldReturnTransformers() {
        final List<MappingTransformer> mappingTransformers = plugin.getMappingTransformers();
        assertEquals(1, mappingTransformers.size());
        assertTrue(mappingTransformers.getFirst() instanceof SemanticMappingTransformer);
    }

    public void testGetSystemIngestProcessors() {
        Map<String, Processor.Factory> systemIngestProcessors;
        systemIngestProcessors = plugin.getSystemIngestProcessors(ingestParameters);
        assertEquals(1, systemIngestProcessors.size());
        assertTrue(
            systemIngestProcessors.get(SemanticFieldProcessorFactory.PROCESSOR_FACTORY_TYPE) instanceof SemanticFieldProcessorFactory
        );
    }

    public void testGetCircuitBreaker() {
        Settings defaultSettings = Settings.EMPTY;

        BreakerSettings breakerSettings = plugin.getCircuitBreaker(defaultSettings);

        assertEquals(NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_NAME, breakerSettings.getName());
        assertEquals(NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_LIMIT.get(defaultSettings).getBytes(), breakerSettings.getLimit());
        assertEquals(NeuralSearchSettings.NEURAL_CIRCUIT_BREAKER_OVERHEAD.get(defaultSettings), breakerSettings.getOverhead(), 0.0);
        assertEquals(CircuitBreaker.Type.MEMORY, breakerSettings.getType());
        assertEquals(CircuitBreaker.Durability.PERMANENT, breakerSettings.getDurability());
    }

    public void testSetCircuitBreaker() {
        CircuitBreaker circuitBreaker = mock(CircuitBreaker.class);
        Mockito.when(circuitBreaker.addEstimateBytesAndMaybeBreak(anyLong(), anyString()))
            .thenThrow(new CircuitBreakingException("Memory limit exceeded", CircuitBreaker.Durability.PERMANENT));

        plugin.setCircuitBreaker(circuitBreaker);

        assertFalse(CircuitBreakerManager.addMemoryUsage(2048L, "test_memory"));
    }

    public void testUpdateThreadPoolSize() {
        ThreadPool mockThreadPool = mock(ThreadPool.class);
        OpenSearchThreadPoolExecutor mockExecutor = mock(OpenSearchThreadPoolExecutor.class);

        when(mockThreadPool.executor(SparseConstants.THREAD_POOL_NAME)).thenReturn(mockExecutor);
        when(mockExecutor.getCorePoolSize()).thenReturn(CURRENT_THREAD_COUNT);
        when(mockExecutor.getMaximumPoolSize()).thenReturn(CURRENT_THREAD_COUNT);

        ClusterTrainingExecutor.getInstance().initialize(mockThreadPool);
        ClusterTrainingExecutor.updateThreadPoolSize(OpenSearchExecutors.allocatedProcessors(Settings.EMPTY), NEW_THREAD_COUNT);

        ArgumentCaptor<Settings> settingsCaptor = ArgumentCaptor.forClass(Settings.class);
        Mockito.verify(mockThreadPool).setThreadPool(settingsCaptor.capture());

        Settings capturedSettings = settingsCaptor.getValue();
        assertEquals(String.valueOf(NEW_THREAD_COUNT), capturedSettings.get(SparseConstants.THREAD_POOL_NAME + ".size"));
    }

    public void testThreadPoolSettingRegistration() {
        List<Setting<?>> settings = plugin.getSettings();

        assertTrue(
            "SPARSE_ALGO_PARAM_INDEX_THREAD_QTY_SETTING should be registered",
            settings.contains(SparseSettings.SPARSE_ALGO_PARAM_INDEX_THREAD_QTY_SETTING)
        );

        Setting<Integer> threadQtySetting = SparseSettings.SPARSE_ALGO_PARAM_INDEX_THREAD_QTY_SETTING;
        assertEquals(SparseSettings.SPARSE_ALGO_PARAM_INDEX_THREAD_QTY, threadQtySetting.getKey());
        assertTrue("Setting should be dynamic", threadQtySetting.isDynamic());
        assertTrue("Setting should be node scope", threadQtySetting.hasNodeScope());

        // The default should be 1
        int defaultValue = (int) threadQtySetting.getDefault(Settings.EMPTY);
        assertEquals("Default value should be 1", 1, defaultValue);
    }

    public void testGetExecutorBuildersWithCustomThreadQty() {
        Settings customSettings = Settings.builder().put(SparseSettings.SPARSE_ALGO_PARAM_INDEX_THREAD_QTY, NEW_THREAD_COUNT).build();

        List<ExecutorBuilder<?>> executorBuilders = plugin.getExecutorBuilders(customSettings);

        assertNotNull(executorBuilders);
        assertEquals(EXPECTED_EXECUTOR_BUILDERS_COUNT, executorBuilders.size());

        ExecutorBuilder<?> clusterTrainingBuilder = executorBuilders.get(1);
        assertTrue("Should be FixedExecutorBuilder", clusterTrainingBuilder instanceof FixedExecutorBuilder);

        Settings defaultSettings = Settings.builder().build();
        List<ExecutorBuilder<?>> defaultBuilders = plugin.getExecutorBuilders(defaultSettings);
        assertEquals(EXPECTED_EXECUTOR_BUILDERS_COUNT, defaultBuilders.size());
        assertTrue(defaultBuilders.get(1) instanceof FixedExecutorBuilder);
    }

    public void testOnIndexModuleWithSparseIndexSettings() {
        IndexModule indexModule = mock(IndexModule.class);
        Settings sparseIndexSettings = Settings.builder().put(SparseSettings.SPARSE_INDEX, true).build();
        when(indexModule.getSettings()).thenReturn(sparseIndexSettings);

        plugin.onIndexModule(indexModule);

        Mockito.verify(indexModule).addIndexEventListener(Mockito.any(SparseIndexEventListener.class));
    }

    public void testOnIndexModuleWithNonSparseIndexSettings() {
        IndexModule indexModule = mock(IndexModule.class);
        Settings nonSparseIndexSettings = Settings.builder().put(SparseSettings.SPARSE_INDEX, false).build();
        when(indexModule.getSettings()).thenReturn(nonSparseIndexSettings);

        plugin.onIndexModule(indexModule);

        Mockito.verify(indexModule, Mockito.never()).addIndexEventListener(Mockito.any(IndexEventListener.class));
    }

    public void testOnIndexModule_thenHybridQueryFetchWindowListenerRegistered() {
        IndexModule indexModule = mock(IndexModule.class);
        when(indexModule.getSettings()).thenReturn(Settings.EMPTY);

        plugin.onIndexModule(indexModule);

        Mockito.verify(indexModule).addSearchOperationListener(Mockito.any(HybridQueryFetchWindowListener.class));
    }

    public void testGetCustomCodecServiceFactory_withSparseIndex_returnsCodecFactory() {
        IndexSettings indexSettings = mock(IndexSettings.class);
        when(indexSettings.getValue(SparseSettings.IS_SPARSE_INDEX_SETTING)).thenReturn(true);

        Optional<CodecServiceFactory> result = plugin.getCustomCodecServiceFactory(indexSettings);

        assertTrue(result.isPresent());
    }

    public void testGetCustomCodecServiceFactory_withNonSparseIndex_returnsEmpty() {
        IndexSettings indexSettings = mock(IndexSettings.class);
        when(indexSettings.getValue(SparseSettings.IS_SPARSE_INDEX_SETTING)).thenReturn(false);

        Optional<CodecServiceFactory> result = plugin.getCustomCodecServiceFactory(indexSettings);

        assertFalse(result.isPresent());
    }

    public void testGetActionFilters_shouldReturnHybridQuerySearchRequestFilter() {
        List<ActionFilter> actionFilters = plugin.getActionFilters();

        assertNotNull(actionFilters);
        assertEquals(1, actionFilters.size());
        assertTrue(actionFilters.get(0) instanceof HybridQuerySearchRequestFilter);
    }
}
