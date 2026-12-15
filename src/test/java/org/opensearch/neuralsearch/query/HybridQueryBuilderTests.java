/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import static org.opensearch.neuralsearch.common.MinClusterVersionUtil.MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.core.xcontent.ToXContent.EMPTY_PARAMS;
import static org.opensearch.index.query.AbstractQueryBuilder.BOOST_FIELD;
import static org.opensearch.index.query.AbstractQueryBuilder.DEFAULT_BOOST;
import static org.opensearch.index.remote.RemoteStoreEnums.PathType.HASHED_PREFIX;
import static org.opensearch.knn.index.query.KNNQueryBuilder.FILTER_FIELD;
import static org.opensearch.neuralsearch.util.NeuralSearchClusterTestUtils.setUpClusterService;
import static org.opensearch.neuralsearch.util.TestUtils.xContentBuilderToMap;
import static org.opensearch.neuralsearch.query.NeuralQueryBuilder.K_FIELD;
import static org.opensearch.neuralsearch.query.NeuralQueryBuilder.MODEL_ID_FIELD;
import static org.opensearch.neuralsearch.query.NeuralQueryBuilder.QUERY_TEXT_FIELD;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ArrayList;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.join.ScoreMode;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.opensearch.Version;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.UUIDs;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.neuralsearch.util.NeuralSearchClusterUtil;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.ParseField;
import org.opensearch.core.common.ParsingException;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.FilterStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableAwareStreamInput;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.mapper.TextFieldMapper;
import org.opensearch.index.query.InnerHitBuilder;
import org.opensearch.index.query.InnerHitContextBuilder;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.AbstractQueryBuilder;
import org.opensearch.index.query.MatchQueryBuilder;
import org.opensearch.index.query.NestedQueryBuilder;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryCoordinatorContext;
import org.opensearch.index.query.QueryRewriteContext;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.index.query.TemplateQueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.WrapperQueryBuilder;
import org.opensearch.index.remote.RemoteStoreEnums;
import org.opensearch.knn.index.KNNSettings;
import org.opensearch.knn.index.SpaceType;
import org.opensearch.knn.index.VectorDataType;
import org.opensearch.knn.index.engine.KNNEngine;
import org.opensearch.knn.index.engine.KNNMethodContext;
import org.opensearch.knn.index.engine.MethodComponentContext;
import org.opensearch.knn.index.mapper.KNNMappingConfig;
import org.opensearch.knn.index.mapper.KNNVectorFieldType;
import org.opensearch.knn.index.query.KNNQueryBuilder;

import com.carrotsearch.randomizedtesting.RandomizedTest;

import lombok.SneakyThrows;
import org.opensearch.neuralsearch.ml.MLCommonsClientAccessor;
import org.opensearch.neuralsearch.util.TestUtils;
import org.opensearch.neuralsearch.stats.events.EventStatName;

public class HybridQueryBuilderTests extends OpenSearchQueryTestCase {
    static final String VECTOR_FIELD_NAME = "vectorField";
    static final String TEXT_FIELD_NAME = "field";
    static final String QUERY_TEXT = "Hello world!";
    static final String TERM_QUERY_TEXT = "keyword";
    static final String FILTER_TERM_QUERY_TEXT = "filterKeyword";
    static final String MODEL_ID = "mfgfgdsfgfdgsde";
    static final int K = 10;
    static final float BOOST = 1.8f;
    static final Supplier<float[]> TEST_VECTOR_SUPPLIER = () -> new float[4];
    static final QueryBuilder TEST_FILTER = new MatchAllQueryBuilder();
    @Mock
    private ClusterService clusterService;
    private AutoCloseable openMocks;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        openMocks = MockitoAnnotations.openMocks(this);
        // This is required to make sure that before every test we are initializing the KNNSettings. Not doing this
        // leads to failures of unit tests cases when a unit test is run separately. Try running this test:
        // ./gradlew ':test' --tests "org.opensearch.knn.training.TrainingJobTests.testRun_success" and see it fails
        // but if run along with other tests this test passes.
        TestUtils.initializeEventStatsManager();
        initKNNSettings();
        TestUtils.initializeEventStatsManager();
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        openMocks.close();
    }

    @SneakyThrows
    public void testDoToQuery_whenNoSubqueries_thenBuildSuccessfully() {
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        Index dummyIndex = new Index("dummy", "dummy");
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        Query queryNoSubQueries = queryBuilder.doToQuery(mockQueryShardContext);
        assertTrue(queryNoSubQueries instanceof MatchNoDocsQuery);
    }

    @SneakyThrows
    public void testDoToQuery_whenOneSubquery_thenBuildSuccessfully() {
        setUpClusterService(Version.V_3_0_0);
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.paginationDepth(10);
        Index dummyIndex = new Index("dummy", "dummy");
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        KNNVectorFieldType mockKNNVectorField = mock(KNNVectorFieldType.class);
        KNNMappingConfig mockKNNMappingConfig = mock(KNNMappingConfig.class);
        KNNMethodContext knnMethodContext = new KNNMethodContext(KNNEngine.FAISS, SpaceType.L2, MethodComponentContext.EMPTY);
        when(mockKNNVectorField.getKnnMappingConfig()).thenReturn(mockKNNMappingConfig);
        when(mockKNNMappingConfig.getKnnMethodContext()).thenReturn(Optional.of(knnMethodContext));
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        when(mockKNNVectorField.getKnnMappingConfig().getDimension()).thenReturn(4);
        when(mockKNNVectorField.getVectorDataType()).thenReturn(VectorDataType.FLOAT);
        when(mockQueryShardContext.fieldMapper(eq(VECTOR_FIELD_NAME))).thenReturn(mockKNNVectorField);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(3)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        NeuralQueryBuilder neuralQueryBuilder = NeuralQueryBuilder.builder()
            .fieldName(VECTOR_FIELD_NAME)
            .queryText(QUERY_TEXT)
            .modelId(MODEL_ID)
            .k(K)
            .vectorSupplier(TEST_VECTOR_SUPPLIER)
            .build();

        queryBuilder.add(neuralQueryBuilder);
        Query queryOnlyNeural = queryBuilder.doToQuery(mockQueryShardContext);
        assertNotNull(queryOnlyNeural);
        assertTrue(queryOnlyNeural instanceof HybridQuery);
        assertEquals(1, ((HybridQuery) queryOnlyNeural).getSubQueries().size());
        assertTrue(((HybridQuery) queryOnlyNeural).getSubQueries().iterator().next() instanceof NeuralKNNQuery);
        Query knnQuery = ((NeuralKNNQuery) ((HybridQuery) queryOnlyNeural).getSubQueries().iterator().next()).getKnnQuery();
        assertNotNull(knnQuery);
        assertTrue(knnQuery.toString(VECTOR_FIELD_NAME).contains(VECTOR_FIELD_NAME));
    }

    @SneakyThrows
    public void testDoToQuery_whenMultipleSubqueries_thenBuildSuccessfully() {
        setUpClusterService(Version.V_3_0_0);
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.paginationDepth(10);
        Index dummyIndex = new Index("dummy", "dummy");
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        KNNVectorFieldType mockKNNVectorField = mock(KNNVectorFieldType.class);
        KNNMappingConfig mockKNNMappingConfig = mock(KNNMappingConfig.class);
        KNNMethodContext knnMethodContext = new KNNMethodContext(KNNEngine.FAISS, SpaceType.L2, MethodComponentContext.EMPTY);
        when(mockKNNVectorField.getKnnMappingConfig()).thenReturn(mockKNNMappingConfig);
        when(mockKNNMappingConfig.getKnnMethodContext()).thenReturn(Optional.of(knnMethodContext));
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        when(mockKNNVectorField.getKnnMappingConfig().getDimension()).thenReturn(4);
        when(mockKNNVectorField.getVectorDataType()).thenReturn(VectorDataType.FLOAT);
        when(mockQueryShardContext.fieldMapper(eq(VECTOR_FIELD_NAME))).thenReturn(mockKNNVectorField);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(3)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        NeuralQueryBuilder neuralQueryBuilder = NeuralQueryBuilder.builder()
            .fieldName(VECTOR_FIELD_NAME)
            .queryText(QUERY_TEXT)
            .modelId(MODEL_ID)
            .k(K)
            .vectorSupplier(TEST_VECTOR_SUPPLIER)
            .build();

        queryBuilder.add(neuralQueryBuilder);

        TermQueryBuilder termSubQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT);
        queryBuilder.add(termSubQuery);

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        Query queryTwoSubQueries = queryBuilder.doToQuery(mockQueryShardContext);
        assertNotNull(queryTwoSubQueries);
        assertTrue(queryTwoSubQueries instanceof HybridQuery);
        assertEquals(2, ((HybridQuery) queryTwoSubQueries).getSubQueries().size());
        // verify knn vector query
        Iterator<Query> queryIterator = ((HybridQuery) queryTwoSubQueries).getSubQueries().iterator();
        Query firstQuery = queryIterator.next();
        assertTrue(firstQuery instanceof NeuralKNNQuery);
        Query knnQuery = ((NeuralKNNQuery) firstQuery).getKnnQuery();
        assertNotNull(knnQuery);
        assertTrue(knnQuery.toString(VECTOR_FIELD_NAME).contains(VECTOR_FIELD_NAME));
        // verify term query
        Query secondQuery = queryIterator.next();
        assertTrue(secondQuery instanceof TermQuery);
        TermQuery termQuery = (TermQuery) secondQuery;
        assertEquals(TEXT_FIELD_NAME, termQuery.getTerm().field());
        assertEquals(TERM_QUERY_TEXT, termQuery.getTerm().text());
    }

    @SneakyThrows
    public void testDoToQuery_whenPaginationDepthIsGreaterThan10000_thenBuildSuccessfully() {
        setUpClusterService(Version.V_3_0_0);
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.paginationDepth(10001);
        Index dummyIndex = new Index("dummy", "dummy");
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        KNNVectorFieldType mockKNNVectorField = mock(KNNVectorFieldType.class);
        KNNMappingConfig mockKNNMappingConfig = mock(KNNMappingConfig.class);
        KNNMethodContext knnMethodContext = new KNNMethodContext(KNNEngine.FAISS, SpaceType.L2, MethodComponentContext.EMPTY);
        when(mockKNNVectorField.getKnnMappingConfig()).thenReturn(mockKNNMappingConfig);
        when(mockKNNMappingConfig.getKnnMethodContext()).thenReturn(Optional.of(knnMethodContext));
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        when(mockKNNVectorField.getKnnMappingConfig().getDimension()).thenReturn(4);
        when(mockKNNVectorField.getVectorDataType()).thenReturn(VectorDataType.FLOAT);
        when(mockQueryShardContext.fieldMapper(eq(VECTOR_FIELD_NAME))).thenReturn(mockKNNVectorField);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(3)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        NeuralQueryBuilder neuralQueryBuilder = NeuralQueryBuilder.builder()
            .fieldName(VECTOR_FIELD_NAME)
            .queryText(QUERY_TEXT)
            .modelId(MODEL_ID)
            .k(K)
            .vectorSupplier(TEST_VECTOR_SUPPLIER)
            .build();

        queryBuilder.add(neuralQueryBuilder);
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> queryBuilder.doToQuery(mockQueryShardContext)
        );
        assertThat(
            exception.getMessage(),
            containsString("pagination_depth should be less than or equal to index.max_result_window setting")
        );
    }

    @SneakyThrows
    public void testDoToQuery_whenPaginationDepthIsLessThanZero_thenBuildSuccessfully() {
        setUpClusterService(Version.V_3_0_0);
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.paginationDepth(-1);
        Index dummyIndex = new Index("dummy", "dummy");
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        KNNVectorFieldType mockKNNVectorField = mock(KNNVectorFieldType.class);
        KNNMappingConfig mockKNNMappingConfig = mock(KNNMappingConfig.class);
        KNNMethodContext knnMethodContext = new KNNMethodContext(KNNEngine.FAISS, SpaceType.L2, MethodComponentContext.EMPTY);
        when(mockKNNVectorField.getKnnMappingConfig()).thenReturn(mockKNNMappingConfig);
        when(mockKNNMappingConfig.getKnnMethodContext()).thenReturn(Optional.of(knnMethodContext));
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        when(mockKNNVectorField.getKnnMappingConfig().getDimension()).thenReturn(4);
        when(mockKNNVectorField.getVectorDataType()).thenReturn(VectorDataType.FLOAT);
        when(mockQueryShardContext.fieldMapper(eq(VECTOR_FIELD_NAME))).thenReturn(mockKNNVectorField);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(3)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        NeuralQueryBuilder neuralQueryBuilder = NeuralQueryBuilder.builder()
            .fieldName(VECTOR_FIELD_NAME)
            .queryText(QUERY_TEXT)
            .modelId(MODEL_ID)
            .k(K)
            .vectorSupplier(TEST_VECTOR_SUPPLIER)
            .build();

        queryBuilder.add(neuralQueryBuilder);
        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> queryBuilder.doToQuery(mockQueryShardContext)
        );
        assertThat(exception.getMessage(), containsString("pagination_depth should be greater than 0"));
    }

    @SneakyThrows
    public void testDoToQuery_whenTooManySubqueries_thenFail() {
        // create query with 6 sub-queries, which is more than current max allowed
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        contentParser.nextToken();

        ParsingException exception = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser));
        assertThat(exception.getMessage(), containsString("Number of sub-queries exceeds maximum supported"));
    }

    // ---- resolver (fused) mode: `fusion` parameter parse / round-trip / validation (PR1, execution inert) ----

    private NamedXContentRegistry fusionTestRegistry() {
        return new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(WrapperQueryBuilder.NAME),
                    WrapperQueryBuilder::fromXContent
                ),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
    }

    private XContentParser fusionTestParser(XContentBuilder xContentBuilder) throws IOException {
        XContentParser parser = createParser(
            fusionTestRegistry(),
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        parser.nextToken();
        return parser;
    }

    private XContentBuilder hybridWithOneTermQuery() throws IOException {
        return XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray();
    }

    @SneakyThrows
    public void testFromXContent_whenFusionObject_thenParsedAndInert() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().startObject("fusion")
            .startObject("normalization")
            .field("technique", "l2")
            .endObject()
            .endObject()
            .endObject();

        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertNotNull("fusion block must be parsed and retained", builder.fusion());
        assertTrue(builder.fusion().containsKey("normalization"));
        // doRewrite on a shard context (no coordinator) is a no-op — the coordinator self-erase is the sole entry.
        QueryRewriteContext shardRewrite = mock(QueryRewriteContext.class);
        when(shardRewrite.convertToCoordinatorContext()).thenReturn(null);
        assertSame(builder, builder.doRewrite(shardRewrite));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionStringPipeline_thenNormalizedToSourceMap() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().field("fusion", "pipeline").endObject();
        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertNotNull(builder.fusion());
        assertEquals("pipeline", builder.fusion().get("source"));
    }

    @SneakyThrows
    public void testFromXContent_whenNoFusion_thenClassicUnchanged() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().endObject();
        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertNull("absent fusion => classic path", builder.fusion());
    }

    @SneakyThrows
    public void testFromXContent_whenFusionSourcePlusInlineTechniques_then400() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().startObject("fusion")
            .field("source", "pipeline")
            .startObject("normalization")
            .field("technique", "l2")
            .endObject()
            .endObject()
            .endObject();
        ParsingException e = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder)));
        assertThat(e.getMessage(), containsString("cannot combine"));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionUnknownKey_then400() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().startObject("fusion").field("bogus", "x").endObject().endObject();
        ParsingException e = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder)));
        assertThat(e.getMessage(), containsString("unknown key"));
    }

    // ---- top-level `hybrid.weights`: request-level combination weights ----

    /** Two legs, so a weights list has something to be one-per-sub-query against. */
    private XContentBuilder hybridWithTwoTermQueries() throws IOException {
        return XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, "other")
            .endObject()
            .endObject()
            .endArray();
    }

    @SneakyThrows
    public void testFromXContent_whenTopLevelWeightsWithFusion_thenAcceptedAndRoundTrips() {
        // The weights-only form: defaults for the fused techniques, the request's top-level weights over them.
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithTwoTermQueries().array("weights", 0.7, 0.3)
            .startObject("fusion")
            .endObject()
            .endObject();
        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertEquals(List.of(0.7f, 0.3f), builder.weights());
        assertTrue("fusion:{} selects the built-in defaults", builder.fusion().isEmpty());

        // Both fields survive XContent at their public locations: weights on hybrid, fusion as its own block.
        XContentBuilder reserialized = XContentFactory.jsonBuilder();
        builder.toXContent(reserialized, ToXContent.EMPTY_PARAMS);
        XContentParser parser = createParser(
            fusionTestRegistry(),
            reserialized.contentType().xContent(),
            BytesReference.bytes(reserialized)
        );
        assertEquals(builder, AbstractQueryBuilder.parseInnerQueryBuilder(parser));
    }

    @SneakyThrows
    public void testFromXContent_whenTopLevelWeightsWithoutFusion_thenClassicAcceptedAndRoundTrips() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithTwoTermQueries().array("weights", 0.7, 0.3).endObject();
        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertNull("absence of fusion keeps classic execution", builder.fusion());
        assertEquals(List.of(0.7f, 0.3f), builder.weights());

        XContentBuilder reserialized = XContentFactory.jsonBuilder();
        builder.toXContent(reserialized, ToXContent.EMPTY_PARAMS);
        XContentParser parser = createParser(
            fusionTestRegistry(),
            reserialized.contentType().xContent(),
            BytesReference.bytes(reserialized)
        );
        assertEquals(builder, AbstractQueryBuilder.parseInnerQueryBuilder(parser));
    }

    @SneakyThrows
    public void testFromXContent_whenWeightsRemainInsideFusion_then400() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithTwoTermQueries().startObject("fusion")
            .array("weights", 0.7, 0.3)
            .endObject()
            .endObject();
        ParsingException e = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder)));
        assertThat(e.getMessage(), containsString("[hybrid] query [fusion] contains unknown key [weights]"));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionSourcePipelinePlusTopLevelWeights_thenAccepted() {
        // The pipeline's techniques, this request's weights. The long form next to `source` is still contradictory.
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithTwoTermQueries().array("weights", 0.7, 0.3)
            .startObject("fusion")
            .field("source", "pipeline")
            .endObject()
            .endObject();
        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertEquals("pipeline", builder.fusion().get("source"));
        assertEquals(List.of(0.7f, 0.3f), builder.weights());

        XContentBuilder longForm = hybridWithTwoTermQueries().startObject("fusion")
            .field("source", "pipeline")
            .startObject("combination")
            .startObject("parameters")
            .array("weights", 0.7, 0.3)
            .endObject()
            .endObject()
            .endObject()
            .endObject();
        ParsingException e = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(fusionTestParser(longForm)));
        assertThat(e.getMessage(), containsString("cannot combine [source: pipeline] with inline [normalization]/[combination]"));
    }

    @SneakyThrows
    public void testFromXContent_whenTopLevelWeightsBesideInlineFusionTechniques_thenAccepted() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithTwoTermQueries().array("weights", 0.7, 0.3)
            .startObject("fusion")
            .startObject("normalization")
            .field("technique", "l2")
            .endObject()
            .startObject("combination")
            .field("technique", "geometric_mean")
            .endObject()
            .endObject()
            .endObject();
        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertEquals(List.of(0.7f, 0.3f), builder.weights());
    }

    @SneakyThrows
    public void testFromXContent_whenTopLevelAndLongFormWeights_then400() {
        // One place for the weights. Both present is refused even when they agree: a precedence rule between two carriers
        // of the same quantity would make the effective weights depend on which one a reader notices.
        setUpClusterService();
        for (List<Double> longForm : List.of(List.of(0.3, 0.7), List.of(0.7, 0.3))) {
            XContentBuilder xContentBuilder = hybridWithTwoTermQueries().array("weights", 0.7, 0.3)
                .startObject("fusion")
                .startObject("combination")
                .field("technique", "arithmetic_mean")
                .startObject("parameters")
                .field("weights", longForm)
                .endObject()
                .endObject()
                .endObject()
                .endObject();
            ParsingException e = expectThrows(
                ParsingException.class,
                () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder))
            );
            assertThat(
                e.getMessage(),
                containsString(
                    "[hybrid] query cannot combine [weights] with [fusion.combination.parameters.weights]: state the weights once"
                )
            );
        }
    }

    @SneakyThrows
    public void testFromXContent_whenTopLevelWeightsMalformed_then400() {
        setUpClusterService();
        // Not a list, and a list with a non-numeric element.
        for (Object malformed : List.<Object>of("0.7, 0.3", 0.7, List.of("a", 0.3), Map.of("lexical", 0.7))) {
            XContentBuilder xContentBuilder = hybridWithTwoTermQueries().field("weights", malformed)
                .startObject("fusion")
                .endObject()
                .endObject();
            ParsingException e = expectThrows(
                ParsingException.class,
                () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder))
            );
            assertThat("weights " + malformed, e.getMessage(), containsString("[hybrid] query [weights] must be a collection of numbers"));
        }
        // Empty is not "equal weights": the way to ask for those is to leave the key out.
        {
            XContentBuilder xContentBuilder = hybridWithTwoTermQueries().field("weights", List.of())
                .startObject("fusion")
                .endObject()
                .endObject();
            ParsingException e = expectThrows(
                ParsingException.class,
                () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder))
            );
            assertThat(e.getMessage(), containsString("[hybrid] query [weights] must not be empty"));
        }
        // An explicit null IS the key left out — what a client that serializes every optional field writes — so it
        // parses as no request weights, and so does not meet the long form in the conflict check.
        {
            XContentBuilder xContentBuilder = hybridWithTwoTermQueries().nullField("weights")
                .startObject("fusion")
                .startObject("combination")
                .field("technique", "arithmetic_mean")
                .startObject("parameters")
                .field("weights", List.of(0.5, 0.5))
                .endObject()
                .endObject()
                .endObject()
                .endObject();
            HybridQueryBuilder parsed = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
            assertNull(parsed.weights());
            assertNotNull(parsed.fusion());
        }
        // One per sub-query, counted at parse because both are in hand here.
        for (List<Double> wrongCount : List.of(List.of(1.0), List.of(0.5, 0.3, 0.2))) {
            XContentBuilder xContentBuilder = hybridWithTwoTermQueries().field("weights", wrongCount)
                .startObject("fusion")
                .endObject()
                .endObject();
            ParsingException e = expectThrows(
                ParsingException.class,
                () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder))
            );
            assertThat(
                e.getMessage(),
                containsString(
                    "[hybrid] query [weights] number of weights [" + wrongCount.size() + "] must match number of sub-queries [2]"
                )
            );
        }
        // Range and sum are request validation too, for classic as well as fused, not a late phase-results failure — and
        // they are reported the way every other parse refusal is, as a ParsingException with the location of the field.
        for (Map.Entry<List<Double>, String> invalid : Map.of(
            List.of(-0.1, 1.1),
            "all weights must be in range",
            List.of(0.7, 0.7),
            "sum of weights for combination must be equal to 1.0"
        ).entrySet()) {
            XContentBuilder xContentBuilder = hybridWithTwoTermQueries().field("weights", invalid.getKey()).endObject();
            ParsingException e = expectThrows(
                ParsingException.class,
                () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder))
            );
            assertThat(e.getMessage(), containsString(invalid.getValue()));
            assertTrue("location points into the body", e.getLineNumber() >= 1 && e.getColumnNumber() >= 1);
        }
        // Integers are numbers: a list written without decimal points must not be refused.
        XContentBuilder integers = hybridWithTwoTermQueries().field("weights", List.of(1, 0)).startObject("fusion").endObject().endObject();
        assertEquals(List.of(1.0f, 0.0f), HybridQueryBuilder.fromXContent(fusionTestParser(integers)).weights());
    }

    @SneakyThrows
    public void testDoRewriteFused_whenTopLevelWeights_thenRankingFollowsThemAndMatchesTheLongForm() {
        // Two documents each led by a different leg, so the fused order is decided by the weights alone — and flips with
        // them. Symmetric weights would rank the same as no weights and prove nothing.
        initClusterUtilWithMaxResultWindow(10000);
        org.opensearch.action.search.MultiSearchResponse.Item lexicalLeadsA = legItem(Map.of("A", 1.0f, "B", 0.2f));
        org.opensearch.action.search.MultiSearchResponse.Item semanticLeadsB = legItem(Map.of("A", 0.2f, "B", 1.0f));

        HybridQueryBuilder lexicalHeavy = fusedBuilder(new HashMap<>()).weights(List.of(0.9f, 0.1f));
        assertEquals(
            List.of("test-index/A", "test-index/B"),
            rankedWindowPublishedFor(lexicalHeavy, new SearchSourceBuilder().query(lexicalHeavy), lexicalLeadsA, semanticLeadsB)
        );
        HybridQueryBuilder semanticHeavy = fusedBuilder(new HashMap<>()).weights(List.of(0.1f, 0.9f));
        assertEquals(
            List.of("test-index/B", "test-index/A"),
            rankedWindowPublishedFor(semanticHeavy, new SearchSourceBuilder().query(semanticHeavy), lexicalLeadsA, semanticLeadsB)
        );

        // The shorthand is the long form: same ranking as `combination.parameters.weights` with the defaults spelled out.
        HybridQueryBuilder longForm = fusedBuilder(
            new HashMap<>(
                Map.of(
                    "normalization",
                    Map.of("technique", "min_max"),
                    "combination",
                    Map.of("technique", "arithmetic_mean", "parameters", Map.of("weights", List.of(0.1, 0.9)))
                )
            )
        );
        assertEquals(
            rankedWindowPublishedFor(longForm, new SearchSourceBuilder().query(longForm), lexicalLeadsA, semanticLeadsB),
            rankedWindowPublishedFor(semanticHeavy, new SearchSourceBuilder().query(semanticHeavy), lexicalLeadsA, semanticLeadsB)
        );
    }

    @SneakyThrows
    public void testDoRewriteFused_whenSourcePipelinePlusWeights_thenRequestWeightsReplaceTheResolvedOnes() {
        // `source: pipeline` + `weights`: the techniques are the resolved config's, the weights are the request's. The
        // resolved config is handed in the way an enclosing fused query hands it to a leg, which is also the one way a
        // unit test reaches the delegating form without cluster-state pipeline metadata.
        initClusterUtilWithMaxResultWindow(10000);
        FusionSpec pipelineLexicalHeavy = new FusionSpec(
            FusionSpec.Shape.NORMALIZATION_PROCESSOR,
            FusionSpec.TECHNIQUE_ARITHMETIC_MEAN,
            FusionSpec.NORMALIZATION_MIN_MAX,
            60,
            new float[] { 0.9f, 0.1f }
        );
        org.opensearch.action.search.MultiSearchResponse.Item lexicalLeadsA = legItem(Map.of("A", 1.0f, "B", 0.2f));
        org.opensearch.action.search.MultiSearchResponse.Item semanticLeadsB = legItem(Map.of("A", 0.2f, "B", 1.0f));

        HybridQueryBuilder delegating = fusedBuilder(new HashMap<>(Map.of("source", "pipeline")));
        HybridQueryBuilder withPipelineWeights = (HybridQueryBuilder) HybridQueryBuilder.projectResolvedConfigOntoLegs(
            List.of(delegating),
            pipelineLexicalHeavy
        ).get(0);
        assertEquals(
            "control: the pipeline's own weights rank the lexical leader first",
            List.of("test-index/A", "test-index/B"),
            rankedWindowPublishedFor(
                withPipelineWeights,
                new SearchSourceBuilder().query(withPipelineWeights),
                lexicalLeadsA,
                semanticLeadsB
            )
        );

        HybridQueryBuilder overriding = fusedBuilder(new HashMap<>(Map.of("source", "pipeline"))).weights(List.of(0.1f, 0.9f));
        HybridQueryBuilder withRequestWeights = (HybridQueryBuilder) HybridQueryBuilder.projectResolvedConfigOntoLegs(
            List.of(overriding),
            pipelineLexicalHeavy
        ).get(0);
        assertEquals(
            "the request's weights, over the pipeline's techniques",
            List.of("test-index/B", "test-index/A"),
            rankedWindowPublishedFor(withRequestWeights, new SearchSourceBuilder().query(withRequestWeights), lexicalLeadsA, semanticLeadsB)
        );
    }

    @SneakyThrows
    public void testDoRewriteFused_whenTopLevelWeights_thenNestedDelegatingLegInheritsTheBaseConfigNotTheWeights() {
        // Weights are per hybrid. An enclosing query's two weights projected onto a three-leg nested hybrid would be the
        // wrong count — or, with a two-leg nested one, silently the wrong values. The nested leg gets the base config and
        // states its own weights, the way it keeps its own pagination_depth.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder nested = new HybridQueryBuilder();
        nested.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "inner-a"));
        nested.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "inner-b"));
        nested.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "inner-c"));
        nested.fusion(new HashMap<>(Map.of("source", "pipeline")));
        HybridQueryBuilder outer = new HybridQueryBuilder();
        outer.add(nested);
        outer.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        outer.fusion(new HashMap<>(Map.of("source", "pipeline")));
        outer.weights(List.of(0.3f, 0.7f));
        FusionSpec base = new FusionSpec(
            FusionSpec.Shape.NORMALIZATION_PROCESSOR,
            FusionSpec.TECHNIQUE_ARITHMETIC_MEAN,
            FusionSpec.NORMALIZATION_MIN_MAX,
            60,
            new float[0]
        );
        HybridQueryBuilder resolvedOuter = (HybridQueryBuilder) HybridQueryBuilder.projectResolvedConfigOntoLegs(List.of(outer), base)
            .get(0);

        // Round 1 of the outer: capture the leg fan-out it builds.
        QueryCoordinatorContext ctx = coordinatorContextFor(resolvedOuter);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(any());
        resolvedOuter.doRewrite(ctx);
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        List<SearchRequest> fannedOut = recordLegSearches(client); // the legs never answer: only the fan-out itself is under test
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> {}, e -> fail(e.getMessage())));
        assertEquals("one leg request per outer leg", 2, fannedOut.size());

        // The nested leg, rewritten the way its leg sub-search would: it has to fan its three legs out, not fail on a
        // two-element weights array it never asked for.
        SearchRequest legRequest = fannedOut.get(0);
        QueryCoordinatorContext legCtx = mock(QueryCoordinatorContext.class);
        when(legCtx.convertToCoordinatorContext()).thenReturn(legCtx);
        when(legCtx.getSearchRequest()).thenReturn(legRequest);
        java.util.concurrent.atomic.AtomicInteger nestedFanOuts = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            nestedFanOuts.incrementAndGet();
            return null;
        }).when(legCtx).registerAsyncAction(any());
        QueryBuilder rewritten = legRequest.source().query().rewrite(legCtx);
        assertTrue(rewritten instanceof HybridQueryBuilder);
        assertEquals("the nested leg fused with the base config and fanned out its own legs", 1, nestedFanOuts.get());
    }

    public void testOverlayRequestWeights_whenNoTopLevelWeights_thenTheBaseItself() {
        FusionSpec base = new FusionSpec(
            FusionSpec.Shape.NORMALIZATION_PROCESSOR,
            FusionSpec.TECHNIQUE_ARITHMETIC_MEAN,
            FusionSpec.NORMALIZATION_MIN_MAX,
            60,
            new float[] { 0.4f, 0.6f }
        );
        assertSame(base, HybridQueryBuilder.overlayRequestWeights(base, null));
        // The merge alone: weights replaced, every technique setting kept. Validation is requireValidWeights' business.
        FusionSpec overlaid = HybridQueryBuilder.overlayRequestWeights(base, List.of(1.0f, 0.0f));
        assertArrayEquals(new float[] { 1.0f, 0.0f }, overlaid.weights(), 0.0f);
        assertEquals(base.normalizationTechnique(), overlaid.normalizationTechnique());
        assertEquals(base.combinationTechnique(), overlaid.combinationTechnique());
        assertEquals(base.rankConstant(), overlaid.rankConstant());
        assertEquals(base.shape(), overlaid.shape());
    }

    /**
     * The one statement of the weights rule, as parse (wrapped in a ParsingException at the field) and the coordinator
     * rewrite (for a builder assembled in code) both apply it: one message per rule, the reasons shared with the long form.
     */
    public void testRequireValidWeights_whenEachRuleBroken_thenRefusedWithItsOwnReason() {
        Map<String, Object> longForm = new HashMap<>(
            Map.of("combination", Map.of("technique", "arithmetic_mean", "parameters", Map.of("weights", List.of(0.5, 0.5))))
        );
        Map<List<?>, String> refusals = new java.util.LinkedHashMap<>();
        refusals.put(List.of(), "[hybrid] query [weights] must not be empty: omit it to weight every sub-query equally");
        refusals.put(java.util.Arrays.asList(0.5f, null), "[hybrid] query [weights] must be a collection of numbers");
        refusals.put(List.of(0.5f, "0.5"), "[hybrid] query [weights] must be a collection of numbers");
        refusals.put(List.of(1.0f), "[hybrid] query [weights] number of weights [1] must match number of sub-queries [2]");
        refusals.put(List.of(-0.1f, 1.1f), "all weights must be in range");
        refusals.put(List.of(0.7f, 0.2f), "sum of weights for combination must be equal to 1.0");
        for (Map.Entry<List<?>, String> refusal : refusals.entrySet()) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> HybridQueryBuilder.requireValidWeights(refusal.getKey(), 2, null)
            );
            assertThat(String.valueOf(refusal.getKey()), e.getMessage(), containsString(refusal.getValue()));
        }
        IllegalArgumentException both = expectThrows(
            IllegalArgumentException.class,
            () -> HybridQueryBuilder.requireValidWeights(List.of(0.5f, 0.5f), 2, longForm)
        );
        assertThat(both.getMessage(), containsString("cannot combine [weights] with [fusion.combination.parameters.weights]"));
        // Numbers of any type come back as the floats the builder carries, unmodifiable.
        List<Float> valid = HybridQueryBuilder.requireValidWeights(List.of(0.25, 0.75f), 2, new HashMap<>(Map.of("source", "pipeline")));
        assertEquals(List.of(0.25f, 0.75f), valid);
        expectThrows(UnsupportedOperationException.class, () -> valid.add(1.0f));
    }

    @SneakyThrows
    public void testDoRewrite_whenClassicTopLevelWeightsAndLegRewrites_thenWeightsSurvive() {
        QueryBuilder originalLeg = mock(QueryBuilder.class);
        QueryBuilder rewrittenLeg = QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT);
        QueryRewriteContext context = mock(QueryRewriteContext.class);
        when(originalLeg.rewrite(context)).thenReturn(rewrittenLeg);

        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(originalLeg);
        builder.weights(List.of(1.0f));
        HybridQueryBuilder rewritten = (HybridQueryBuilder) builder.doRewrite(context);

        assertNotSame(builder, rewritten);
        assertEquals(List.of(1.0f), rewritten.weights());
        assertSame(rewrittenLeg, rewritten.queries().get(0));
        assertNull(rewritten.fusion());
    }

    public void testDoRewrite_whenProgrammaticWeightsInvalid_thenFailsBeforeExecution() {
        assertProgrammaticWeightsRejected(List.of(), 1, null, "must not be empty");
        assertProgrammaticWeightsRejected(java.util.Arrays.asList((Float) null), 1, null, "must be a collection of numbers");
        assertProgrammaticWeightsRejected(List.of(0.5f, 0.5f), 1, null, "must match number of sub-queries [1]");
        assertProgrammaticWeightsRejected(List.of(-0.1f, 1.1f), 2, null, "all weights must be in range");
        assertProgrammaticWeightsRejected(List.of(0.7f, 0.2f), 2, null, "sum of weights for combination must be equal to 1.0");
        assertProgrammaticWeightsRejected(
            List.of(0.5f, 0.5f),
            2,
            new HashMap<>(
                Map.of("combination", Map.of("technique", "arithmetic_mean", "parameters", Map.of("weights", List.of(0.5, 0.5))))
            ),
            "cannot combine [weights] with [fusion.combination.parameters.weights]"
        );
        // The former fusion.weights location, or any other key the block does not have, is refused for a builder assembled
        // in code the way parse refuses it for a request body.
        assertProgrammaticWeightsRejected(
            List.of(0.5f, 0.5f),
            2,
            new HashMap<>(Map.of("weights", List.of(0.5, 0.5))),
            "[hybrid] query [fusion] contains unknown key [weights]"
        );
    }

    /** An inline {@code search_pipeline} body carrying a {@code normalization-processor}, which reads classic weights. */
    private static Map<String, Object> inlineNormalizationPipeline() {
        return new HashMap<>(Map.of("phase_results_processors", List.of(Map.of("normalization-processor", Map.of()))));
    }

    /**
     * The backstop runs where the request is accepted — on the coordinator — and nowhere else: a shard only receives what a
     * coordinator accepted, and core rewrites before toQuery, so a shard rewrite does not repeat the check.
     */
    public void testDoRewrite_whenShardContext_thenRequestOptionsNotRechecked() throws IOException {
        HybridQueryBuilder builder = new HybridQueryBuilder().weights(List.of(0.7f, 0.2f));
        builder.add(QueryBuilders.matchAllQuery());
        builder.add(QueryBuilders.matchAllQuery());
        QueryRewriteContext shardContext = mock(QueryRewriteContext.class);
        assertSame(builder, builder.doRewrite(shardContext));
    }

    /**
     * Classic weights are read by the attached pipeline's normalization or score-ranker processor and by nothing else, so a
     * request that resolves to no such processor is refused rather than answered at HTTP 200 with the weights ignored.
     */
    public void testDoRewrite_whenClassicWeightsResolveToNoScoreHybridizationProcessor_thenRefused() throws IOException {
        HybridQueryBuilder builder = new HybridQueryBuilder().weights(List.of(0.5f, 0.5f));
        builder.add(QueryBuilders.matchAllQuery());
        builder.add(QueryBuilders.matchAllQuery());

        // search_pipeline=_none: knowable without cluster state, and the clearest way to run a hybrid with no processor.
        QueryCoordinatorContext none = coordinatorContextFor(builder);
        ((SearchRequest) none.getSearchRequest()).pipeline("_none");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(none));
        assertThat(
            e.getMessage(),
            containsString("[hybrid] query [weights] requires a normalization or score-ranker processor: the resolved search pipeline")
        );
        assertThat(e.getMessage(), containsString("add [fusion] to fuse without a pipeline"));

        // An inline pipeline body is read as written (core builds its ad-hoc pipeline from a deep copy): one without a
        // processor is refused like any other pipeline without one, and one with a normalization-processor reads the weights.
        QueryCoordinatorContext inlineWithout = coordinatorContextFor(builder);
        ((SearchRequest) inlineWithout.getSearchRequest()).source().searchPipelineSource(new HashMap<>());
        expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(inlineWithout));
        QueryCoordinatorContext inline = coordinatorContextFor(builder);
        ((SearchRequest) inline.getSearchRequest()).source().searchPipelineSource(inlineNormalizationPipeline());
        assertSame(builder, builder.doRewrite(inline));

        // Without weights there is nothing to read, so nothing to refuse.
        HybridQueryBuilder unweighted = new HybridQueryBuilder();
        unweighted.add(QueryBuilders.matchAllQuery());
        QueryCoordinatorContext unweightedNone = coordinatorContextFor(unweighted);
        ((SearchRequest) unweightedNone.getSearchRequest()).pipeline("_none");
        assertSame(unweighted, unweighted.doRewrite(unweightedNone));

        // A coordinator context that carries something other than a search request has no pipeline to ask about.
        QueryCoordinatorContext notASearch = mock(QueryCoordinatorContext.class);
        when(notASearch.convertToCoordinatorContext()).thenReturn(notASearch);
        when(notASearch.getSearchRequest()).thenReturn(mock(org.opensearch.action.IndicesRequest.class));
        assertSame(builder, builder.doRewrite(notASearch));
    }

    /**
     * Classic weights are read from the request's top-level query and nowhere else, so a weighted classic hybrid anywhere else
     * in the request — here a post_filter — is refused rather than having its weights silently ignored behind a pipeline that
     * does carry a processor.
     */
    public void testDoRewrite_whenWeightedClassicHybridIsNotTheRequestQuery_thenRefused() throws IOException {
        HybridQueryBuilder weightedPostFilter = new HybridQueryBuilder().weights(List.of(0.5f, 0.5f));
        weightedPostFilter.add(QueryBuilders.matchAllQuery());
        weightedPostFilter.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        SearchRequest request = new SearchRequest("test-index").source(
            new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).postFilter(weightedPostFilter)
        ).pipeline("some-hybrid-pipeline");
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(request);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> weightedPostFilter.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("[hybrid] query [weights] only apply to the request's top-level [hybrid] query"));

        // A request with no source at all has no top-level query for the weights to be on.
        QueryCoordinatorContext noSource = mock(QueryCoordinatorContext.class);
        when(noSource.convertToCoordinatorContext()).thenReturn(noSource);
        SearchRequest requestWithoutSource = new SearchRequest();
        requestWithoutSource.indices("test-index");
        assertNull(requestWithoutSource.source());
        when(noSource.getSearchRequest()).thenReturn(requestWithoutSource);
        IllegalArgumentException noSourceRefusal = expectThrows(
            IllegalArgumentException.class,
            () -> weightedPostFilter.doRewrite(noSource)
        );
        assertThat(noSourceRefusal.getMessage(), containsString("only apply to the request's top-level [hybrid] query"));

        // An equal builder stands in for the request's query: a copy made outside the rewrite is still the top-level query.
        HybridQueryBuilder equalCopy = new HybridQueryBuilder().weights(List.of(0.5f, 0.5f));
        equalCopy.add(QueryBuilders.matchAllQuery());
        equalCopy.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        SearchRequest requestWithEqualQuery = new SearchRequest("test-index").source(
            new SearchSourceBuilder().query(weightedPostFilter).searchPipelineSource(inlineNormalizationPipeline())
        );
        QueryCoordinatorContext equalCtx = mock(QueryCoordinatorContext.class);
        when(equalCtx.convertToCoordinatorContext()).thenReturn(equalCtx);
        when(equalCtx.getSearchRequest()).thenReturn(requestWithEqualQuery);
        assertNotSame(weightedPostFilter, equalCopy);
        assertSame(equalCopy, equalCopy.doRewrite(equalCtx));
    }

    /**
     * A {@code wrapper} or {@code template} at the top of the request holds the hybrid the request's query becomes once the
     * holder rewrites — and where the processor then reads the weights — so a weighted hybrid they hold is the request's
     * top-level query. A wrapper that carries its own boost rewrites into a {@code bool} around the hybrid, which is not; nor
     * is one whose held query cannot be read.
     */
    public void testDoRewrite_whenWeightedClassicHybridIsHeldByWrapperOrTemplate_thenItIsTheRequestQuery() throws IOException {
        setUpClusterService();
        HybridQueryBuilder written = new HybridQueryBuilder().weights(List.of(0.5f, 0.5f));
        written.add(new TermQueryBuilder(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        written.add(new TermQueryBuilder(TEXT_FIELD_NAME, "other"));
        String hybridJson = written.toString();

        assertSame(written, written.doRewrite(coordinatorContextHolding(new WrapperQueryBuilder(hybridJson))));

        Map<String, Object> templateContent = Map.of(
            "hybrid",
            Map.of(
                "queries",
                List.of(Map.of("term", Map.of(TEXT_FIELD_NAME, TERM_QUERY_TEXT)), Map.of("term", Map.of(TEXT_FIELD_NAME, "other"))),
                "weights",
                List.of(0.5, 0.5)
            )
        );
        assertSame(written, written.doRewrite(coordinatorContextHolding(new TemplateQueryBuilder(templateContent))));

        // The same wrapper with a boost or a name of its own rewrites into bool{must: hybrid}: the hybrid is no longer top-level.
        for (WrapperQueryBuilder decorated : List.of(
            new WrapperQueryBuilder(hybridJson).boost(2.0f),
            new WrapperQueryBuilder(hybridJson).queryName("named")
        )) {
            IllegalArgumentException boosted = expectThrows(
                IllegalArgumentException.class,
                () -> written.doRewrite(coordinatorContextHolding(decorated))
            );
            assertThat(boosted.getMessage(), containsString("only apply to the request's top-level [hybrid] query"));
        }

        // Holders are read through only as deep as core itself rewrites; a tower taller than that resolves to a holder.
        String tower = hybridJson;
        for (int depth = 0; depth <= org.opensearch.index.query.Rewriteable.MAX_REWRITE_ROUNDS; depth++) {
            tower = new WrapperQueryBuilder(tower).toString();
        }
        String towerJson = tower;
        IllegalArgumentException tooDeep = expectThrows(
            IllegalArgumentException.class,
            () -> written.doRewrite(coordinatorContextHolding(new WrapperQueryBuilder(towerJson)))
        );
        assertThat(tooDeep.getMessage(), containsString("only apply to the request's top-level [hybrid] query"));

        // A wrapper whose source cannot be read resolves to itself; the refusal stands, and the wrapper's own rewrite says why.
        IllegalArgumentException unreadable = expectThrows(
            IllegalArgumentException.class,
            () -> written.doRewrite(coordinatorContextHolding(new WrapperQueryBuilder("{not a query")))
        );
        assertThat(unreadable.getMessage(), containsString("only apply to the request's top-level [hybrid] query"));
    }

    /** A coordinator context whose request has the given top-level query, an inline pipeline body, and the test registry. */
    private QueryCoordinatorContext coordinatorContextHolding(QueryBuilder topLevelQuery) {
        SearchRequest request = new SearchRequest("test-index").source(
            new SearchSourceBuilder().query(topLevelQuery).searchPipelineSource(inlineNormalizationPipeline())
        );
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(request);
        when(ctx.getXContentRegistry()).thenReturn(fusionTestRegistry());
        return ctx;
    }

    /**
     * The coordinator check runs on the round that first sees the builder and not on the rounds after: the rebuilt classic
     * builder carries the acceptance, so the request is neither re-validated nor compared against the request's query it no
     * longer is by identity.
     */
    public void testDoRewrite_whenClassicBuilderRebuilt_thenRequestOptionsNotRecheckedOnTheNextRound() throws IOException {
        setUpClusterService();
        QueryBuilder originalLeg = mock(QueryBuilder.class);
        QueryBuilder rewrittenLeg = QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT);
        HybridQueryBuilder builder = new HybridQueryBuilder().weights(List.of(1.0f));
        builder.add(originalLeg);
        // Round 1: the request holds this very builder, and an inline pipeline body stands for a processor.
        QueryCoordinatorContext round1 = coordinatorContextFor(builder);
        ((SearchRequest) round1.getSearchRequest()).source().searchPipelineSource(inlineNormalizationPipeline());
        when(originalLeg.rewrite(round1)).thenReturn(rewrittenLeg);
        HybridQueryBuilder rebuilt = (HybridQueryBuilder) builder.doRewrite(round1);
        assertNotSame(builder, rebuilt);
        verify(round1, atLeastOnce()).getSearchRequest();

        // Round 2: core still holds the original query, so an identity or equality check would fail here — the rebuilt copy
        // is accepted already, and nothing asks the request anything.
        SearchRequest sameRequest = (SearchRequest) round1.getSearchRequest();
        QueryCoordinatorContext round2 = mock(QueryCoordinatorContext.class);
        when(round2.convertToCoordinatorContext()).thenReturn(round2);
        when(round2.getSearchRequest()).thenReturn(sameRequest);
        assertSame(rebuilt, rebuilt.doRewrite(round2));
        verify(round2, never()).getSearchRequest();
    }

    /**
     * The one copy helper behind the classic rebuild, the fused marker and the nested-leg copy keeps the pagination depth
     * off a builder when the cluster still has a node that would not read it from the wire — the same gate parse applies.
     */
    public void testDoRewrite_whenClassicRebuildOnClusterBelowPaginationVersion_thenDepthNotCopied() throws IOException {
        setUpClusterService(Version.V_2_18_0);
        QueryBuilder originalLeg = mock(QueryBuilder.class);
        QueryRewriteContext context = mock(QueryRewriteContext.class);
        when(originalLeg.rewrite(context)).thenReturn(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        HybridQueryBuilder builder = new HybridQueryBuilder().paginationDepth(10).weights(List.of(1.0f));
        builder.add(originalLeg);

        HybridQueryBuilder rewritten = (HybridQueryBuilder) builder.doRewrite(context);

        assertNotSame(builder, rewritten);
        assertNull("depth stays behind the version gate", rewritten.paginationDepth());
        assertEquals("weights travel regardless: they are gated with fusion, by the peer stream", List.of(1.0f), rewritten.weights());
    }

    private void assertProgrammaticWeightsRejected(
        List<Float> weights,
        int queryCount,
        Map<String, Object> fusion,
        String expectedMessage
    ) {
        HybridQueryBuilder builder = new HybridQueryBuilder().weights(weights).fusion(fusion);
        for (int i = 0; i < queryCount; i++) {
            builder.add(QueryBuilders.matchAllQuery());
        }
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(coordinatorContextFor(builder)));
        assertThat(e.getMessage(), containsString(expectedMessage));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionCombinationIsAString_then400() {
        // `"combination": "rrf"` reads like the supported shorthand one level up (`"fusion": "pipeline"`), and every reader
        // in FusionSpec gates on instanceof Map — so before this check it parsed to the min_max + arithmetic_mean defaults
        // and fused by a technique the user did not ask for, at HTTP 200.
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().startObject("fusion")
            .field("combination", "rrf")
            .endObject()
            .endObject();
        ParsingException e = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder)));
        assertThat(e.getMessage(), containsString("[fusion.combination] must be an object"));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionNormalizationIsAString_then400() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().startObject("fusion")
            .field("normalization", "min_max")
            .endObject()
            .endObject();
        ParsingException e = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder)));
        assertThat(e.getMessage(), containsString("[fusion.normalization] must be an object"));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionWindowSizeNonPositive_then400() {
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().startObject("fusion").field("window_size", 0).endObject().endObject();
        ParsingException e = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder)));
        assertThat(e.getMessage(), containsString("greater than 0"));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionWithPaginationDepth_thenAccepted() {
        // A classic hybrid query keeps its syntax when fusion is added: pagination_depth parses beside every fusion form.
        setUpClusterService();
        XContentBuilder withWindowSize = hybridWithOneTermQuery().field("pagination_depth", 10)
            .startObject("fusion")
            .field("window_size", 50)
            .endObject()
            .endObject();
        HybridQueryBuilder builder = HybridQueryBuilder.fromXContent(fusionTestParser(withWindowSize));
        assertEquals(10, builder.paginationDepth().intValue());
        assertEquals(50, builder.fusion().get("window_size"));

        XContentBuilder withDefaults = hybridWithOneTermQuery().field("pagination_depth", 10).startObject("fusion").endObject().endObject();
        assertEquals(10, HybridQueryBuilder.fromXContent(fusionTestParser(withDefaults)).paginationDepth().intValue());

        XContentBuilder withPipeline = hybridWithOneTermQuery().field("pagination_depth", 10).field("fusion", "pipeline").endObject();
        HybridQueryBuilder fromPipeline = HybridQueryBuilder.fromXContent(fusionTestParser(withPipeline));
        assertEquals(10, fromPipeline.paginationDepth().intValue());
        assertEquals("pipeline", fromPipeline.fusion().get("source"));
    }

    @SneakyThrows
    public void testFromXContent_whenFusionWithNonPositivePaginationDepth_then400() {
        // Classic hybrid rejects these on the shard, which a fused query never reaches, so fused mode rejects them at parse.
        setUpClusterService();
        for (int depth : new int[] { 0, -1 }) {
            XContentBuilder xContentBuilder = hybridWithOneTermQuery().field("pagination_depth", depth)
                .startObject("fusion")
                .endObject()
                .endObject();
            ParsingException e = expectThrows(
                ParsingException.class,
                () -> HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder))
            );
            assertThat(e.getMessage(), containsString("[hybrid] query [pagination_depth] must be greater than 0"));
        }
    }

    @SneakyThrows
    public void testToXContent_whenFusionPresent_thenEmitsFusionField() {
        setUpClusterService();
        HybridQueryBuilder original = new HybridQueryBuilder();
        original.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        original.fusion(new HashMap<>()); // empty fusion:{} must be emitted (and stay non-null)

        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder();
        original.toXContent(xContentBuilder, EMPTY_PARAMS);
        Map<String, Object> asMap = xContentBuilderToMap(xContentBuilder);
        @SuppressWarnings("unchecked")
        Map<String, Object> hybrid = (Map<String, Object>) asMap.get(HybridQueryBuilder.NAME);
        assertTrue("toXContent must emit the fusion field", hybrid.containsKey("fusion"));
    }

    @SneakyThrows
    public void testFromXContent_whenEmptyFusionObject_thenNonNullAndInert() {
        // fusion:{} — presence enables the resolver; must survive parse as a non-null (empty) map, not collapse to null.
        setUpClusterService();
        XContentBuilder xContentBuilder = hybridWithOneTermQuery().startObject("fusion").endObject().endObject();
        HybridQueryBuilder reparsed = HybridQueryBuilder.fromXContent(fusionTestParser(xContentBuilder));
        assertNotNull("fusion:{} must survive as non-null", reparsed.fusion());
        assertTrue(reparsed.fusion().isEmpty());
    }

    // ---- PR3: wire round-trip + coordinator self-erase lifecycle ----

    @SneakyThrows
    public void testSerialization_whenFusionAndTopLevelWeightsPresent_thenBothSurvive() {
        // Wire round-trip at the fused-mode minimum: both mode selection and request weights must survive.
        setUpClusterService(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
        HybridQueryBuilder original = new HybridQueryBuilder();
        original.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        original.fusion(new HashMap<>());
        original.weights(List.of(1.0f));

        BytesStreamOutput streamOutput = new BytesStreamOutput();
        original.writeTo(streamOutput);
        FilterStreamInput in = new NamedWriteableAwareStreamInput(
            streamOutput.bytes().streamInput(),
            new NamedWriteableRegistry(
                List.of(new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new))
            )
        );
        HybridQueryBuilder copy = new HybridQueryBuilder(in);
        assertNotNull("fusion must survive the wire as non-null", copy.fusion());
        assertTrue(copy.fusion().isEmpty());
        assertEquals(List.of(1.0f), copy.weights());
        assertEquals(original, copy);
    }

    @SneakyThrows
    public void testSerialization_whenFusionWithPaginationDepth_thenBothSurvive() {
        setUpClusterService(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
        HybridQueryBuilder original = new HybridQueryBuilder();
        original.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        original.paginationDepth(30);
        original.fusion(new HashMap<>());

        BytesStreamOutput streamOutput = new BytesStreamOutput();
        original.writeTo(streamOutput);
        FilterStreamInput in = new NamedWriteableAwareStreamInput(
            streamOutput.bytes().streamInput(),
            new NamedWriteableRegistry(
                List.of(new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new))
            )
        );
        HybridQueryBuilder copy = new HybridQueryBuilder(in);
        assertEquals(30, copy.paginationDepth().intValue());
        assertNotNull(copy.fusion());
        assertEquals(original, copy);
    }

    @SneakyThrows
    public void testSerialization_whenNoFusion_thenClassicWireForm() {
        // Absence of fusion writes only a false boolean → equal classic builder round-trips unchanged.
        setUpClusterService(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
        HybridQueryBuilder original = new HybridQueryBuilder();
        original.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));

        BytesStreamOutput streamOutput = new BytesStreamOutput();
        original.writeTo(streamOutput);
        FilterStreamInput in = new NamedWriteableAwareStreamInput(
            streamOutput.bytes().streamInput(),
            new NamedWriteableRegistry(
                List.of(new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new))
            )
        );
        HybridQueryBuilder copy = new HybridQueryBuilder(in);
        assertNull(copy.fusion());
        assertEquals(original, copy);
    }

    @SneakyThrows
    public void testSerialization_whenPeerStreamOnPreFusionVersion_thenFusionAndWeightsGatedByStreamVersion() {
        // Mixed-version wire safety: even on a fused-capable cluster singleton, a stream pinned to a pre-fusion peer
        // must not read/write either fused field; the gate keys off StreamInput/StreamOutput#getVersion().
        setUpClusterService(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
        HybridQueryBuilder original = new HybridQueryBuilder();
        original.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        original.fusion(new HashMap<>());
        original.weights(List.of(1.0f));

        // A peer negotiated below the fused-mode minimum: 3.9.0 is the last release with no fused-mode code.
        Version oldPeer = Version.V_3_9_0;
        BytesStreamOutput streamOutput = new BytesStreamOutput();
        streamOutput.setVersion(oldPeer);
        original.writeTo(streamOutput);

        FilterStreamInput in = new NamedWriteableAwareStreamInput(
            streamOutput.bytes().streamInput(),
            new NamedWriteableRegistry(
                List.of(new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new))
            )
        );
        in.setVersion(oldPeer);
        HybridQueryBuilder copy = new HybridQueryBuilder(in);

        assertNull("fusion must not cross the wire to a pre-fusion peer", copy.fusion());
        assertNull("weights must not cross the wire to a pre-fusion peer", copy.weights());
    }

    @SneakyThrows
    public void testSerialization_whenPeerStreamOnFusedVersion_thenFusionAndWeightsSurviveRegardlessOfSingleton() {
        // Symmetric to the above: a stream pinned to a fused-capable version round-trips both fields even when the cluster
        // singleton reports an older minimum version, proving the wire format follows the negotiated stream version.
        setUpClusterService(Version.V_3_0_0);
        HybridQueryBuilder original = new HybridQueryBuilder();
        original.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        original.fusion(new HashMap<>());
        original.weights(List.of(1.0f));

        BytesStreamOutput streamOutput = new BytesStreamOutput();
        streamOutput.setVersion(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
        original.writeTo(streamOutput);

        FilterStreamInput in = new NamedWriteableAwareStreamInput(
            streamOutput.bytes().streamInput(),
            new NamedWriteableRegistry(
                List.of(new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new))
            )
        );
        in.setVersion(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
        HybridQueryBuilder copy = new HybridQueryBuilder(in);

        assertNotNull("fusion must survive a fused-version stream", copy.fusion());
        assertTrue(copy.fusion().isEmpty());
        assertEquals(List.of(1.0f), copy.weights());
    }

    @SneakyThrows
    public void testDoToQuery_whenFusedReachesShard_thenThrows() {
        // Safety net: a fused builder must self-erase at the coordinator; if it reaches a shard's doToQuery, fail loudly.
        setUpClusterService();
        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        builder.fusion(new HashMap<>());
        QueryShardContext shardContext = mock(QueryShardContext.class);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> builder.doToQuery(shardContext));
        assertThat(e.getMessage(), containsString("must not reach a shard"));
    }

    @SneakyThrows
    public void testDoRewrite_whenFusedOnShardContext_thenNoOp() {
        // On a shard (convertToCoordinatorContext == null), fused doRewrite is a no-op — it returns itself and waits.
        setUpClusterService();
        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        builder.fusion(new HashMap<>());
        QueryRewriteContext shardRewrite = mock(QueryRewriteContext.class);
        when(shardRewrite.convertToCoordinatorContext()).thenReturn(null);
        assertSame(builder, builder.doRewrite(shardRewrite));
    }

    private HybridQueryBuilder fusedBuilder(Map<String, Object> fusion) {
        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"));
        builder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        builder.fusion(fusion);
        return builder;
    }

    /** A coordinator rewrite context whose SearchRequest wraps the given builder as the top-level query. */
    private QueryCoordinatorContext coordinatorContextFor(HybridQueryBuilder builder) {
        SearchRequest searchRequest = new SearchRequest("test-index").source(new SearchSourceBuilder().query(builder));
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);
        return ctx;
    }

    // NOTE: the "no resolvable config → fail fast" path routes through FusionConfigResolver's index-default lookup,
    // which needs real cluster-state metadata (see FusionConfigResolverTests); it is covered by the integration tests.

    @SneakyThrows
    public void testDoRewriteFused_whenUnsupportedNormalization_thenFailsFast() {
        setUpClusterService();
        // The normalization clause parses any technique name, so an unknown one resolves into a FusionSpec and is caught
        // by the rewrite-time gate rather than by the normalizer registry's backstop.
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "not_a_technique"))));
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("does not support normalization [not_a_technique] in fused mode"));
        // The message names the alternatives, so a user hitting a typo can fix it without reading the source.
        assertThat(e.getMessage(), containsString("[l2, min_max, rrf, z_score]"));
    }

    @SneakyThrows
    /**
     * The fused combination-scope check still refuses a name it does not know, at rewrite, before any fan-out.
     *
     * <p>Uses an invented technique because every combination technique that actually exists
     * ({@code ScoreCombinationFactory}: arithmetic_mean, geometric_mean, harmonic_mean, rrf) is now in fused scope. This
     * test used to use {@code geometric_mean}; that it now gets past this check is the point of enabling it, and the
     * pairing rules for the two means are covered by
     * {@code testRequireSupportedTechniques_refusesZScoreWithGeometricOrHarmonic}.
     */
    public void testDoRewriteFused_whenUnsupportedCombination_thenFailsFast() {
        setUpClusterService();
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "median")))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("does not support combination [median] in fused mode"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenRrf_thenRegistersAsyncAndReturnsMarker() {
        initClusterUtilWithMaxResultWindow(10000);
        // rrf takes no normalization clause and is wired into the fused path → same rewrite shape as min_max.
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("combination", Map.of("technique", "rrf", "rank_constant", 60))));
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        QueryBuilder rewritten = builder.doRewrite(ctx);

        assertEquals("exactly one leg MultiSearch async action registered", 1, asyncRegistered.get());
        assertTrue(rewritten instanceof HybridQueryBuilder);
        assertNotSame("round 1 returns a marker, not the original", builder, rewritten);
    }

    @SneakyThrows
    public void testDoRewriteFused_whenRrfWithScoreNormalizationTechnique_thenFailsFast() {
        setUpClusterService();
        // rrf is rank based; pairing it with a score-normalization technique is contradictory, so it must be rejected
        // rather than have the normalization clause silently dropped.
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "rrf")))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        // The pairing check is the one that fires, and it names both halves: rrf is in fused-mode scope on its own, and so
        // is min_max — it is the combination of the two that classic's matrix has never allowed.
        assertThat(e.getMessage(), containsString("does not support combination [rrf] with normalization [min_max]"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenRrf_thenSupported() {
        // rrf + rrf is the pairing the score-ranker-processor produces, and the only one classic's matrix cannot speak to,
        // so it short circuits ahead of that matrix instead of being rejected by it.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("combination", Map.of("technique", "rrf"))));
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        QueryBuilder rewritten = builder.doRewrite(ctx);

        assertTrue(rewritten instanceof HybridQueryBuilder);
        assertNotSame("round 1 returns a marker, not the original", builder, rewritten);
    }

    public void testRequireSupportedTechniques_whenRrfPairing_thenExemptionKeyedOnShapeNotTechniqueNames() {
        // The score-ranker shape's rrf + rrf is exempt from classic's compatibility matrix, because that matrix keys on the
        // normalization technique and lists the three means — it describes the normalization-processor and cannot speak to
        // this pairing. The exemption has to stop there: a normalization-processor combining rrf-normalized scores by rrf
        // resolves to the same two technique names, but is a pairing classic rejects through that very matrix, so admitting
        // it would leave fused mode looser than classic.
        HybridQueryBuilder.requireSupportedTechniques(
            new FusionSpec(
                FusionSpec.Shape.SCORE_RANKER_PROCESSOR,
                FusionSpec.TECHNIQUE_RRF,
                FusionSpec.NORMALIZATION_RRF,
                FusionSpec.DEFAULT_RANK_CONSTANT,
                new float[0]
            )
        );

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> HybridQueryBuilder.requireSupportedTechniques(
                new FusionSpec(
                    FusionSpec.Shape.NORMALIZATION_PROCESSOR,
                    FusionSpec.TECHNIQUE_RRF,
                    FusionSpec.NORMALIZATION_RRF,
                    FusionSpec.DEFAULT_RANK_CONSTANT,
                    new float[0]
                )
            )
        );
        assertThat(e.getMessage(), containsString("does not support combination [rrf] with normalization [rrf]"));
        // Rejected by the matrix, so the message names what classic does allow for rrf normalization.
        assertThat(e.getMessage(), containsString("[arithmetic_mean, geometric_mean, harmonic_mean]"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenZScoreOrL2_thenSupported() {
        // The whole score-normalization family is wired with arithmetic_mean; these resolve and register the fan-out
        // rather than failing the gate.
        for (String normalization : List.of("z_score", "l2")) {
            initClusterUtilWithMaxResultWindow(10000);
            HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", normalization))));
            QueryCoordinatorContext ctx = coordinatorContextFor(builder);
            QueryBuilder rewritten = builder.doRewrite(ctx);
            assertNotSame("round 1 returns a marker for " + normalization, builder, rewritten);
        }
    }

    @SneakyThrows
    public void testDoRewriteFused_whenRrfRankConstantOutOfRange_thenFailsFast() {
        setUpClusterService();
        // The rank constant is resolved through the same shared validator classic uses, so fused mode rejects what the
        // score-ranker-processor rejects instead of fusing with an out-of-range constant.
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("combination", Map.of("technique", "rrf", "rank_constant", 0))));
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("rank constant must be in the interval between 1 and 10000"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenSupportedInlineConfig_thenRegistersAsyncAndReturnsMarker() {
        initClusterUtilWithMaxResultWindow(10000);
        // inline min_max + arithmetic_mean resolves and is supported → registers the leg MultiSearch async action and
        // returns a distinct marker builder (round 1). The marker still carries the fusion block.
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        QueryBuilder rewritten = builder.doRewrite(ctx);

        assertEquals("exactly one leg MultiSearch async action registered", 1, asyncRegistered.get());
        assertTrue(rewritten instanceof HybridQueryBuilder);
        assertNotSame("round 1 returns a marker, not the original", builder, rewritten);
        assertNotNull("marker carries the fusion block", ((HybridQueryBuilder) rewritten).fusion());
    }

    @SneakyThrows
    public void testDoRewriteFused_whenRound2SupplierUnset_thenMarkerWaits() {
        // Round-2 path: the marker returned by round 1 holds a supplier that is empty until the async action completes;
        // rewriting it again while the supplier is empty returns itself (waits) rather than erroring.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        doAnswer(invocation -> null).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        QueryBuilder marker = builder.doRewrite(ctx);
        QueryBuilder round2 = marker.rewrite(ctx);
        assertSame("supplier empty → marker waits (returns itself)", marker, round2);
    }

    @SneakyThrows
    public void testDoRewriteFused_whenRequestShapeIsUnsupported_thenRefusesBeforeTheFanOut() {
        // A refusal must cost less than the search it replaces: CandidateScope validates before registerAsyncAction, so
        // an unsupported request shape never burns a leg MultiSearch. terminate_after stands in for the whole
        // REJECTED set; the per-field messages are covered in CandidateScopeTests.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        SearchRequest searchRequest = new SearchRequest("test-index").source(new SearchSourceBuilder().query(builder).terminateAfter(100));
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));

        assertThat(e.getMessage(), containsString("does not support [terminate_after]"));
        assertEquals("the refusal must precede the leg fan-out", 0, asyncRegistered.get());
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWindowSizeInFusion_thenSupportedAndRegisters() {
        // A fusion block carrying window_size + supported techniques resolves and registers without error (the leg
        // request shape itself is asserted in CandidateScopeTests).
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder withWindow = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "window_size", 25))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(withWindow);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        withWindow.doRewrite(ctx);
        assertEquals(1, asyncRegistered.get());
    }

    /**
     * The cluster's minimum node version, which the fused rewrite reads before anything else about the request. Every
     * helper below stubs it: without it {@code getMinNodeVersion()} answers null on a mock and the guardrail NPEs.
     */
    private static void stubClusterMinVersion(final org.opensearch.cluster.ClusterState clusterState, final Version minNodeVersion) {
        org.opensearch.cluster.node.DiscoveryNodes nodes = mock(org.opensearch.cluster.node.DiscoveryNodes.class);
        when(clusterState.getNodes()).thenReturn(nodes);
        when(nodes.getMinNodeVersion()).thenReturn(minNodeVersion);
    }

    /** Initialize NeuralSearchClusterUtil with a cluster state that resolves NO pipeline (empty metadata, no default). */
    private void initClusterUtilWithNoPipeline() {
        org.opensearch.cluster.metadata.Metadata metadata = mock(org.opensearch.cluster.metadata.Metadata.class);
        org.opensearch.cluster.ClusterState clusterState = mock(org.opensearch.cluster.ClusterState.class);
        org.opensearch.cluster.service.ClusterService clusterService = mock(org.opensearch.cluster.service.ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(clusterState.getMetadata()).thenReturn(metadata);
        stubClusterMinVersion(clusterState, Version.CURRENT);
        org.opensearch.cluster.metadata.IndexNameExpressionResolver resolver = mock(
            org.opensearch.cluster.metadata.IndexNameExpressionResolver.class
        );
        // No concrete indices → resolveIndexDefaultPipelineId returns null → resolve() returns null.
        when(resolver.concreteIndices(any(org.opensearch.cluster.ClusterState.class), any(org.opensearch.action.IndicesRequest.class)))
            .thenReturn(new org.opensearch.core.index.Index[0]);
        org.opensearch.neuralsearch.util.NeuralSearchClusterTestUtils.stubFusedModeEnabled(clusterService);
        org.opensearch.neuralsearch.util.NeuralSearchClusterUtil.instance().initialize(clusterService, resolver);
    }

    @SneakyThrows
    public void testDoRewriteFused_whenNoResolvableConfig_thenFailsFast() {
        // fusion:{source: pipeline} but the cluster resolves no pipeline / no index default → fail fast at rewrite.
        initClusterUtilWithNoPipeline();
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("source", "pipeline")));
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("requires a normalization or score-ranker processor"));
        assertThat("the message must name the two ways out", e.getMessage(), containsString("Drop [source]"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenNoTechniqueKeysAndNoPipeline_thenFusesWithBuiltInDefaults() {
        // A fusion block naming neither a technique nor a source is the built-in-defaults form, not a pipeline read:
        // with no pipeline resolvable at all it still fans out, rather than failing fast. `window_size` is a neutral key
        // and does not turn the block into a delegation.
        for (Map<String, Object> fusion : List.<Map<String, Object>>of(Map.of(), Map.of("window_size", 25))) {
            initClusterUtilWithNoPipeline();
            HybridQueryBuilder builder = fusedBuilder(new HashMap<>(fusion));
            QueryCoordinatorContext ctx = coordinatorContextFor(builder);
            java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
            doAnswer(invocation -> {
                asyncRegistered.incrementAndGet();
                return null;
            }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

            QueryBuilder rewritten = builder.doRewrite(ctx);

            assertEquals("fusion " + fusion + " must fuse by the defaults, not resolve a pipeline", 1, asyncRegistered.get());
            assertTrue(rewritten instanceof HybridQueryBuilder);
            assertNotSame("round 1 returns a marker, not the original", builder, rewritten);
        }
    }

    /** An outer fused hybrid whose first leg is itself a fused hybrid taking its config from the pipeline. */
    private HybridQueryBuilder outerWithNestedFusedLeg() {
        HybridQueryBuilder nested = new HybridQueryBuilder();
        nested.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "inner-a"));
        nested.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "inner-b"));
        // fusion:{source: pipeline} → the one form that delegates, so the one form that needs projecting
        nested.fusion(new HashMap<>(Map.of("source", "pipeline")));
        HybridQueryBuilder outer = new HybridQueryBuilder();
        outer.add(nested);
        outer.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        outer.fusion(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        return outer;
    }

    @SneakyThrows
    public void testProjectResolvedConfigOntoLegs_projectsOnlyPipelineDelegatingFusedLegs() {
        FusionSpec resolved = new FusionSpec(
            FusionSpec.Shape.NORMALIZATION_PROCESSOR,
            FusionSpec.TECHNIQUE_ARITHMETIC_MEAN,
            FusionSpec.NORMALIZATION_MIN_MAX,
            60,
            new float[0]
        );

        // A fused leg that delegates to the pipeline is substituted by an equal-but-distinct copy carrying the config.
        List<QueryBuilder> legs = outerWithNestedFusedLeg().queries();
        List<QueryBuilder> projected = HybridQueryBuilder.projectResolvedConfigOntoLegs(legs, resolved);
        assertNotSame("a projectable leg forces a new list", legs, projected);
        assertNotSame("the fused leg is replaced by a copy", legs.get(0), projected.get(0));
        assertEquals("the copy is wire/equality-identical to the original leg", legs.get(0), projected.get(0));
        assertSame("non-hybrid legs are left alone", legs.get(1), projected.get(1));

        // Nothing to project: a technique-naming leg, a defaults-form (`fusion:{}`) leg — which configures itself, so it
        // must not inherit — and a plain leg all stay put, and the list is not copied.
        HybridQueryBuilder inlineNested = new HybridQueryBuilder();
        inlineNested.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "inner"));
        inlineNested.fusion(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        HybridQueryBuilder defaultsNested = new HybridQueryBuilder();
        defaultsNested.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "inner"));
        defaultsNested.fusion(new HashMap<>());
        List<QueryBuilder> noneProjectable = List.of(
            inlineNested,
            defaultsNested,
            QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
        );
        assertSame(
            "no projectable leg → the original list is reused",
            noneProjectable,
            HybridQueryBuilder.projectResolvedConfigOntoLegs(noneProjectable, resolved)
        );
    }

    @SneakyThrows
    public void testDoRewriteFused_whenNestedFusedLegOnPipelineDisabledLegRequest_thenInheritsResolvedConfig() {
        // The blocker: legs are fanned out with pipeline=_none so per-leg processors do not run, so a nested fused
        // hybrid could resolve no config from its own leg request and failed claiming the user had no pipeline.
        // Drive the REAL leg-request builder, then rewrite the nested leg exactly as the leg sub-search would.
        initClusterUtilWithNoPipeline();
        HybridQueryBuilder outer = outerWithNestedFusedLeg();
        SearchRequest userRequest = new SearchRequest("test-index").source(new SearchSourceBuilder().query(outer))
            .pipeline("norm-pipeline");
        FusionSpec resolved = new FusionSpec(
            FusionSpec.Shape.NORMALIZATION_PROCESSOR,
            FusionSpec.TECHNIQUE_ARITHMETIC_MEAN,
            FusionSpec.NORMALIZATION_MIN_MAX,
            60,
            new float[0]
        );

        SearchRequest legRequest = CandidateScope.from(userRequest)
            .newLegRequest(HybridQueryBuilder.projectResolvedConfigOntoLegs(outer.queries(), resolved).get(0), 10);
        assertEquals("leg sub-searches run with the search pipeline disabled", "_none", legRequest.pipeline());

        QueryCoordinatorContext legCtx = mock(QueryCoordinatorContext.class);
        when(legCtx.convertToCoordinatorContext()).thenReturn(legCtx);
        when(legCtx.getSearchRequest()).thenReturn(legRequest);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(legCtx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        QueryBuilder rewritten = legRequest.source().query().rewrite(legCtx);

        assertEquals("the nested fused leg fans out its own legs instead of failing", 1, asyncRegistered.get());
        assertTrue(rewritten instanceof HybridQueryBuilder);

        // Negative control: the same nested leg WITHOUT the projected config still cannot resolve, and now says why.
        SearchRequest unprojected = CandidateScope.from(userRequest).newLegRequest(outer.queries().get(0), 10);
        QueryCoordinatorContext bareCtx = mock(QueryCoordinatorContext.class);
        when(bareCtx.convertToCoordinatorContext()).thenReturn(bareCtx);
        when(bareCtx.getSearchRequest()).thenReturn(unprojected);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> unprojected.source().query().rewrite(bareCtx));
        assertThat(e.getMessage(), containsString("must not read from the pipeline"));
        assertThat(e.getMessage(), containsString("leg sub-search runs with the search pipeline disabled"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenSearchRequestNotResolvable_thenReturnsThis() {
        // If the coordinator context's request is not a SearchRequest, doRewriteFused is a no-op (returns itself).
        setUpClusterService();
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(mock(org.opensearch.action.IndicesRequest.class));
        assertSame(builder, builder.doRewrite(ctx));
    }

    /**
     * A MultiSearch item wrapping a SearchResponse whose hits carry the given (_id -> score) pairs. Each hit is given a
     * shard target, which is how a real coordinator-side hit gets its {@code _index} — fusion identifies a document by
     * {@code _index} plus {@code _id} and rejects a hit that carries no index.
     */
    /**
     * A union count round is the one {@code size: 0} search the fan-out issues ({@code CandidateScope#newUnionCountRequest});
     * every other search the client sees is a leg, run as its own search the moment it resolved.
     */
    private static boolean isCountRequest(final org.opensearch.action.search.SearchRequest request) {
        return Objects.nonNull(request) && Objects.nonNull(request.source()) && request.source().size() == 0;
    }

    /**
     * Answers each leg search, in dispatch order, with the matching item of {@code legs} — the response, or the failure a
     * failed item carries — and returns the leg requests as they were dispatched. Dispatch order is leg order here: the legs
     * resolve synchronously in these tests, so each is run as soon as the loop reaches it. Count-round searches are left to
     * their own stub ({@link #isCountRequest}).
     */
    private List<SearchRequest> answerLegSearchesFrom(
        final org.opensearch.transport.client.Client client,
        final org.opensearch.action.search.MultiSearchResponse legs
    ) {
        List<SearchRequest> dispatched = new ArrayList<>();
        doAnswer(invocation -> {
            SearchRequest request = invocation.getArgument(0);
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> listener = invocation.getArgument(1);
            org.opensearch.action.search.MultiSearchResponse.Item item = legs.getResponses()[dispatched.size()];
            dispatched.add(request);
            if (item.isFailure()) {
                listener.onFailure(item.getFailure());
            } else {
                listener.onResponse(item.getResponse());
            }
            return null;
        }).when(client)
            .search(org.mockito.ArgumentMatchers.argThat(request -> isCountRequest(request) == false), org.mockito.ArgumentMatchers.any());
        return dispatched;
    }

    /** Records each leg search as dispatched and never answers it: for a test about what the legs are dispatched as. */
    private List<SearchRequest> recordLegSearches(final org.opensearch.transport.client.Client client) {
        List<SearchRequest> dispatched = new ArrayList<>();
        doAnswer(invocation -> {
            dispatched.add(invocation.getArgument(0));
            return null;
        }).when(client).search(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        return dispatched;
    }

    private org.opensearch.action.search.MultiSearchResponse.Item legItem(Map<String, Float> idToScore) {
        return legItem(idToScore, null);
    }

    /** The same, with every hit carrying the leg's own explanation, as a leg run with {@code explain: true} returns. */
    private org.opensearch.action.search.MultiSearchResponse.Item explainedLegItem(Map<String, Float> idToScore) {
        org.opensearch.action.search.MultiSearchResponse.Item item = legItem(idToScore, null);
        for (org.opensearch.search.SearchHit hit : item.getResponse().getHits().getHits()) {
            hit.explanation(org.apache.lucene.search.Explanation.match(hit.getScore(), "leg raw score"));
        }
        return item;
    }

    /** The same, carrying a profile section, as a leg run with {@code profile: true} does. */
    private org.opensearch.action.search.MultiSearchResponse.Item legItem(
        Map<String, Float> idToScore,
        org.opensearch.search.profile.SearchProfileShardResults profile
    ) {
        org.opensearch.search.SearchHit[] hits = new org.opensearch.search.SearchHit[idToScore.size()];
        int i = 0;
        for (Map.Entry<String, Float> e : idToScore.entrySet()) {
            org.opensearch.search.SearchHit hit = new org.opensearch.search.SearchHit(i, e.getKey(), Map.of(), Map.of());
            hit.score(e.getValue());
            hit.shard(
                new org.opensearch.search.SearchShardTarget(
                    "node-1",
                    new org.opensearch.core.index.shard.ShardId(new Index("test-index", "test-index-uuid"), 0),
                    null,
                    org.opensearch.action.OriginalIndices.NONE
                )
            );
            hits[i++] = hit;
        }
        org.opensearch.search.SearchHits searchHits = new org.opensearch.search.SearchHits(
            hits,
            new org.apache.lucene.search.TotalHits(hits.length, org.apache.lucene.search.TotalHits.Relation.EQUAL_TO),
            1.0f
        );
        org.opensearch.action.search.SearchResponseSections sections = new org.opensearch.action.search.SearchResponseSections(
            searchHits,
            null,
            null,
            false,
            false,
            profile,
            0
        );
        org.opensearch.action.search.SearchResponse response = new org.opensearch.action.search.SearchResponse(
            sections,
            null,
            1,
            1,
            0,
            10,
            null,
            null
        );
        return new org.opensearch.action.search.MultiSearchResponse.Item(response, null);
    }

    /** A leg item carrying a {@code hits.total}, as a leg asked to count to a threshold returns. */
    private org.opensearch.action.search.MultiSearchResponse.Item countedLegItem(Map<String, Float> idToScore, long total) {
        org.opensearch.action.search.MultiSearchResponse.Item item = legItem(idToScore);
        org.opensearch.search.SearchHits hits = new org.opensearch.search.SearchHits(
            item.getResponse().getHits().getHits(),
            new org.apache.lucene.search.TotalHits(total, org.apache.lucene.search.TotalHits.Relation.EQUAL_TO),
            1.0f
        );
        org.opensearch.action.search.SearchResponseSections sections = new org.opensearch.action.search.SearchResponseSections(
            hits,
            null,
            null,
            false,
            false,
            null,
            0
        );
        return new org.opensearch.action.search.MultiSearchResponse.Item(
            new org.opensearch.action.search.SearchResponse(
                sections,
                null,
                1,
                1,
                0,
                10,
                org.opensearch.action.search.ShardSearchFailure.EMPTY_ARRAY,
                null
            ),
            null
        );
    }

    /**
     * A count-round response: {@code size: 0}, one total, and the shard bookkeeping the caller checks. {@code shardFailures}
     * and {@code missingShards} are separate on purpose — core reports a failed shard in the failure array but an
     * <em>unavailable</em> one only as a gap in {@code successfulShards}, and both understate the count.
     */
    private org.opensearch.action.search.SearchResponse countResponse(
        long total,
        int shardFailures,
        int missingShards,
        boolean timedOut,
        Boolean earlyTerm
    ) {
        org.opensearch.search.SearchHits hits = new org.opensearch.search.SearchHits(
            new org.opensearch.search.SearchHit[0],
            new org.apache.lucene.search.TotalHits(total, org.apache.lucene.search.TotalHits.Relation.EQUAL_TO),
            0.0f
        );
        org.opensearch.action.search.SearchResponseSections sections = new org.opensearch.action.search.SearchResponseSections(
            hits,
            null,
            null,
            timedOut,
            earlyTerm,
            null,
            0
        );
        org.opensearch.action.search.ShardSearchFailure[] failures = new org.opensearch.action.search.ShardSearchFailure[shardFailures];
        for (int i = 0; i < shardFailures; i++) {
            failures[i] = new org.opensearch.action.search.ShardSearchFailure(new IllegalStateException("shard " + i + " failed"));
        }
        return new org.opensearch.action.search.SearchResponse(sections, null, 4, 4 - shardFailures - missingShards, 0, 10, failures, null);
    }

    /**
     * Drive the fused rewrite to the point where the lazy union count is issued, and hand the count whatever
     * {@code countAnswer} says: a {@link org.opensearch.action.search.SearchResponse} to answer with, an
     * {@link Exception} to fail with, or {@code null} to assert the count was never issued at all. Returns the
     * {@code hits.total} the rewrite published, and records the count request it built.
     */
    @SneakyThrows
    private org.apache.lucene.search.TotalHits runFusedWithCount(
        Object countAnswer,
        java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequestOut
    ) {
        return runFusedWithCount(countAnswer, countRequestOut, 3);
    }

    @SneakyThrows
    private org.apache.lucene.search.TotalHits runFusedWithCount(
        Object countAnswer,
        java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequestOut,
        int size
    ) {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        // The count round is only issued when the fast path is ARMED (measured: un-armed it is a third serial round that
        // costs more than the Tail it would drop), and arming needs a fusedHitsConsumer as well as the totals consumer.
        java.util.concurrent.atomic.AtomicReference<org.opensearch.search.SearchHits> assembled =
            new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusedHitsConsumer(assembled::set);
        // The totals consumer is what permits dropping the Tail at all, and so what arms the legs to count.
        java.util.concurrent.atomic.AtomicReference<org.apache.lucene.search.TotalHits> published =
            new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicInteger fusions = new java.util.concurrent.atomic.AtomicInteger();
        builder.fusedTotalHitsConsumer(total -> {
            fusions.incrementAndGet();
            published.set(total);
        });
        // The default size of 3 is not incidental: the count is only issued when the requested page fits inside what the
        // legs ranked, and these two legs fuse to 3 documents. A larger size is how the negative control makes the gate
        // refuse -- the count is then never issued at all, rather than issued and discarded.
        // _source: false prices the extra fetch volume at 0 bytes, so the learned fetch gate passes any budget and the
        // request ARMS deterministically. Without it the estimate is unobserved (the gate learns per _source shape per
        // coordinator node), the request is un-armed, and the count round is not issued at all.
        SearchRequest searchRequest = new SearchRequest("test-index").source(
            new SearchSourceBuilder().size(size).fetchSource(false).query(builder)
        );
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);

        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        builder.doRewrite(ctx);
        assertNotNull(captured.get());

        // Both legs come back exact and far below the default 10 000 threshold, which is what makes the union countable.
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                countedLegItem(Map.of("1", 0.9f, "2", 0.5f), 40),
                countedLegItem(Map.of("2", 0.8f, "3", 0.4f), 20) },
            10L
        );
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        answerLegSearchesFrom(client, msResponse);
        doAnswer(invocation -> {
            countRequestOut.set(invocation.getArgument(0));
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            if (Objects.isNull(countAnswer)) {
                // Null asks for the negative control: reaching here at all is the failure, because the gate was supposed
                // to refuse before anything was dispatched.
                fail("no count round should have been issued for this request");
            } else if (countAnswer instanceof Exception) {
                l.onFailure((Exception) countAnswer);
            } else {
                l.onResponse((org.opensearch.action.search.SearchResponse) countAnswer);
            }
            return null;
        }).when(client)
            .search(org.mockito.ArgumentMatchers.argThat(HybridQueryBuilderTests::isCountRequest), org.mockito.ArgumentMatchers.any());

        // Counters rather than flags: the core change is a new conditional async hop, so exactly-once is the property worth
        // pinning. The cross-branch half is already covered by failing on the branch not expected; this covers the rest.
        java.util.concurrent.atomic.AtomicInteger notified = new java.util.concurrent.atomic.AtomicInteger();
        captured.get()
            .accept(client, org.opensearch.core.action.ActionListener.wrap(r -> notified.incrementAndGet(), e -> fail(e.getMessage())));
        assertEquals("the rewrite listener must be notified exactly once, whatever the count did", 1, notified.get());
        assertEquals("and the fused query must be published exactly once", 1, fusions.get());
        if (Objects.isNull(countAnswer)) {
            // Belt and braces alongside the fail() in the stub: this catches a dispatch that happened on another thread or
            // with a listener the stub did not invoke.
            verify(client, never()).search(
                org.mockito.ArgumentMatchers.argThat(HybridQueryBuilderTests::isCountRequest),
                org.mockito.ArgumentMatchers.any()
            );
        }
        // Which object carries the total depends on the path the request took, and both are the same number. Armed and
        // settled, buildFusedResult assembles the page and deliberately tells the totals consumer null, because the page
        // carries its own total; un-armed (or refused) the consumer is what reports it.
        org.opensearch.search.SearchHits page = assembled.get();
        return Objects.nonNull(page) && Objects.nonNull(page.getTotalHits()) ? page.getTotalHits() : published.get();
    }

    /**
     * A {@code neural} leg short of the window, on an <b>un-armed</b> request. {@code legInTailForm} replaces such a leg
     * with an ids clause, so the Tail walks no graph (and runs no second inference) for it — and un-armed, round 2 runs
     * regardless, so the count would be a third round buying only that ids lookup. Refused. This is the default shape,
     * since a {@code neural} leg's default {@code k} is far below the default window of 100. This request is un-armed
     * because it sets only {@code fusedTotalHitsConsumer}; arming also needs {@code fusedHitsConsumer}.
     *
     * <p>No mapping is resolved either way: dense vs sparse stopped mattering when the overlap aggregation went, and the
     * test asserts no leg carries one.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenAnUnarmedNeuralLegIsShortOfTheWindow_thenTheCountIsRefused() {
        initClusterUtilWithMaxResultWindow(10000);
        stubNeuralInference();
        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(NeuralQueryBuilder.builder().fieldName("embedding").queryText("hello").modelId("m1").build());
        builder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        builder.fusion(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        java.util.concurrent.atomic.AtomicReference<org.apache.lucene.search.TotalHits> published =
            new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusedTotalHitsConsumer(published::set);
        SearchRequest searchRequest = new SearchRequest("test-index").source(new SearchSourceBuilder().size(3).query(builder));
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        builder.doRewrite(ctx);

        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                countedLegItem(Map.of("1", 0.9f, "2", 0.5f), 40),
                countedLegItem(Map.of("2", 0.8f, "3", 0.4f), 20) },
            10L
        );
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        List<SearchRequest> legSearches = answerLegSearchesFrom(client, msResponse);
        java.util.concurrent.atomic.AtomicBoolean counted = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequest =
            new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            counted.set(true);
            countRequest.set(invocation.getArgument(0));
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            l.onResponse(countResponse(55, 0, 0, false, null));
            return null;
        }).when(client)
            .search(org.mockito.ArgumentMatchers.argThat(HybridQueryBuilderTests::isCountRequest), org.mockito.ArgumentMatchers.any());

        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));

        assertTrue(done.get());
        // The neural leg returned 2 hits against the default window of 100, so the Tail would have materialized it.
        assertFalse("a neural leg short of the window must not be re-executed by the count round", counted.get());
        assertNull("no count ran, so the Tail counts and nothing is published", published.get());
        // And no leg carries an aggregation any more -- that mechanism is gone, so nothing is attached speculatively.
        for (SearchRequest leg : legSearches) {
            assertNull("no leg carries an overlap aggregation", leg.source().aggregations());
        }
    }

    /**
     * The other arm: a {@code neural} leg the window truncated is kept verbatim by the Tail, so the count re-executes
     * exactly what round 2 would have and costs no extra graph walk. It goes into the disjunction as the real query — in
     * the RESOLVED form the fan-out ran, a {@code neural_knn} carrying the vector the leg inferred once before the fan-out
     * (see {@code FusedLegResolver}), so neither the count nor the Tail can call the model again. Unlike the case above this
     * holds whether or not the request armed.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenANeuralLegFilledTheWindow_thenTheCountRoundServesIt() {
        initClusterUtilWithMaxResultWindow(10000);
        MLCommonsClientAccessor mlClient = stubNeuralInference();
        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(NeuralQueryBuilder.builder().fieldName("embedding").queryText("hello").modelId("m1").build());
        builder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        builder.fusion(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        java.util.concurrent.atomic.AtomicReference<org.apache.lucene.search.TotalHits> published =
            new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusedTotalHitsConsumer(published::set);
        // The count round only runs when the fast path is ARMED, so this test has to arm: a hits consumer, and _source:false
        // so the learned fetch gate prices the extra volume at 0 bytes and passes any budget.
        java.util.concurrent.atomic.AtomicReference<org.opensearch.search.SearchHits> assembled =
            new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusedHitsConsumer(assembled::set);
        SearchRequest searchRequest = new SearchRequest("test-index").source(
            new SearchSourceBuilder().size(3).fetchSource(false).query(builder)
        );
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        builder.doRewrite(ctx);

        // The neural leg fills the default window of 100; the lexical leg stays short, which is fine -- a lexical leg is
        // re-executed by the Tail whatever its size, so it is never the reason to refuse.
        Map<String, Float> filled = new java.util.LinkedHashMap<>();
        for (int i = 0; i < 100; i++) {
            filled.put("n" + i, 1.0f - i / 1000.0f);
        }
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                countedLegItem(filled, 4000),
                countedLegItem(Map.of("2", 0.8f, "3", 0.4f), 20) },
            10L
        );
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        answerLegSearchesFrom(client, msResponse);
        java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequest =
            new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            countRequest.set(invocation.getArgument(0));
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            l.onResponse(countResponse(4055, 0, 0, false, null));
            return null;
        }).when(client)
            .search(org.mockito.ArgumentMatchers.argThat(HybridQueryBuilderTests::isCountRequest), org.mockito.ArgumentMatchers.any());

        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));

        assertTrue(done.get());
        assertNotNull("a neural leg the window truncated is counted: the Tail would have re-executed it too", countRequest.get());
        org.opensearch.search.SearchHits page = assembled.get();
        org.apache.lucene.search.TotalHits reported = Objects.nonNull(page) && Objects.nonNull(page.getTotalHits())
            ? page.getTotalHits()
            : published.get();
        assertEquals("what core counted is what the response reports", 4055L, reported.value());
        org.opensearch.index.query.BoolQueryBuilder disjunction = (org.opensearch.index.query.BoolQueryBuilder) countRequest.get()
            .source()
            .query();
        assertEquals(2, disjunction.should().size());
        assertEquals(
            "the count carries the leg as the fan-out ran it: resolved, with its vector, so re-executing it is a graph walk",
            NeuralKNNQueryBuilder.NAME,
            disjunction.should().get(0).getWriteableName()
        );
        verify(mlClient, times(1)).inferenceSentencesMap(any(), any());
    }

    /**
     * Radial legs ({@code max_distance}/{@code min_score}, no {@code k}) that filled the window go into the count's
     * disjunction as the very builders the fan-out ran. Each was resolved against its leg request, so k-NN sized it at the
     * window: not at the page (3), and not left unsized as the count's own {@code size: 0} would leave it. The count is
     * therefore over the same window-bounded match sets as the Tail.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenRadialLegsFilledTheWindow_thenTheCountCarriesThemSizedAtTheWindow() {
        initClusterUtilWithMaxResultWindow(10000);
        stubNeuralInference();
        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(KNNQueryBuilder.builder().fieldName(VECTOR_FIELD_NAME).vector(new float[] { 1f, 2f, 3f }).maxDistance(1.5f).build());
        builder.add(NeuralQueryBuilder.builder().fieldName("embedding").queryText("hello").modelId("m1").minScore(0.5f).build());
        builder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        builder.fusion(
            new HashMap<>(
                Map.of(
                    "window_size",
                    4,
                    "normalization",
                    Map.of("technique", "min_max"),
                    "combination",
                    Map.of("technique", "arithmetic_mean")
                )
            )
        );
        // Armed, as the count round needs: a hits consumer beside the totals one, and _source:false for the fetch gate.
        builder.fusedTotalHitsConsumer(total -> {});
        builder.fusedHitsConsumer(hits -> {});
        SearchRequest searchRequest = new SearchRequest("test-index").source(
            new SearchSourceBuilder().size(3).fetchSource(false).query(builder)
        );
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        builder.doRewrite(ctx);

        // Both radial legs fill the window of 4; the lexical leg stays short, which never refuses the count.
        Map<String, Float> filled = new java.util.LinkedHashMap<>();
        for (int i = 0; i < 4; i++) {
            filled.put("n" + i, 0.9f - i / 10.0f);
        }
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                countedLegItem(filled, 4),
                countedLegItem(filled, 4),
                countedLegItem(Map.of("2", 0.8f, "3", 0.4f), 20) },
            10L
        );
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        List<SearchRequest> legSearches = answerLegSearchesFrom(client, msResponse);
        java.util.concurrent.atomic.AtomicReference<SearchRequest> countRequest = new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            countRequest.set(invocation.getArgument(0));
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            l.onResponse(countResponse(24, 0, 0, false, null));
            return null;
        }).when(client)
            .search(org.mockito.ArgumentMatchers.argThat(HybridQueryBuilderTests::isCountRequest), org.mockito.ArgumentMatchers.any());

        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));

        assertTrue(done.get());
        assertNotNull("both radial legs filled the window, so the count round is issued", countRequest.get());
        List<QueryBuilder> disjunction = ((BoolQueryBuilder) countRequest.get().source().query()).should();
        assertSame("the count carries the radial knn leg the fan-out ran", legSearches.get(0).source().query(), disjunction.get(0));
        assertEquals("sized at the window", Integer.valueOf(4), ((KNNQueryBuilder) disjunction.get(0)).getSize());
        assertSame("and the radial neural leg, resolved", legSearches.get(1).source().query(), disjunction.get(1));
        assertEquals(
            "sized at the window too",
            Integer.valueOf(4),
            ((NeuralKNNQueryBuilder) disjunction.get(1)).getKnnQueryBuilder().getSize()
        );
    }

    /**
     * The model is called once for the whole rewrite: the leg is resolved ahead of the fan-out, and the stub above answers
     * exactly one inference. Shared by the tests with a real {@code neural} leg; a second call would surface as a second
     * answer and, in the filled-window test, as a second {@code inferenceSentencesMap} invocation.
     */
    private MLCommonsClientAccessor stubNeuralInference() {
        MLCommonsClientAccessor mlClient = mock(MLCommonsClientAccessor.class);
        doAnswer(invocation -> {
            org.opensearch.core.action.ActionListener<List<Number>> listener = invocation.getArgument(1);
            listener.onResponse(List.of(1.0f, 2.0f, 3.0f));
            return null;
        }).when(mlClient).inferenceSentencesMap(any(), any());
        NeuralQueryBuilder.initialize(mlClient);
        return mlClient;
    }

    /**
     * The wiring-level negative control: when the gate refuses, no search must be dispatched at all. Every other test in
     * this group proves the count ran; none proved the converse, so a gate that leaked would have gone unnoticed. Uses the
     * {@code null} {@code countAnswer} mode the helper advertises, which had no caller.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenTheGateRefuses_thenNoCountSearchIsDispatched() {
        java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequest =
            new java.util.concurrent.atomic.AtomicReference<>();

        // A page beyond what the legs ranked: these two legs fuse to 3 documents, and a size of 50 cannot be served from
        // them, so unionCountRequest refuses before anything is issued.
        org.apache.lucene.search.TotalHits published = runFusedWithCount(null, countRequest, 50);

        assertNull("the gate refused, so no count request was ever built", countRequest.get());
        assertNull("and nothing was published: round 2 keeps its Tail and counts for itself", published);
    }

    @SneakyThrows
    public void testDoRewriteFused_whenLegsAreLexicalOnly_thenOneCountRoundSettlesTheTotal() {
        java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequest =
            new java.util.concurrent.atomic.AtomicReference<>();

        org.apache.lucene.search.TotalHits published = runFusedWithCount(countResponse(55, 0, 0, false, null), countRequest);

        assertNotNull("a count round must have been issued for two lexical legs below the threshold", countRequest.get());
        assertEquals("what core counted is what the response reports", 55L, published.value());
        assertEquals(org.apache.lucene.search.TotalHits.Relation.EQUAL_TO, published.relation());
        // The count itself: size 0, no fetch, the legs' disjunction, counted to the request's own threshold.
        assertEquals(0, countRequest.get().source().size());
        assertFalse(countRequest.get().source().fetchSource().fetchSource());
        assertEquals(Integer.valueOf(10000), countRequest.get().source().trackTotalHitsUpTo());
        assertTrue(countRequest.get().source().query() instanceof org.opensearch.index.query.BoolQueryBuilder);
        org.opensearch.index.query.BoolQueryBuilder disjunction = (org.opensearch.index.query.BoolQueryBuilder) countRequest.get()
            .source()
            .query();
        assertEquals(2, disjunction.should().size());
        assertEquals("1", disjunction.minimumShouldMatch());
        assertNull("no aggregation: counting this way is what avoids one", countRequest.get().source().aggregations());
    }

    /**
     * A count that did not see every shard, or stopped early, understates the union — and an understated
     * {@code hits.total} is worse than a slower request, because round 2 would have counted it correctly. Each of the three
     * incompleteness signals has to reject the count on its own.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenTheCountRoundIsIncomplete_thenItsTotalIsNotUsed() {
        for (org.opensearch.action.search.SearchResponse incomplete : List.of(
            countResponse(55, 1, 0, false, null),         // a shard failed outright
            countResponse(55, 0, 1, false, null),         // a shard was never reached: zero failures, understated total
            countResponse(55, 0, 0, true, null),          // timed out
            countResponse(55, 0, 0, false, Boolean.TRUE)  // terminated early
        )) {
            java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequest =
                new java.util.concurrent.atomic.AtomicReference<>();

            org.apache.lucene.search.TotalHits published = runFusedWithCount(incomplete, countRequest);

            assertNotNull("the count was still issued", countRequest.get());
            assertNull("an incomplete count is discarded and round 2 counts the union itself", published);
        }
    }

    /**
     * A failure while finishing after the count must surface as a request failure, not be swallowed. The count's own
     * failure is recovered from — round 2 counts the union itself — but if fusion then throws, that is a real error and the
     * rewrite's listener has to see it. Asserted on <b>both</b> continuations, because they catch separately: the one that
     * runs when the count answered, and the one that runs when it failed. Forced here by a leg hit with no shard target,
     * which fusion rejects because it cannot tell which index the document came from.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenFusionThrowsAfterTheCount_thenTheRequestFailsOnEitherContinuation() {
        for (boolean countSucceeds : new boolean[] { true, false }) {
            assertFusionFailureSurfaces(countSucceeds);
        }
    }

    @SneakyThrows
    private void assertFusionFailureSurfaces(boolean countSucceeds) {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        builder.fusedTotalHitsConsumer(total -> {});
        SearchRequest searchRequest = new SearchRequest("test-index").source(new SearchSourceBuilder().size(3).query(builder));
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        builder.doRewrite(ctx);

        // Leg 0 counts, so the count round is issued; leg 1's hit carries no shard target, so fusion throws afterwards.
        org.opensearch.search.SearchHit orphan = new org.opensearch.search.SearchHit(0, "9", Map.of(), Map.of());
        orphan.score(0.7f);
        org.opensearch.search.SearchHits orphanHits = new org.opensearch.search.SearchHits(
            new org.opensearch.search.SearchHit[] { orphan },
            new org.apache.lucene.search.TotalHits(20, org.apache.lucene.search.TotalHits.Relation.EQUAL_TO),
            1.0f
        );
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                countedLegItem(Map.of("1", 0.9f), 40),
                new org.opensearch.action.search.MultiSearchResponse.Item(
                    new org.opensearch.action.search.SearchResponse(
                        new org.opensearch.action.search.SearchResponseSections(orphanHits, null, null, false, false, null, 0),
                        null,
                        1,
                        1,
                        0,
                        10,
                        org.opensearch.action.search.ShardSearchFailure.EMPTY_ARRAY,
                        null
                    ),
                    null
                ) },
            10L
        );
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        answerLegSearchesFrom(client, msResponse);
        doAnswer(invocation -> {
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            if (countSucceeds) {
                l.onResponse(countResponse(55, 0, 0, false, null));
            } else {
                l.onFailure(new IllegalStateException("count rejected"));
            }
            return null;
        }).when(client)
            .search(org.mockito.ArgumentMatchers.argThat(HybridQueryBuilderTests::isCountRequest), org.mockito.ArgumentMatchers.any());

        java.util.concurrent.atomic.AtomicReference<Exception> failure = new java.util.concurrent.atomic.AtomicReference<>();
        captured.get()
            .accept(client, org.opensearch.core.action.ActionListener.wrap(r -> fail("fusion should not have succeeded"), failure::set));

        assertNotNull(
            "the fusion failure has to reach the listener, not be swallowed (count succeeded: " + countSucceeds + ")",
            failure.get()
        );
    }

    @SneakyThrows
    public void testDoRewriteFused_whenTheCountRoundFails_thenTheRequestStillSucceedsWithRoundTwo() {
        java.util.concurrent.atomic.AtomicReference<org.opensearch.action.search.SearchRequest> countRequest =
            new java.util.concurrent.atomic.AtomicReference<>();

        // The count is an optimization, never a result the response needs: a failure must not fail a request whose legs
        // all succeeded. runFusedWithCount fails the test if the rewrite's listener sees an error.
        org.apache.lucene.search.TotalHits published = runFusedWithCount(
            new org.opensearch.OpenSearchStatusException("count rejected", org.opensearch.core.rest.RestStatus.TOO_MANY_REQUESTS),
            countRequest
        );

        assertNotNull(countRequest.get());
        assertNull("nothing derived, so round 2 keeps its Tail exactly as before this optimization existed", published);
    }

    @SneakyThrows
    public void testDoRewriteFused_endToEnd_asyncActionProducesFusedQuery() {
        // Drives the full round-1 → round-2 lifecycle: capture the registered async action, run it with a mock client
        // that returns a fake per-leg MultiSearchResponse, and confirm the marker's supplier then yields the fused
        // HybridFusionQueryBuilder (exercises the registerAsyncAction lambda body: resolveAndRun + buildFusedQuery).
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        // Capture the async action registered in round 1.
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        QueryBuilder marker = builder.doRewrite(ctx);
        assertTrue(marker instanceof HybridQueryBuilder);
        assertNotNull("an async action must have been registered", captured.get());

        // Mock client: each leg search is answered from a two-leg fake response, in leg order.
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                legItem(Map.of("1", 0.9f, "2", 0.5f)),
                legItem(Map.of("2", 0.8f, "3", 0.4f)) },
            10L
        );
        answerLegSearchesFrom(client, msResponse);

        // Run the captured async action; its inner listener sets the fused query on the marker's SetOnce.
        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));
        assertTrue("async action should complete", done.get());

        // Round 2: rewriting the marker now yields the self-erased fused query.
        QueryBuilder fused = marker.rewrite(ctx);
        assertTrue("round 2 returns the fused HybridFusionQueryBuilder", fused instanceof HybridFusionQueryBuilder);
    }

    /**
     * With a leg-profile consumer attached, the fan-out has to do two things the unprofiled path does not: run each leg
     * with {@code profile: true}, and hand each leg's tree over keyed by that leg's own index.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenLegProfileConsumerAttached_thenLegsRunProfiledAndPublishTheirTrees() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        Map<Integer, Map<String, org.opensearch.search.profile.ProfileShardResult>> published = new HashMap<>();
        builder.legProfileConsumer(published::put);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        builder.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                legItem(Map.of("1", 0.9f, "2", 0.5f), legProfile("leg-0-node")),
                legItem(Map.of("2", 0.8f, "3", 0.4f), legProfile("leg-1-node")) },
            10L
        );
        List<SearchRequest> legRequests = answerLegSearchesFrom(client, msResponse);

        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));
        assertTrue("async action should complete", done.get());

        for (SearchRequest legRequest : legRequests) {
            assertTrue("a leg has to run profiled for there to be a tree to publish", legRequest.source().profile());
        }
        assertEquals("every leg that answered publishes, keyed by its own index", Set.of(0, 1), published.keySet());
        assertEquals(Set.of("leg-0-node"), published.get(0).keySet());
        assertEquals(Set.of("leg-1-node"), published.get(1).keySet());
    }

    /**
     * The {@code explain} counterpart, and the same two obligations: with a consumer attached the legs have to run
     * explained, and what the fan-out collected has to be published — but only once the fused query is built, since what
     * the tree describes has to be what round 2 will rank.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenExplanationConsumerAttached_thenLegsRunExplainedAndPublishTheirBreakdowns() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        java.util.concurrent.atomic.AtomicReference<org.opensearch.neuralsearch.search.explain.FusedDocExplanations> published =
            new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusedExplanationConsumer(published::set);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        builder.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                explainedLegItem(Map.of("1", 0.9f, "2", 0.5f)),
                explainedLegItem(Map.of("2", 0.8f, "3", 0.4f)) },
            10L
        );
        List<SearchRequest> legRequests = answerLegSearchesFrom(client, msResponse);

        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));
        assertTrue("async action should complete", done.get());

        for (SearchRequest legRequest : legRequests) {
            assertEquals("a leg has to run explained for there to be a breakdown to publish", Boolean.TRUE, legRequest.source().explain());
        }
        assertNotNull("the collector is published once the window is final", published.get());
        assertFalse(published.get().isEmpty());
        assertNotNull(
            "and it describes a document the legs actually ranked",
            published.get()
                .explain(org.opensearch.neuralsearch.search.explain.FusedDocExplanations.documentKey("test-index", "2", 0), Float.NaN)
        );
    }

    /**
     * With no consumer attached — every request that did not ask to be explained — the legs stay unexplained and nothing is
     * published, so the collector the rewrite always constructs is simply discarded.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenNoExplanationConsumerAttached_thenLegsRunUnexplained() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        builder.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        List<SearchRequest> legRequests = answerLegSearchesFrom(
            client,
            new org.opensearch.action.search.MultiSearchResponse(
                new org.opensearch.action.search.MultiSearchResponse.Item[] { legItem(Map.of("1", 0.9f)), legItem(Map.of("2", 0.8f)) },
                10L
            )
        );

        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));

        assertTrue(done.get());
        assertNull("no consumer, so no leg pays explanation's per-hit cost", legRequests.get(0).source().explain());
    }

    /**
     * A leg that failed has no response to read a tree off, so it publishes nothing. The request fails on it regardless,
     * in the {@code buildFusedQuery} call right after — the skip is there so collecting profiles is not what fails it.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenALegFails_thenOnlyTheLegsThatAnsweredPublish() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        Map<Integer, Map<String, org.opensearch.search.profile.ProfileShardResult>> published = new HashMap<>();
        builder.legProfileConsumer(published::put);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        builder.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                legItem(Map.of("1", 0.9f), legProfile("leg-0-node")),
                new org.opensearch.action.search.MultiSearchResponse.Item(null, new IllegalStateException("leg is down")) },
            10L
        );
        answerLegSearchesFrom(client, msResponse);

        java.util.concurrent.atomic.AtomicReference<Exception> failure = new java.util.concurrent.atomic.AtomicReference<>();
        captured.get()
            .accept(client, org.opensearch.core.action.ActionListener.wrap(r -> fail("a failed leg must fail the request"), failure::set));

        assertNotNull("the request fails on the failed leg", failure.get());
        assertEquals("the failed leg publishes nothing", Set.of(0), published.keySet());
    }

    /**
     * The coordinator's own spans, published once the fused query is built. This is the only account of the fan-out and the
     * fusion: core creates the request's {@code SearchTimeProvider} before the rewrite, so the work is inside {@code took}
     * but inside no {@code phase_took} phase and on no shard.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenFusionTimingConsumerAttached_thenCoordinatorSpansArePublished() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(
                Map.of(
                    "normalization",
                    Map.of("technique", "min_max"),
                    "combination",
                    Map.of("technique", "arithmetic_mean"),
                    "window_size",
                    7
                )
            )
        );
        java.util.concurrent.atomic.AtomicReference<org.opensearch.neuralsearch.search.profile.FusedCoordinatorTimings> published =
            new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusionTimingConsumer(published::set);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        builder.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                legItem(Map.of("1", 0.9f, "2", 0.5f)),
                legItem(Map.of("2", 0.8f, "3", 0.4f)) },
            10L
        );
        answerLegSearchesFrom(client, msResponse);

        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));
        assertTrue("async action should complete", done.get());

        org.opensearch.neuralsearch.search.profile.FusedCoordinatorTimings timings = published.get();
        assertNotNull("the coordinator's spans have to reach the merger for the entry to exist", timings);
        assertEquals("the window the legs were asked for", 7, timings.windowSize());
        assertEquals("three distinct ids survive fusion of {1,2} and {2,3}", 3, timings.rankedDocs());
        assertTrue("a request that does not cap track_total_hits needs the Tail", timings.tailBuilt());
        assertEquals("min_max", timings.normalizationTechnique());
        assertEquals("arithmetic_mean", timings.combinationTechnique());
        assertEquals(
            "one debug entry per leg that answered",
            List.of(
                Map.of("leg", 0, "took_in_millis", 10L, "hits", 2, "timed_out", false),
                Map.of("leg", 1, "took_in_millis", 10L, "hits", 2, "timed_out", false)
            ),
            timings.legs()
        );
        // Wall-clock spans, so only their shape is assertable: every phase is closed (measured, hence positive) and the
        // subtotals are the sums the profile entry reports as the collector time and the node time.
        assertTrue("the fan-out build is measured", timings.fanOutBuildNanos() > 0);
        assertTrue("the fan-out wait is measured", timings.fanOutWaitNanos() > 0);
        assertTrue("the substitute build is measured", timings.substituteBuildNanos() > 0);
        assertEquals(
            timings.windowMergeNanos() + timings.fuseScoresNanos() + timings.rankWindowNanos() + timings.substituteBuildNanos(),
            timings.fusionNanos()
        );
        assertEquals(
            timings.legsResolveWaitNanos() + timings.fanOutBuildNanos() + timings.fanOutWaitNanos() + timings.fusionNanos(),
            timings.totalNanos()
        );
    }

    /**
     * A failed leg fails the request in {@code buildFusedQuery}, before the timings are published — so the profile never
     * carries a coordinator entry describing a fusion that did not finish.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenALegFails_thenNoCoordinatorSpansArePublished() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        java.util.concurrent.atomic.AtomicReference<org.opensearch.neuralsearch.search.profile.FusedCoordinatorTimings> published =
            new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusionTimingConsumer(published::set);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        builder.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(
            new org.opensearch.action.search.MultiSearchResponse.Item[] {
                legItem(Map.of("1", 0.9f)),
                new org.opensearch.action.search.MultiSearchResponse.Item(null, new IllegalStateException("leg is down")) },
            10L
        );
        answerLegSearchesFrom(client, msResponse);

        java.util.concurrent.atomic.AtomicReference<Exception> failure = new java.util.concurrent.atomic.AtomicReference<>();
        captured.get()
            .accept(client, org.opensearch.core.action.ActionListener.wrap(r -> fail("a failed leg must fail the request"), failure::set));

        assertNotNull("the request fails on the failed leg", failure.get());
        assertNull("and publishes no coordinator entry", published.get());
    }

    /** A one-entry profile section keyed by the given shard key, enough to tell one leg's tree from another's. */
    private org.opensearch.search.profile.SearchProfileShardResults legProfile(final String shardKey) {
        org.opensearch.search.profile.ProfileShardResult shardResult = new org.opensearch.search.profile.ProfileShardResult(
            List.of(),
            new org.opensearch.search.profile.aggregation.AggregationProfileShardResult(List.of()),
            new org.opensearch.search.profile.fetch.FetchProfileShardResult(List.of()),
            new org.opensearch.search.profile.NetworkTime(0, 0)
        );
        return new org.opensearch.search.profile.SearchProfileShardResults(Map.of(shardKey, shardResult));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenMultipleIndices_thenProceeds() {
        // Multi-index fused search is supported now that fusion keys documents by _index + _id: the interim reject guard
        // is gone, and the request registers its leg fan-out like any other. (That same-_id docs across indices stay
        // distinct is asserted at the fusion/self-erase level in HybridFusionOrchestratorTests.)
        initClusterUtilWithConcreteIndexCount(2);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());

        builder.doRewrite(ctx);

        assertEquals("multi-index fused query fans out normally", 1, asyncRegistered.get());
    }

    @SneakyThrows
    public void testDoRewriteFused_whenALegSearchIsRejected_thenErrorIsHybridFramedAndKeepsStatus() {
        // A leg's search failing at the transport (a rejection, say) is reported as that leg's failure, framed as the user's
        // hybrid/fused query rather than a bare search error — while keeping the underlying status, so a rejected fan-out is
        // still the retryable 429 it was and not an opaque 500. Each leg is run as its own search the moment it resolves,
        // so the failure names the first leg that was rejected.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "combination", Map.of("technique", "arithmetic_mean")))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        builder.doRewrite(ctx);

        // Mock client whose every leg search invokes the FAILURE consumer (transport-level failure).
        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        doAnswer(invocation -> {
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            l.onFailure(new org.opensearch.core.concurrency.OpenSearchRejectedExecutionException("search rejected"));
            return null;
        }).when(client).search(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());

        java.util.concurrent.atomic.AtomicReference<Exception> failure = new java.util.concurrent.atomic.AtomicReference<>();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> fail("should have failed"), failure::set));
        assertNotNull(failure.get());
        assertThat(failure.get().getMessage(), containsString("[hybrid] fused-mode sub-query 0 failed"));
        assertThat(failure.get().getMessage(), containsString("search rejected"));
        assertEquals(
            "a rejected fan-out must stay a 429 so client retry-on-429 fires",
            org.opensearch.core.rest.RestStatus.TOO_MANY_REQUESTS,
            org.opensearch.ExceptionsHelper.status(failure.get())
        );
    }

    // ---- a classic hybrid that runs with the default fusion (DefaultFusion) ----

    /** A classic hybrid with two sub-queries and no request-level options. */
    private static HybridQueryBuilder classicBuilder() {
        HybridQueryBuilder builder = new HybridQueryBuilder();
        builder.add(new MatchQueryBuilder(TEXT_FIELD_NAME, "hello"));
        builder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        return builder;
    }

    /** A coordinator context over a request whose classic hybrid DefaultFusion has switched to the default fusion. */
    private static QueryCoordinatorContext defaultFusionContext(final SearchSourceBuilder submitted) {
        SearchRequest submittedRequest = new SearchRequest("test-index").source(submitted);
        SearchRequest request = DefaultFusion.applyTo(submittedRequest);
        assertNotSame("the request runs with the default fusion", submittedRequest, request);
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(request);
        return ctx;
    }

    private static HybridQueryBuilder requestQuery(final QueryCoordinatorContext ctx) {
        return (HybridQueryBuilder) ((SearchRequest) ctx.getSearchRequest()).source().query();
    }

    /** The copy is the explicit {@code fusion: {}} twin in every way that is compared, rendered or sent between nodes. */
    @SneakyThrows
    public void testWithDefaultFusion_thenEqualsAnExplicitEmptyFusionAndStaysOffTheWire() {
        setUpClusterService(MINIMAL_SUPPORTED_VERSION_FUSED_MODE_IN_HYBRID_QUERY);
        HybridQueryBuilder classic = new HybridQueryBuilder();
        classic.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        classic.weights(List.of(1.0f));
        SearchSourceBuilder submitted = new SearchSourceBuilder().query(classic);
        HybridQueryBuilder copy = classic.withDefaultFusion(submitted);

        HybridQueryBuilder explicit = new HybridQueryBuilder();
        explicit.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));
        explicit.weights(List.of(1.0f));
        explicit.fusion(new HashMap<>());
        assertEquals(explicit, copy);
        assertEquals(explicit.hashCode(), copy.hashCode());
        assertSame(submitted, copy.submittedSource());
        assertNull("the caller's builder stays classic", classic.fusion());

        BytesStreamOutput streamOutput = new BytesStreamOutput();
        copy.writeTo(streamOutput);
        HybridQueryBuilder read = new HybridQueryBuilder(
            new NamedWriteableAwareStreamInput(
                streamOutput.bytes().streamInput(),
                new NamedWriteableRegistry(
                    List.of(new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new))
                )
            )
        );
        assertEquals(explicit, read);
        assertNull("the submitted source never travels", read.submittedSource());

        XContentBuilder rendered = XContentFactory.jsonBuilder();
        copy.toXContent(rendered, ToXContent.EMPTY_PARAMS);
        assertThat("rendered as what runs", BytesReference.bytes(rendered).utf8ToString(), containsString("\"fusion\":{}"));
    }

    /**
     * A refusal of a classic hybrid running with the default fusion says why fused mode ran and how to run classic instead; the
     * explicit {@code fusion: {}} twin gets fused mode's own message, unchanged. {@code terminate_after} stands in for every
     * request shape fused mode refuses.
     */
    @SneakyThrows
    public void testDoRewrite_whenTheDefaultFusionIsRefused_thenTheMessageSaysWhyFusionModeRan() {
        initClusterUtilWithMaxResultWindow(10000);
        QueryCoordinatorContext ctx = defaultFusionContext(new SearchSourceBuilder().query(classicBuilder()).terminateAfter(100));
        HybridQueryBuilder defaultFusion = requestQuery(ctx);
        IllegalArgumentException refused = expectThrows(IllegalArgumentException.class, () -> defaultFusion.doRewrite(ctx));
        assertThat(
            refused.getMessage(),
            startsWith(
                "[hybrid] query without [fusion] runs in fusion mode with the default techniques when no [normalization-processor] "
                    + "or [score-ranker-processor] applies to the request; attach a search pipeline with one of these processors "
                    + "to run it in classic mode. In fusion mode: "
            )
        );
        assertThat(refused.getMessage(), containsString("does not support [terminate_after]"));

        HybridQueryBuilder explicit = classicBuilder().fusion(new HashMap<>());
        SearchRequest explicitRequest = new SearchRequest("test-index").source(
            new SearchSourceBuilder().query(explicit).terminateAfter(100)
        );
        QueryCoordinatorContext explicitCtx = mock(QueryCoordinatorContext.class);
        when(explicitCtx.convertToCoordinatorContext()).thenReturn(explicitCtx);
        when(explicitCtx.getSearchRequest()).thenReturn(explicitRequest);
        IllegalArgumentException explicitRefusal = expectThrows(IllegalArgumentException.class, () -> explicit.doRewrite(explicitCtx));
        assertEquals(explicitRefusal.getMessage(), refused.getCause().getMessage());
    }

    /**
     * DefaultFusion decided before core resolved the pipeline; if fused mode became unavailable since, the request says to
     * retry it rather than pointing at a fusion block it never had.
     */
    @SneakyThrows
    public void testDoRewrite_whenFusedModeBecameUnavailableAfterTheDecision_thenTheMessageSaysToRetry() {
        initClusterUtilWithMaxResultWindow(10000);
        QueryCoordinatorContext ctx = defaultFusionContext(new SearchSourceBuilder().query(classicBuilder()));
        HybridQueryBuilder defaultFusion = requestQuery(ctx);
        org.opensearch.cluster.service.ClusterService clusterService = NeuralSearchClusterUtil.instance().getClusterService();

        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(
                Settings.builder()
                    .put(org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_ENABLED.getKey(), false)
                    .build(),
                Set.of(
                    org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_ENABLED,
                    org.opensearch.neuralsearch.settings.NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES
                )
            )
        );
        IllegalArgumentException switchedOff = expectThrows(IllegalArgumentException.class, () -> defaultFusion.doRewrite(ctx));
        assertThat(
            switchedOff.getMessage(),
            containsString(
                "In fusion mode: fusion mode was turned off on this cluster ([plugins.neural_search.hybrid.fusion.enabled] is false) "
                    + "while this request was in flight; retry it"
            )
        );

        org.opensearch.neuralsearch.util.NeuralSearchClusterTestUtils.stubFusedModeEnabled(clusterService);
        stubClusterMinVersion(clusterService.state(), Version.V_3_9_0);
        IllegalArgumentException oldNode = expectThrows(IllegalArgumentException.class, () -> defaultFusion.doRewrite(ctx));
        assertThat(
            oldNode.getMessage(),
            containsString("In fusion mode: a node older than [3.10.0] joined the cluster while this request was in flight; retry it")
        );
    }

    /**
     * A classic hybrid running with the default fusion fans out and fuses like any fused hybrid: the outer listener answers,
     * round 2 swaps in the fused query, and the coordinator timings say the fusion was the default one.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenTheDefaultFusionFansOut_thenItFusesAndTheTimingsSaySo() {
        initClusterUtilWithMaxResultWindow(10000);
        QueryCoordinatorContext ctx = defaultFusionContext(new SearchSourceBuilder().query(classicBuilder()));
        HybridQueryBuilder defaultFusion = requestQuery(ctx);
        java.util.concurrent.atomic.AtomicReference<org.opensearch.neuralsearch.search.profile.FusedCoordinatorTimings> timings =
            new java.util.concurrent.atomic.AtomicReference<>();
        defaultFusion.fusionTimingConsumer(timings::set);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        QueryBuilder marker = defaultFusion.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        answerLegSearchesFrom(
            client,
            new org.opensearch.action.search.MultiSearchResponse(
                new org.opensearch.action.search.MultiSearchResponse.Item[] {
                    legItem(Map.of("1", 0.9f, "2", 0.5f)),
                    legItem(Map.of("2", 0.8f, "3", 0.4f)) },
                10L
            )
        );
        java.util.concurrent.atomic.AtomicBoolean done = new java.util.concurrent.atomic.AtomicBoolean();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> done.set(true), e -> fail(e.getMessage())));

        assertTrue("the outer listener answers", done.get());
        assertTrue("round 2 swaps in the fused query", marker.rewrite(ctx) instanceof HybridFusionQueryBuilder);
        assertNotNull(timings.get());
        assertTrue(timings.get().defaultFusion());
    }

    /**
     * A rejected leg of a classic hybrid running with the default fusion is re-stated at the leg's own status, says why
     * fused mode ran, and names the remedy: fused mode searches once per sub-query, so the rejection can be the fan-out's
     * own cost, and running the query in classic mode is a real cure for it.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenALegOfTheDefaultFusionIsRejected_thenItOffersClassicModeAsTheRemedy() {
        initClusterUtilWithMaxResultWindow(10000);
        QueryCoordinatorContext ctx = defaultFusionContext(new SearchSourceBuilder().query(classicBuilder()));
        HybridQueryBuilder defaultFusion = requestQuery(ctx);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        defaultFusion.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        doAnswer(invocation -> {
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            l.onFailure(new org.opensearch.core.concurrency.OpenSearchRejectedExecutionException("search rejected"));
            return null;
        }).when(client).search(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());

        java.util.concurrent.atomic.AtomicReference<Exception> failure = new java.util.concurrent.atomic.AtomicReference<>();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> fail("should have failed"), failure::set));
        assertNotNull(failure.get());
        assertTrue(
            "fused mode's own account of the fan-out keeps the type the orchestrator raised",
            failure.get() instanceof org.opensearch.OpenSearchStatusException
        );
        assertThat(
            failure.get().getMessage(),
            startsWith("[hybrid] query without [fusion] runs in fusion mode with the default techniques")
        );
        assertThat(failure.get().getMessage(), containsString("In fusion mode: [hybrid] fused-mode sub-query 0 failed"));
        assertThat(
            "a rejection can be the fan-out's own cost, and classic mode is a cure for that",
            failure.get().getMessage(),
            containsString("so this can be the fan-out's own cost; attach a search pipeline")
        );
        assertEquals(
            "a rejected fan-out stays a retryable 429",
            org.opensearch.core.rest.RestStatus.TOO_MANY_REQUESTS,
            org.opensearch.ExceptionsHelper.status(failure.get())
        );
    }

    /**
     * A leg the shards refuse outright says why fused mode ran and stops there: classic mode would run the same sub-query
     * and be refused the same way, so offering it as a remedy would promise a cure that does not exist.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenALegOfTheDefaultFusionIsRefused_thenItOffersNoRemedy() {
        initClusterUtilWithMaxResultWindow(10000);
        QueryCoordinatorContext ctx = defaultFusionContext(new SearchSourceBuilder().query(classicBuilder()));
        HybridQueryBuilder defaultFusion = requestQuery(ctx);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        defaultFusion.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        doAnswer(invocation -> {
            org.opensearch.core.action.ActionListener<org.opensearch.action.search.SearchResponse> l = invocation.getArgument(1);
            l.onFailure(new IllegalArgumentException("[knn] requires k to be a positive integer"));
            return null;
        }).when(client).search(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());

        java.util.concurrent.atomic.AtomicReference<Exception> failure = new java.util.concurrent.atomic.AtomicReference<>();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> fail("should have failed"), failure::set));

        assertNotNull(failure.get());
        assertThat(
            failure.get().getMessage(),
            startsWith("[hybrid] query without [fusion] runs in fusion mode with the default techniques")
        );
        assertThat(failure.get().getMessage(), containsString("requires k to be a positive integer"));
        assertThat(
            "a leg the shards refuse is not cured by a pipeline",
            failure.get().getMessage(),
            not(containsString("attach a search"))
        );
        assertEquals(
            "a refused leg stays the user's 400",
            org.opensearch.core.rest.RestStatus.BAD_REQUEST,
            org.opensearch.ExceptionsHelper.status(failure.get())
        );
    }

    /**
     * A failure fused mode did not author reaches the client as it is, keeping its own type and message, so a client that
     * branches on the error type still reads what happened and is not told that a hybrid query needs a search pipeline.
     * The only such failures in production are the fan-out's internal invariants; a throwing consumer stands in for one
     * here, because an invariant that can be tripped from a request would be a bug in its own right.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenTheDefaultFusionBreaksAnInvariant_thenTheFailureIsPassedThroughUntouched() {
        initClusterUtilWithMaxResultWindow(10000);
        QueryCoordinatorContext ctx = defaultFusionContext(new SearchSourceBuilder().query(classicBuilder()));
        HybridQueryBuilder defaultFusion = requestQuery(ctx);
        IllegalStateException internal = new IllegalStateException("the fusion published nothing to read");
        defaultFusion.fusionTimingConsumer(timings -> { throw internal; });
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        defaultFusion.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        answerLegSearchesFrom(
            client,
            new org.opensearch.action.search.MultiSearchResponse(
                new org.opensearch.action.search.MultiSearchResponse.Item[] {
                    legItem(Map.of("1", 0.9f, "2", 0.5f)),
                    legItem(Map.of("2", 0.8f, "3", 0.4f)) },
                10L
            )
        );
        java.util.concurrent.atomic.AtomicReference<Exception> failure = new java.util.concurrent.atomic.AtomicReference<>();
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> fail("should have failed"), failure::set));

        assertSame("the client is given the failure that was thrown", internal, failure.get());
        assertThat(failure.get().getMessage(), not(containsString("runs in fusion mode with the default techniques")));
    }

    /** The default fusion's listener hands the fan-out's own answer back to core instead of substituting one. */
    public void testExplainingDefaultFusion_whenTheFanOutAnswers_thenTheResponseIsForwarded() {
        java.util.concurrent.atomic.AtomicReference<Object> forwarded = new java.util.concurrent.atomic.AtomicReference<>();
        Object answer = new Object();
        HybridQueryBuilder.explainingDefaultFusion(
            org.opensearch.core.action.ActionListener.wrap(forwarded::set, e -> fail(e.getMessage()))
        ).onResponse(answer);

        assertSame(answer, forwarded.get());
    }

    /** Initialize NeuralSearchClusterUtil so getIndexMetadataList resolves the given number of concrete indices. */
    private void initClusterUtilWithConcreteIndexCount(int count) {
        org.opensearch.cluster.metadata.Metadata metadata = mock(org.opensearch.cluster.metadata.Metadata.class);
        org.opensearch.cluster.ClusterState clusterState = mock(org.opensearch.cluster.ClusterState.class);
        org.opensearch.cluster.service.ClusterService clusterService = mock(org.opensearch.cluster.service.ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(clusterState.getMetadata()).thenReturn(metadata);
        stubClusterMinVersion(clusterState, Version.CURRENT);
        when(metadata.custom(org.opensearch.search.pipeline.SearchPipelineMetadata.TYPE)).thenReturn(
            new org.opensearch.search.pipeline.SearchPipelineMetadata(Map.of())
        );
        Settings settings = Settings.builder()
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", 0)
            .put("index.version.created", org.opensearch.Version.CURRENT.id)
            .put("index.max_result_window", 10000)
            .build();
        org.opensearch.core.index.Index[] indices = new org.opensearch.core.index.Index[count];
        for (int i = 0; i < count; i++) {
            org.opensearch.core.index.Index index = new org.opensearch.core.index.Index("idx-" + i, "uuid-" + i);
            indices[i] = index;
            when(metadata.index(index)).thenReturn(IndexMetadata.builder("idx-" + i).settings(settings).build());
        }
        org.opensearch.cluster.metadata.IndexNameExpressionResolver resolver = mock(
            org.opensearch.cluster.metadata.IndexNameExpressionResolver.class
        );
        when(resolver.concreteIndices(any(org.opensearch.cluster.ClusterState.class), any(org.opensearch.action.IndicesRequest.class)))
            .thenReturn(indices);
        org.opensearch.neuralsearch.util.NeuralSearchClusterTestUtils.stubFusedModeEnabled(clusterService);
        org.opensearch.neuralsearch.util.NeuralSearchClusterUtil.instance().initialize(clusterService, resolver);
    }

    /** Initialize NeuralSearchClusterUtil so getIndexMetadataList returns one index with the given max_result_window. */
    private void initClusterUtilWithMaxResultWindow(int maxResultWindow) {
        initClusterUtilWithMaxResultWindow(maxResultWindow, false);
    }

    /**
     * As above; with {@code plusAVanishedIndex} the request also resolves to a second concrete index whose metadata is no
     * longer in the cluster state — the shape {@code getIndexMetadataList} hands back when an index is deleted between its
     * two reads of the state.
     */
    private void initClusterUtilWithMaxResultWindow(int maxResultWindow, boolean plusAVanishedIndex) {
        org.opensearch.cluster.metadata.Metadata metadata = mock(org.opensearch.cluster.metadata.Metadata.class);
        org.opensearch.cluster.ClusterState clusterState = mock(org.opensearch.cluster.ClusterState.class);
        org.opensearch.cluster.service.ClusterService clusterService = mock(org.opensearch.cluster.service.ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);
        when(clusterState.metadata()).thenReturn(metadata);
        when(clusterState.getMetadata()).thenReturn(metadata);
        stubClusterMinVersion(clusterState, Version.CURRENT);
        when(metadata.custom(org.opensearch.search.pipeline.SearchPipelineMetadata.TYPE)).thenReturn(
            new org.opensearch.search.pipeline.SearchPipelineMetadata(Map.of())
        );
        // The fast-path fetch gate reads the fetch budget off whatever ClusterService this singleton holds. Register the
        // setting here so a test that ARMS the fast path is deterministic: NeuralSearchClusterUtil is a singleton, so
        // without this it can pick up a stub from an earlier test in the same JVM that only knows the k-NN settings, and
        // `get` then throws "setting has not been registered" depending on test order.
        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(
                Settings.EMPTY,
                Set.of(
                    org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_ENABLED,
                    org.opensearch.neuralsearch.settings.NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES,
                    org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_FAST_PATH_FETCH_BUDGET
                )
            )
        );
        org.opensearch.core.index.Index index = new org.opensearch.core.index.Index("test-index", "uuid-1");
        org.opensearch.core.index.Index vanished = new org.opensearch.core.index.Index("vanished-index", "uuid-2");
        org.opensearch.cluster.metadata.IndexNameExpressionResolver resolver = mock(
            org.opensearch.cluster.metadata.IndexNameExpressionResolver.class
        );
        when(resolver.concreteIndices(any(org.opensearch.cluster.ClusterState.class), any(org.opensearch.action.IndicesRequest.class)))
            .thenReturn(
                plusAVanishedIndex
                    ? new org.opensearch.core.index.Index[] { vanished, index }
                    : new org.opensearch.core.index.Index[] { index }
            );
        Settings settings = Settings.builder()
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", 0)
            .put("index.version.created", org.opensearch.Version.CURRENT.id)
            .put("index.max_result_window", maxResultWindow)
            .build();
        when(metadata.index(index)).thenReturn(IndexMetadata.builder("test-index").settings(settings).build());
        when(metadata.index(vanished)).thenReturn(null);
        org.opensearch.neuralsearch.util.NeuralSearchClusterTestUtils.stubFusedModeEnabled(clusterService);
        org.opensearch.neuralsearch.util.NeuralSearchClusterUtil.instance().initialize(clusterService, resolver);
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWindowSizeExceedsMaxResultWindow_thenFailsFast() {
        // window_size above index.max_result_window is rejected at rewrite (each leg fires size=window per shard).
        initClusterUtilWithMaxResultWindow(100);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "window_size", 500))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        doAnswer(invocation -> null).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("max_result_window"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWindowSizeWithinMaxResultWindow_thenProceeds() {
        // window_size at/under the ceiling proceeds and registers the leg MultiSearch.
        initClusterUtilWithMaxResultWindow(1000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "window_size", 500))
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        builder.doRewrite(ctx);
        assertEquals(1, asyncRegistered.get());
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWindowSizeExceedsMaxClauseCount_thenFailsFast() {
        // The self-erased query holds one bool clause per ranked doc, so window_size is bounded by Lucene's clause ceiling
        // as well — a much lower limit than max_result_window, and the only one that would otherwise be discovered at query
        // time on every shard. Set to a non-default value so this also pins that the check reads the live static (which
        // SearchService keeps in sync with the dynamic indices.query.bool.max_clause_count setting) and not a constant.
        initClusterUtilWithMaxResultWindow(10000);
        int savedMaxClauseCount = IndexSearcher.getMaxClauseCount();
        IndexSearcher.setMaxClauseCount(8);
        try {
            // 8 clauses fit only if the Tail is absent, and Tail presence is unknown until the legs have answered.
            HybridQueryBuilder builder = fusedBuilder(
                new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "window_size", 8))
            );
            QueryCoordinatorContext ctx = coordinatorContextFor(builder);
            doAnswer(invocation -> null).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
            assertThat(e.getMessage(), containsString("indices.query.bool.max_clause_count"));
        } finally {
            IndexSearcher.setMaxClauseCount(savedMaxClauseCount);
        }
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWindowSizeLeavesRoomForTail_thenProceeds() {
        // One below the ceiling: the window plus the single Tail clause exactly fills the bool, so the request proceeds.
        initClusterUtilWithMaxResultWindow(10000);
        int savedMaxClauseCount = IndexSearcher.getMaxClauseCount();
        IndexSearcher.setMaxClauseCount(8);
        try {
            HybridQueryBuilder builder = fusedBuilder(
                new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"), "window_size", 7))
            );
            QueryCoordinatorContext ctx = coordinatorContextFor(builder);
            java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
            doAnswer(invocation -> {
                asyncRegistered.incrementAndGet();
                return null;
            }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
            builder.doRewrite(ctx);
            assertEquals(1, asyncRegistered.get());
        } finally {
            IndexSearcher.setMaxClauseCount(savedMaxClauseCount);
        }
    }

    /**
     * Runs the round-1 fused rewrite and returns the {@code size} every leg sub-search was fanned out with, i.e. the
     * effective window. The legs are captured, not answered, so nothing past the fan-out runs.
     */
    @SneakyThrows
    private int legWindowOf(HybridQueryBuilder builder) {
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(any());
        QueryBuilder marker = builder.doRewrite(ctx);
        assertEquals("the round-1 marker keeps the depth", builder.paginationDepth(), ((HybridQueryBuilder) marker).paginationDepth());

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        List<SearchRequest> legSearches = recordLegSearches(client); // the legs never answer: only the fan-out itself is under test
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> {}, e -> fail(e.getMessage())));

        Set<Integer> sizes = legSearches.stream().map(r -> r.source().size()).collect(Collectors.toSet());
        assertEquals("every leg is fanned out with the same window", 1, sizes.size());
        return sizes.iterator().next();
    }

    public void testDoRewriteFused_whenPaginationDepthWithoutWindowSize_thenDepthIsTheWindow() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("normalization", Map.of("technique", "min_max"))));
        builder.paginationDepth(370);
        assertEquals(370, legWindowOf(builder));

        HybridQueryBuilder defaults = fusedBuilder(new HashMap<>());
        defaults.paginationDepth(370);
        assertEquals("the defaults form (fusion: {}) reads the depth too", 370, legWindowOf(defaults));
    }

    public void testDoRewriteFused_whenPaginationDepthBelowTheDefaultWindow_thenTheDefaultStands() {
        // A depth raises the window but never lowers it below what the query fuses without the parameter.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>());
        builder.paginationDepth(10);
        assertEquals(100, legWindowOf(builder));

        HybridQueryBuilder explicit = fusedBuilder(new HashMap<>(Map.of("window_size", 10)));
        explicit.paginationDepth(10);
        assertEquals("an explicit window_size still goes below the default", 10, legWindowOf(explicit));
    }

    public void testDoRewriteFused_whenWindowSizeAndPaginationDepth_thenWindowSizeWins() {
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder smallerWindow = fusedBuilder(new HashMap<>(Map.of("window_size", 20)));
        smallerWindow.paginationDepth(37);
        assertEquals(20, legWindowOf(smallerWindow));

        HybridQueryBuilder largerWindow = fusedBuilder(new HashMap<>(Map.of("window_size", 300)));
        largerWindow.paginationDepth(37);
        assertEquals(300, legWindowOf(largerWindow));
    }

    public void testDoRewriteFused_whenNeitherWindowSizeNorPaginationDepth_thenDefaultWindow() {
        initClusterUtilWithMaxResultWindow(10000);
        assertEquals(100, legWindowOf(fusedBuilder(new HashMap<>())));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenPaginationDepthExceedsMaxResultWindow_thenFailsNamingTheDepth() {
        initClusterUtilWithMaxResultWindow(100);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>());
        builder.paginationDepth(500);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        doAnswer(invocation -> null).when(ctx).registerAsyncAction(any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(
            e.getMessage(),
            containsString("[hybrid] query [pagination_depth] (500) must be less than or equal to [index.max_result_window] (100)")
        );
    }

    @SneakyThrows
    public void testDoRewriteFused_whenOverriddenPaginationDepthExceedsMaxResultWindow_thenFails() {
        // window_size sizes the window, but the depth beside it still gets the ceiling classic hybrid gives it.
        initClusterUtilWithMaxResultWindow(100);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("window_size", 50)));
        builder.paginationDepth(500);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        doAnswer(invocation -> null).when(ctx).registerAsyncAction(any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("[hybrid] query [pagination_depth] (500) must be less than or equal to"));
    }

    @SneakyThrows
    public void testDoRewriteFused_whenBelowDefaultPaginationDepthExceedsMaxResultWindow_thenFailsNamingTheDepth() {
        // A depth below the default does not size the window, but classic bounds the depth itself, so fused does too: on an
        // index whose max_result_window is under the default, the depth is reported as the depth the user wrote — not as
        // the default window it did not lower, which would also exceed the ceiling.
        initClusterUtilWithMaxResultWindow(50);
        HybridQueryBuilder builder = fusedBuilder(new HashMap<>());
        builder.paginationDepth(60);
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        doAnswer(invocation -> null).when(ctx).registerAsyncAction(any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(
            e.getMessage(),
            containsString("[hybrid] query [pagination_depth] (60) must be less than or equal to [index.max_result_window] (50)")
        );
    }

    @SneakyThrows
    public void testDoRewriteFused_whenTheDefaultWindowExceedsMaxResultWindow_thenTheDefaultBendsToTheCeiling() {
        // The default, and the floor a smaller depth is raised to, are values the user never wrote: on an index whose
        // max_result_window is below them they become that ceiling, so a classic body with a small depth keeps working when
        // it adds fusion, instead of failing about a window_size it never set.
        initClusterUtilWithMaxResultWindow(50);
        HybridQueryBuilder withDepth = fusedBuilder(new HashMap<>());
        withDepth.paginationDepth(40);
        assertEquals("the floor bends to the ceiling", 50, legWindowOf(withDepth));

        HybridQueryBuilder noDepth = fusedBuilder(new HashMap<>());
        assertEquals("so does the plain default", 50, legWindowOf(noDepth));

        // The depth itself still wins over the clamped floor when it is the larger of the two.
        HybridQueryBuilder depthAboveClampedFloor = fusedBuilder(new HashMap<>());
        depthAboveClampedFloor.paginationDepth(45);
        assertEquals(50, legWindowOf(depthAboveClampedFloor));

        // Each bent default is reported once, in a Warning header, naming the ceiling and the knob; the shallower ranking
        // is otherwise invisible in a normal 200. (OpenSearchTestCase fails the test on any unasserted warning.)
        assertWarnings(
            "[hybrid] query [fusion] window lowered from 100 to 50 by [index.max_result_window] (50) of index [test-index]; "
                + "set [fusion.window_size] to choose it"
        );

        // A depth that is the window is what the user asked for: no warning, even though it equals the bent default.
        HybridQueryBuilder depthAtTheCeiling = fusedBuilder(new HashMap<>());
        depthAtTheCeiling.paginationDepth(50);
        assertEquals(50, legWindowOf(depthAtTheCeiling));

        // What the user wrote is not bent: an explicit window_size over the ceiling is refused, naming it.
        HybridQueryBuilder explicit = fusedBuilder(new HashMap<>(Map.of("window_size", 70)));
        QueryCoordinatorContext explicitCtx = coordinatorContextFor(explicit);
        doAnswer(invocation -> null).when(explicitCtx).registerAsyncAction(any());
        IllegalArgumentException explicitError = expectThrows(IllegalArgumentException.class, () -> explicit.doRewrite(explicitCtx));
        assertThat(
            explicitError.getMessage(),
            containsString("[hybrid] query [fusion.window_size] (70) must be less than or equal to [index.max_result_window] (50)")
        );
    }

    public void testDoRewriteFused_whenATargetedIndexVanishedFromTheClusterState_thenTheOthersStillSetTheCeiling() {
        // An index deleted between getIndexMetadataList's two reads of the state has no metadata to read a ceiling from; the
        // search fails on it in its own right, so it is skipped here and the remaining indices decide the ceiling.
        initClusterUtilWithMaxResultWindow(50, true);
        HybridQueryBuilder clamped = fusedBuilder(new HashMap<>());
        assertEquals("the surviving index's ceiling bends the default", 50, legWindowOf(clamped));
        assertWarnings(
            "[hybrid] query [fusion] window lowered from 100 to 50 by [index.max_result_window] (50) of index [test-index]; "
                + "set [fusion.window_size] to choose it"
        );

        HybridQueryBuilder overTheCeiling = fusedBuilder(new HashMap<>(Map.of("window_size", 70)));
        QueryCoordinatorContext ctx = coordinatorContextFor(overTheCeiling);
        doAnswer(invocation -> null).when(ctx).registerAsyncAction(any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> overTheCeiling.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("[index.max_result_window] (50) for index [test-index]"));
    }

    public void testDoRewriteFused_whenTheClauseCeilingIsDegenerate_thenTheDefaultIsNamedAsTheDefault() {
        // A clause ceiling below one leaves no window at all: the default cannot bend below 1 and is reported as the
        // default, with the depth that did not lower it, rather than as a window_size the request never set.
        initClusterUtilWithMaxResultWindow(10000);
        int savedMaxClauseCount = IndexSearcher.getMaxClauseCount();
        IndexSearcher.setMaxClauseCount(1);
        try {
            HybridQueryBuilder withDepth = fusedBuilder(new HashMap<>());
            withDepth.paginationDepth(1);
            QueryCoordinatorContext ctx = coordinatorContextFor(withDepth);
            doAnswer(invocation -> null).when(ctx).registerAsyncAction(any());
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> withDepth.doRewrite(ctx));
            assertThat(
                e.getMessage(),
                containsString("[hybrid] query [pagination_depth] (1) must be less than [indices.query.bool.max_clause_count] (1)")
            );

            HybridQueryBuilder noDepth = fusedBuilder(new HashMap<>());
            QueryCoordinatorContext noDepthCtx = coordinatorContextFor(noDepth);
            doAnswer(invocation -> null).when(noDepthCtx).registerAsyncAction(any());
            IllegalArgumentException noDepthError = expectThrows(IllegalArgumentException.class, () -> noDepth.doRewrite(noDepthCtx));
            assertThat(
                noDepthError.getMessage(),
                containsString(
                    "[hybrid] query the default [fusion.window_size] (1) must be less than [indices.query.bool.max_clause_count] (1)"
                )
            );
        } finally {
            IndexSearcher.setMaxClauseCount(savedMaxClauseCount);
        }
    }

    @SneakyThrows
    public void testDoRewriteFused_whenPaginationDepthExceedsMaxClauseCount_thenFailsNamingTheDepth() {
        initClusterUtilWithMaxResultWindow(10000);
        int savedMaxClauseCount = IndexSearcher.getMaxClauseCount();
        IndexSearcher.setMaxClauseCount(150);
        try {
            HybridQueryBuilder builder = fusedBuilder(new HashMap<>());
            builder.paginationDepth(200);
            QueryCoordinatorContext ctx = coordinatorContextFor(builder);
            doAnswer(invocation -> null).when(ctx).registerAsyncAction(any());
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
            assertThat(e.getMessage(), containsString("[hybrid] query [pagination_depth] (200) must be less than"));
            assertThat(e.getMessage(), containsString("indices.query.bool.max_clause_count"));

            // A depth below the default does not size the window, and the default bends to the clause ceiling rather than
            // failing the request: 49 is the most the self-erased bool can hold beside the Tail's clause.
            HybridQueryBuilder belowDefault = fusedBuilder(new HashMap<>());
            belowDefault.paginationDepth(10);
            IndexSearcher.setMaxClauseCount(50);
            assertEquals("the floor bends to the clause ceiling", 49, legWindowOf(belowDefault));
            assertWarnings(
                "[hybrid] query [fusion] window lowered from 100 to 49 by [indices.query.bool.max_clause_count] (50); "
                    + "set [fusion.window_size] to choose it"
            );
        } finally {
            IndexSearcher.setMaxClauseCount(savedMaxClauseCount);
        }
    }

    public void testDoRewriteFused_whenOverriddenPaginationDepthExceedsMaxClauseCount_thenProceeds() {
        // The clause ceiling bounds the window the fused query is built from, which the depth does not size here.
        initClusterUtilWithMaxResultWindow(10000);
        int savedMaxClauseCount = IndexSearcher.getMaxClauseCount();
        IndexSearcher.setMaxClauseCount(8);
        try {
            HybridQueryBuilder builder = fusedBuilder(new HashMap<>(Map.of("window_size", 7)));
            builder.paginationDepth(50);
            assertEquals(7, legWindowOf(builder));
        } finally {
            IndexSearcher.setMaxClauseCount(savedMaxClauseCount);
        }
    }

    public void testProjectResolvedConfigOntoLegs_whenNestedLegHasPaginationDepth_thenCopyKeepsItsOwn() {
        // copyRequestOptionsTo reads the cluster min version, so this test cannot rely on a sibling having initialized the
        // NeuralSearchClusterUtil singleton first: without this it fails on the seeds that run it before one of them.
        initClusterUtilWithMaxResultWindow(10000);
        FusionSpec resolved = new FusionSpec(
            FusionSpec.Shape.NORMALIZATION_PROCESSOR,
            FusionSpec.TECHNIQUE_ARITHMETIC_MEAN,
            FusionSpec.NORMALIZATION_MIN_MAX,
            60,
            new float[0]
        );
        HybridQueryBuilder outer = outerWithNestedFusedLeg();
        outer.paginationDepth(40);
        ((HybridQueryBuilder) outer.queries().get(0)).paginationDepth(7);
        List<QueryBuilder> projected = HybridQueryBuilder.projectResolvedConfigOntoLegs(outer.queries(), resolved);
        assertEquals(7, ((HybridQueryBuilder) projected.get(0)).paginationDepth().intValue());
    }

    /** The shard numbers the last {@link #rankedWindowPublishedFor} call saw handed to the page, parallel to its keys. */
    private int[] publishedShards;

    /**
     * Runs a fused request end to end through round 1 — legs answered — with a ranked-page consumer attached, and returns
     * the {@code _index}/{@code _id} pairs the rewrite handed it, or {@code null} when it handed nothing. The
     * shard numbers handed with them go to {@link #publishedShards}.
     */
    private List<String> rankedWindowPublishedFor(HybridQueryBuilder builder, SearchSourceBuilder source) {
        return rankedWindowPublishedFor(builder, source, legItem(Map.of("1", 0.9f, "2", 0.5f)), legItem(Map.of("2", 0.8f, "3", 0.4f)));
    }

    @SneakyThrows
    private List<String> rankedWindowPublishedFor(
        HybridQueryBuilder builder,
        SearchSourceBuilder source,
        org.opensearch.action.search.MultiSearchResponse.Item... legItems
    ) {
        java.util.concurrent.atomic.AtomicReference<List<String>> published = new java.util.concurrent.atomic.AtomicReference<>();
        builder.fusedRankedPageConsumer((indices, ids, shards) -> {
            publishedShards = shards;
            List<String> keys = new ArrayList<>();
            for (int i = 0; i < ids.length; i++) {
                keys.add(indices[i] + "/" + ids[i]);
            }
            published.set(keys);
        });
        SearchRequest searchRequest = new SearchRequest("test-index").source(source);
        QueryCoordinatorContext ctx = mock(QueryCoordinatorContext.class);
        when(ctx.convertToCoordinatorContext()).thenReturn(ctx);
        when(ctx.getSearchRequest()).thenReturn(searchRequest);
        java.util.concurrent.atomic.AtomicReference<
            java.util.function.BiConsumer<org.opensearch.transport.client.Client, org.opensearch.core.action.ActionListener<?>>> captured =
                new java.util.concurrent.atomic.AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(ctx).registerAsyncAction(any());
        builder.doRewrite(ctx);

        org.opensearch.transport.client.Client client = mock(org.opensearch.transport.client.Client.class);
        org.opensearch.action.search.MultiSearchResponse msResponse = new org.opensearch.action.search.MultiSearchResponse(legItems, 10L);
        answerLegSearchesFrom(client, msResponse);
        captured.get().accept(client, org.opensearch.core.action.ActionListener.wrap(r -> {}, e -> fail(e.getMessage())));
        return published.get();
    }

    public void testDoRewriteFused_whenThePageIsTheFusedRanking_thenTheRankedWindowIsHandedToThePage() {
        initClusterUtilWithMaxResultWindow(10000);
        Set<String> rankedWindow = Set.of("test-index/1", "test-index/2", "test-index/3");
        HybridQueryBuilder withDepth = fusedBuilder(new HashMap<>());
        withDepth.paginationDepth(10);
        assertEquals(rankedWindow, new HashSet<>(rankedWindowPublishedFor(withDepth, new SearchSourceBuilder().query(withDepth))));
        // Each ranked document's shard goes with it, so the page keeps one of two same-_id documents on two shards (#1952).
        assertArrayEquals("the leg hits are all on shard 0", new int[] { 0, 0, 0 }, publishedShards);

        // Not only with pagination_depth: every fused page ends at the ranked documents.
        HybridQueryBuilder windowOnly = fusedBuilder(new HashMap<>(Map.of("window_size", 50)));
        assertEquals(rankedWindow, new HashSet<>(rankedWindowPublishedFor(windowOnly, new SearchSourceBuilder().query(windowOnly))));
    }

    public void testDoRewriteFused_whenThePageIsNotTheFusedRanking_thenNothingIsHandedToThePage() {
        initClusterUtilWithMaxResultWindow(10000);
        // Ordered by a field: ranked and Tail-only documents interleave, so there is no ranked slice to keep.
        HybridQueryBuilder sorted = fusedBuilder(new HashMap<>());
        assertNull(rankedWindowPublishedFor(sorted, new SearchSourceBuilder().query(sorted).sort("rank")));

        // Nothing ranked: round 2 is a match_none that returns no hits, so there is no page to keep to anything.
        HybridQueryBuilder unmatched = fusedBuilder(new HashMap<>());
        assertNull(rankedWindowPublishedFor(unmatched, new SearchSourceBuilder().query(unmatched), legItem(Map.of()), legItem(Map.of())));

        // Not the request's query: the hits are scored by the enclosing query, not by this hybrid's ranking.
        HybridQueryBuilder nested = fusedBuilder(new HashMap<>());
        assertNull(rankedWindowPublishedFor(nested, new SearchSourceBuilder().query(QueryBuilders.boolQuery().must(nested))));
    }

    public void testRequestPagesTheFusedRanking() {
        assertFalse(HybridQueryBuilder.requestPagesTheFusedRanking(null));
        assertTrue(HybridQueryBuilder.requestPagesTheFusedRanking(new SearchSourceBuilder()));
        // "sort": [] parses to an empty list rather than none.
        SearchSourceBuilder emptySort = new SearchSourceBuilder().sort("rank");
        emptySort.sorts().clear();
        assertTrue(HybridQueryBuilder.requestPagesTheFusedRanking(emptySort));
        assertTrue(HybridQueryBuilder.requestPagesTheFusedRanking(new SearchSourceBuilder().sort("_score")));
        assertTrue(
            HybridQueryBuilder.requestPagesTheFusedRanking(
                new SearchSourceBuilder().sort("_score", org.opensearch.search.sort.SortOrder.DESC).sort("rank")
            )
        );
        assertFalse(
            HybridQueryBuilder.requestPagesTheFusedRanking(
                new SearchSourceBuilder().sort("_score", org.opensearch.search.sort.SortOrder.ASC)
            )
        );
        assertFalse(HybridQueryBuilder.requestPagesTheFusedRanking(new SearchSourceBuilder().sort("rank").sort("_score")));
    }

    /**
     * A request refused after the technique check must not be counted as a technique execution. The counters sit after
     * {@code validateFusionParams}, the last refusal before the leg fan-out, precisely so that the three refusals between
     * the technique check and the fan-out — a bad {@code weights} array, a window past {@code index.max_result_window}, a
     * window past the clause ceiling — do not inflate a {@code *_executions} series with requests that returned a 400.
     *
     * <p>A mismatched {@code weights} array is an ordinary user mistake rather than an exotic case, so counting it would
     * not be a rare over-count. This asserts the 400 still happens AND that every technique counter stays at zero, since a
     * later reordering that moved the counting back above the validations would keep the first half passing.
     */
    @SneakyThrows
    public void testDoRewriteFused_whenRefusedAfterTheTechniqueCheck_thenNoTechniqueIsCounted() {
        enableStatsForCounting();
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(
                Map.of(
                    "normalization",
                    Map.of("technique", "min_max"),
                    "combination",
                    Map.of("technique", "arithmetic_mean", "parameters", Map.of("weights", List.of(0.3, 0.3)))
                )
            )
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));

        assertThat("the request must still be refused", e.getMessage(), containsString("sum of weights"));
        for (EventStatName name : List.of(
            EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_NORM_ZSCORE_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_NORM_L2_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_NORM_RRF_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_GEOMETRIC_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_HARMONIC_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_RRF_EXECUTIONS
        )) {
            assertEquals("a request refused with a 400 is not a technique execution: " + name, 0L, statValue(name));
        }
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWeightsSumNotOne_thenFailsFastBeforeFanOut() {
        // A weights array that doesn't sum to 1.0 must be rejected at rewrite, BEFORE the leg MultiSearch fan-out is
        // registered — otherwise a bad weights array burns a full fan-out before ScoreCombinationUtil errors.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(
                Map.of(
                    "normalization",
                    Map.of("technique", "min_max"),
                    "combination",
                    Map.of("technique", "arithmetic_mean", "parameters", Map.of("weights", List.of(0.3, 0.3)))
                )
            )
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("sum of weights"));
        assertEquals("no leg fan-out should be registered when weights are invalid", 0, asyncRegistered.get());
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWeightOutOfRange_thenFailsFastBeforeFanOut() {
        // A weight outside [0.0 ... 1.0] is rejected at rewrite before the fan-out.
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(
                Map.of(
                    "normalization",
                    Map.of("technique", "min_max"),
                    "combination",
                    Map.of("technique", "arithmetic_mean", "parameters", Map.of("weights", List.of(-0.2, 1.2)))
                )
            )
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("all weights must be in range"));
        assertEquals(0, asyncRegistered.get());
    }

    @SneakyThrows
    public void testDoRewriteFused_whenWeightCountMismatchesLegs_thenFailsFastBeforeFanOut() {
        // fusedBuilder has 2 legs; a 3-weight array must fail before the fan-out (count check no longer deferred to
        // combine(), which only runs in the async callback).
        initClusterUtilWithMaxResultWindow(10000);
        HybridQueryBuilder builder = fusedBuilder(
            new HashMap<>(
                Map.of(
                    "normalization",
                    Map.of("technique", "min_max"),
                    "combination",
                    Map.of("technique", "arithmetic_mean", "parameters", Map.of("weights", List.of(0.2, 0.3, 0.5)))
                )
            )
        );
        QueryCoordinatorContext ctx = coordinatorContextFor(builder);
        java.util.concurrent.atomic.AtomicInteger asyncRegistered = new java.util.concurrent.atomic.AtomicInteger();
        doAnswer(invocation -> {
            asyncRegistered.incrementAndGet();
            return null;
        }).when(ctx).registerAsyncAction(org.mockito.ArgumentMatchers.any());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.doRewrite(ctx));
        assertThat(e.getMessage(), containsString("number of weights"));
        assertEquals(0, asyncRegistered.get());
    }

    /**
     * Tests basic query:
     * {
     *     "query": {
     *         "hybrid": {
     *              "queries": [
     *                  {
     *                      "neural": {
     *                          "text_knn": {
     *                              "query_text": "Hello world",
     *                              "model_id": "dcsdcasd",
     *                              "k": 1
     *                          }
     *                      }
     *                  },
     *                  {
     *                      "term": {
     *                          "text": "keyword"
     *                      }
     *                  }
     *              ]
     *          }
     *      }
     * }
     */
    @SneakyThrows
    public void testFromXContent_whenMultipleSubQueries_thenBuildSuccessfully() {
        setUpClusterService();
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(NeuralQueryBuilder.NAME)
            .startObject(VECTOR_FIELD_NAME)
            .field(QUERY_TEXT_FIELD.getPreferredName(), QUERY_TEXT)
            .field(MODEL_ID_FIELD.getPreferredName(), MODEL_ID)
            .field(K_FIELD.getPreferredName(), K)
            .field(BOOST_FIELD.getPreferredName(), BOOST)
            .endObject()
            .endObject()
            .endObject()
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()
            .field("pagination_depth", 10)
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(NeuralQueryBuilder.NAME),
                    NeuralQueryBuilder::fromXContent
                ),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        contentParser.nextToken();

        HybridQueryBuilder queryTwoSubQueries = HybridQueryBuilder.fromXContent(contentParser);
        assertEquals(2, queryTwoSubQueries.queries().size());
        assertTrue(queryTwoSubQueries.queries().get(0) instanceof NeuralQueryBuilder);
        assertTrue(queryTwoSubQueries.queries().get(1) instanceof TermQueryBuilder);
        assertEquals(10, queryTwoSubQueries.paginationDepth().intValue());
        // verify knn vector query
        NeuralQueryBuilder neuralQueryBuilder = (NeuralQueryBuilder) queryTwoSubQueries.queries().get(0);
        assertEquals(VECTOR_FIELD_NAME, neuralQueryBuilder.fieldName());
        assertEquals(QUERY_TEXT, neuralQueryBuilder.queryText());
        assertEquals(K, (int) neuralQueryBuilder.k());
        assertEquals(MODEL_ID, neuralQueryBuilder.modelId());
        assertEquals(BOOST, neuralQueryBuilder.boost(), 0f);
        // verify term query
        TermQueryBuilder termQueryBuilder = (TermQueryBuilder) queryTwoSubQueries.queries().get(1);
        assertEquals(TEXT_FIELD_NAME, termQueryBuilder.fieldName());
        assertEquals(TERM_QUERY_TEXT, termQueryBuilder.value());
    }

    /**
     * Tests basic query:
     * {
     *     "query": {
     *         "hybrid": {
     *              "queries": [
     *                  {
     *                      "neural": {
     *                          "text_knn": {
     *                              "query_text": "Hello world",
     *                              "model_id": "dcsdcasd",
     *                              "k": 1
     *                          }
     *                      }
     *                  },
     *                  {
     *                      "term": {
     *                          "text": "keyword"
     *                      }
     *                  }
     *              ]
     *              "filter": {
     *                  "term": {
     *                      "text": "filterKeyword"
     *                  }
     *              }
     *          }
     *      }
     * }
     */
    @SneakyThrows
    public void testFromXContent_whenMultipleSubQueriesAndFilter_thenBuildSuccessfully() {
        setUpClusterService();
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(NeuralQueryBuilder.NAME)
            .startObject(VECTOR_FIELD_NAME)
            .field(QUERY_TEXT_FIELD.getPreferredName(), QUERY_TEXT)
            .field(MODEL_ID_FIELD.getPreferredName(), MODEL_ID)
            .field(K_FIELD.getPreferredName(), K)
            .field(BOOST_FIELD.getPreferredName(), BOOST)
            .endObject()
            .endObject()
            .endObject()
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()

            .field("pagination_depth", 10)
            .startObject("filter")
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, FILTER_TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(NeuralQueryBuilder.NAME),
                    NeuralQueryBuilder::fromXContent
                ),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        contentParser.nextToken();

        HybridQueryBuilder queryTwoSubQueries = HybridQueryBuilder.fromXContent(contentParser);
        assertEquals(2, queryTwoSubQueries.queries().size());
        assertTrue(queryTwoSubQueries.queries().get(0) instanceof NeuralQueryBuilder);

        assertTrue(queryTwoSubQueries.queries().get(1) instanceof BoolQueryBuilder);
        assertEquals(1, ((BoolQueryBuilder) queryTwoSubQueries.queries().get(1)).must().size());
        assertTrue(((BoolQueryBuilder) queryTwoSubQueries.queries().get(1)).must().get(0) instanceof TermQueryBuilder);
        assertEquals(1, ((BoolQueryBuilder) queryTwoSubQueries.queries().get(1)).filter().size());

        assertEquals(10, queryTwoSubQueries.paginationDepth().intValue());
        // verify knn vector query
        NeuralQueryBuilder neuralQueryBuilder = (NeuralQueryBuilder) queryTwoSubQueries.queries().get(0);
        assertEquals(VECTOR_FIELD_NAME, neuralQueryBuilder.fieldName());
        assertEquals(QUERY_TEXT, neuralQueryBuilder.queryText());
        assertEquals(K, (int) neuralQueryBuilder.k());
        assertEquals(MODEL_ID, neuralQueryBuilder.modelId());
        assertEquals(BOOST, neuralQueryBuilder.boost(), 0f);
        assertEquals(
            new TermQueryBuilder(TEXT_FIELD_NAME, FILTER_TERM_QUERY_TEXT),
            ((NeuralQueryBuilder) queryTwoSubQueries.queries().get(0)).queryfilter()
        );
        // verify term query
        assertEquals(
            new TermQueryBuilder(TEXT_FIELD_NAME, TERM_QUERY_TEXT),
            ((BoolQueryBuilder) queryTwoSubQueries.queries().get(1)).must().get(0)
        );
        assertEquals(
            new TermQueryBuilder(TEXT_FIELD_NAME, FILTER_TERM_QUERY_TEXT),
            ((BoolQueryBuilder) queryTwoSubQueries.queries().get(1)).filter().get(0)
        );
    }

    /**
     * Tests that array format for filter produces a helpful error message:
     * {
     *     "queries": [...],
     *     "filter": [
     *         {"term": {"field1": "value1"}},
     *         {"term": {"field2": "value2"}}
     *     ]
     * }
     */
    @SneakyThrows
    public void testFromXContent_whenFilterIsArray_thenFailWithHelpfulMessage() {
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()
            .startArray("filter")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field("field1", "value1")
            .endObject()
            .endObject()
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field("field2", "value2")
            .endObject()
            .endObject()
            .endArray()
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        contentParser.nextToken();

        ParsingException exception = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser));
        assertThat(exception.getMessage(), containsString("[hybrid] query's [filter] field must be a query object"));
    }

    /**
     * Tests that scalar format for filter produces a helpful error message:
     * {
     *     "queries": [...],
     *     "filter": "invalid"
     * }
     */
    @SneakyThrows
    public void testFromXContent_whenFilterIsScalarValue_thenFailWithHelpfulMessage() {
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()
            .field("filter", "invalid")
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        contentParser.nextToken();

        ParsingException exception = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser));
        assertThat(exception.getMessage(), containsString("[hybrid] query's [filter] field must be a query object"));
    }

    /**
     * Tests that an unsupported top-level object field returns the generic hybrid error
     * without echoing the customer-provided field name in the exception message.
     */
    @SneakyThrows
    public void testFromXContent_whenUnsupportedFieldIsObject_thenFailWithGenericMessage() {
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()
            .startObject("random_field")
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        contentParser.nextToken();

        ParsingException exception = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser));
        assertThat(exception.getMessage(), containsString("Field is not supported by [hybrid] query"));
        assertThat(exception.getMessage(), not(containsString("random_field")));
    }

    /**
     * Tests that an unsupported top-level array field returns the generic hybrid error
     * without echoing the customer-provided field name in the exception message.
     */
    @SneakyThrows
    public void testFromXContent_whenUnsupportedFieldIsArray_thenFailWithGenericMessage() {
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()
            .startArray("random_field")
            .startObject()
            .startObject(TermQueryBuilder.NAME)
            .field(TEXT_FIELD_NAME, TERM_QUERY_TEXT)
            .endObject()
            .endObject()
            .endArray()
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilder.contentType().xContent(),
            BytesReference.bytes(xContentBuilder)
        );
        contentParser.nextToken();

        ParsingException exception = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser));
        assertThat(exception.getMessage(), containsString("Field is not supported by [hybrid] query"));
        assertThat(exception.getMessage(), not(containsString("random_field")));
    }

    @SneakyThrows
    public void testFromXContent_whenIncorrectFormat_thenFail() {
        XContentBuilder unsupportedFieldXContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("random_field")
            .startObject()
            .startObject(NeuralQueryBuilder.NAME)
            .startObject(VECTOR_FIELD_NAME)
            .field(QUERY_TEXT_FIELD.getPreferredName(), QUERY_TEXT)
            .field(MODEL_ID_FIELD.getPreferredName(), MODEL_ID)
            .field(K_FIELD.getPreferredName(), K)
            .field(BOOST_FIELD.getPreferredName(), BOOST)
            .endObject()
            .endObject()
            .endObject()
            .endArray()
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(NeuralQueryBuilder.NAME),
                    NeuralQueryBuilder::fromXContent
                ),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            unsupportedFieldXContentBuilder.contentType().xContent(),
            BytesReference.bytes(unsupportedFieldXContentBuilder)
        );
        contentParser.nextToken();

        expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser));

        XContentBuilder emptySubQueriesXContentBuilder = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .endArray()
            .endObject();

        XContentParser contentParser2 = createParser(
            namedXContentRegistry,
            unsupportedFieldXContentBuilder.contentType().xContent(),
            BytesReference.bytes(emptySubQueriesXContentBuilder)
        );
        contentParser2.nextToken();

        expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser2));
    }

    @SneakyThrows
    public void testToXContent_whenIncomingJsonIsCorrect_thenSuccessful() {
        setUpClusterService();
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        Index dummyIndex = new Index("dummy", "dummy");
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        KNNVectorFieldType mockKNNVectorField = mock(KNNVectorFieldType.class);
        KNNMappingConfig mockKNNMappingConfig = mock(KNNMappingConfig.class);
        when(mockKNNVectorField.getKnnMappingConfig()).thenReturn(mockKNNMappingConfig);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        when(mockKNNVectorField.getKnnMappingConfig().getDimension()).thenReturn(4);
        when(mockQueryShardContext.fieldMapper(eq(VECTOR_FIELD_NAME))).thenReturn(mockKNNVectorField);

        NeuralQueryBuilder neuralQueryBuilder = NeuralQueryBuilder.builder()
            .fieldName(VECTOR_FIELD_NAME)
            .queryText(QUERY_TEXT)
            .modelId(MODEL_ID)
            .k(K)
            .vectorSupplier(TEST_VECTOR_SUPPLIER)
            .filter(TEST_FILTER)
            .build();

        queryBuilder.add(neuralQueryBuilder);

        TermQueryBuilder termSubQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT);
        queryBuilder.add(termSubQuery);

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder = queryBuilder.toXContent(builder, ToXContent.EMPTY_PARAMS);
        Map<String, Object> out = xContentBuilderToMap(builder);

        Object outer = out.get(HybridQueryBuilder.NAME);
        if (!(outer instanceof Map)) {
            fail("hybrid does not map to nested object");
        }

        Map<String, Object> outerMap = (Map<String, Object>) outer;

        assertNotNull(outerMap);
        assertTrue(outerMap.containsKey("queries"));
        assertTrue(outerMap.get("queries") instanceof List);
        List listWithQueries = (List) outerMap.get("queries");
        assertEquals(2, listWithQueries.size());

        // verify neural search query
        Map<String, Object> vectorFieldInnerMap = getInnerMap(listWithQueries.get(0), NeuralQueryBuilder.NAME, VECTOR_FIELD_NAME);
        assertEquals(MODEL_ID, vectorFieldInnerMap.get(MODEL_ID_FIELD.getPreferredName()));
        assertEquals(QUERY_TEXT, vectorFieldInnerMap.get(QUERY_TEXT_FIELD.getPreferredName()));
        assertEquals(K, vectorFieldInnerMap.get(K_FIELD.getPreferredName()));
        XContentBuilder xContentBuilder = XContentFactory.jsonBuilder();
        assertEquals(
            xContentBuilderToMap(TEST_FILTER.toXContent(xContentBuilder, EMPTY_PARAMS)),
            vectorFieldInnerMap.get(FILTER_FIELD.getPreferredName())
        );
        // verify term query
        Map<String, Object> termFieldInnerMap = getInnerMap(listWithQueries.get(1), TermQueryBuilder.NAME, TEXT_FIELD_NAME);
        assertEquals(TERM_QUERY_TEXT, termFieldInnerMap.get("value"));
    }

    @SneakyThrows
    public void testStreams_whenWrittingToStream_thenSuccessful() {
        setUpClusterService();
        HybridQueryBuilder original = new HybridQueryBuilder();
        NeuralQueryBuilder neuralQueryBuilder = NeuralQueryBuilder.builder()
            .fieldName(VECTOR_FIELD_NAME)
            .queryText(QUERY_TEXT)
            .modelId(MODEL_ID)
            .k(K)
            .build();

        original.add(neuralQueryBuilder);

        TermQueryBuilder termSubQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT);
        original.add(termSubQuery);

        BytesStreamOutput streamOutput = new BytesStreamOutput();
        original.writeTo(streamOutput);

        FilterStreamInput filterStreamInput = new NamedWriteableAwareStreamInput(
            streamOutput.bytes().streamInput(),
            new NamedWriteableRegistry(
                List.of(
                    new NamedWriteableRegistry.Entry(QueryBuilder.class, TermQueryBuilder.NAME, TermQueryBuilder::new),
                    new NamedWriteableRegistry.Entry(QueryBuilder.class, NeuralQueryBuilder.NAME, NeuralQueryBuilder::new),
                    new NamedWriteableRegistry.Entry(QueryBuilder.class, HybridQueryBuilder.NAME, HybridQueryBuilder::new)
                )
            )
        );

        HybridQueryBuilder copy = new HybridQueryBuilder(filterStreamInput);
        assertEquals(original, copy);
    }

    public void testHashAndEquals_whenSameOrIdenticalObject_thenReturnEqual() {
        setUpClusterService();
        HybridQueryBuilder hybridQueryBuilderBaseline = new HybridQueryBuilder();
        hybridQueryBuilderBaseline.add(
            NeuralQueryBuilder.builder()
                .fieldName(VECTOR_FIELD_NAME)
                .queryText(QUERY_TEXT)
                .modelId(MODEL_ID)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );
        hybridQueryBuilderBaseline.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));

        HybridQueryBuilder hybridQueryBuilderBaselineCopy = new HybridQueryBuilder();
        hybridQueryBuilderBaselineCopy.add(
            NeuralQueryBuilder.builder()
                .fieldName(VECTOR_FIELD_NAME)
                .queryText(QUERY_TEXT)
                .modelId(MODEL_ID)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );
        hybridQueryBuilderBaselineCopy.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));

        assertEquals(hybridQueryBuilderBaseline, hybridQueryBuilderBaseline);
        assertEquals(hybridQueryBuilderBaseline.hashCode(), hybridQueryBuilderBaseline.hashCode());

        assertEquals(hybridQueryBuilderBaselineCopy, hybridQueryBuilderBaselineCopy);
        assertEquals(hybridQueryBuilderBaselineCopy.hashCode(), hybridQueryBuilderBaselineCopy.hashCode());
    }

    public void testHashAndEquals_whenSubQueriesDifferent_thenReturnNotEqual() {
        setUpClusterService();
        String modelId = "testModelId";
        String fieldName = "fieldTwo";
        String queryText = "query text";
        String termText = "another keyword";

        HybridQueryBuilder hybridQueryBuilderBaseline = new HybridQueryBuilder();
        hybridQueryBuilderBaseline.add(
            NeuralQueryBuilder.builder()
                .fieldName(VECTOR_FIELD_NAME)
                .queryText(QUERY_TEXT)
                .modelId(MODEL_ID)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );
        hybridQueryBuilderBaseline.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));

        HybridQueryBuilder hybridQueryBuilderOnlyOneSubQuery = new HybridQueryBuilder();
        hybridQueryBuilderOnlyOneSubQuery.add(
            NeuralQueryBuilder.builder()
                .fieldName(VECTOR_FIELD_NAME)
                .queryText(QUERY_TEXT)
                .modelId(MODEL_ID)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );

        HybridQueryBuilder hybridQueryBuilderOnlyDifferentModelId = new HybridQueryBuilder();
        hybridQueryBuilderOnlyDifferentModelId.add(
            NeuralQueryBuilder.builder()
                .fieldName(VECTOR_FIELD_NAME)
                .queryText(QUERY_TEXT)
                .modelId(modelId)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );
        hybridQueryBuilderBaseline.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));

        HybridQueryBuilder hybridQueryBuilderOnlyDifferentFieldName = new HybridQueryBuilder();
        hybridQueryBuilderOnlyDifferentFieldName.add(
            NeuralQueryBuilder.builder()
                .fieldName(fieldName)
                .queryText(QUERY_TEXT)
                .modelId(MODEL_ID)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );
        hybridQueryBuilderOnlyDifferentFieldName.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));

        HybridQueryBuilder hybridQueryBuilderOnlyDifferentQuery = new HybridQueryBuilder();
        hybridQueryBuilderOnlyDifferentQuery.add(
            NeuralQueryBuilder.builder()
                .fieldName(VECTOR_FIELD_NAME)
                .queryText(queryText)
                .modelId(MODEL_ID)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );
        hybridQueryBuilderOnlyDifferentQuery.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT));

        HybridQueryBuilder hybridQueryBuilderOnlyDifferentTermValue = new HybridQueryBuilder();
        hybridQueryBuilderOnlyDifferentTermValue.add(
            NeuralQueryBuilder.builder()
                .fieldName(VECTOR_FIELD_NAME)
                .queryText(QUERY_TEXT)
                .modelId(MODEL_ID)
                .k(K)
                .vectorSupplier(TEST_VECTOR_SUPPLIER)
                .filter(TEST_FILTER)
                .build()
        );
        hybridQueryBuilderOnlyDifferentTermValue.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, termText));

        assertNotEquals(hybridQueryBuilderBaseline, hybridQueryBuilderOnlyOneSubQuery);
        assertNotEquals(hybridQueryBuilderBaseline.hashCode(), hybridQueryBuilderOnlyOneSubQuery.hashCode());

        assertNotEquals(hybridQueryBuilderBaseline, hybridQueryBuilderOnlyDifferentModelId);
        assertNotEquals(hybridQueryBuilderBaseline.hashCode(), hybridQueryBuilderOnlyDifferentModelId.hashCode());

        assertNotEquals(hybridQueryBuilderBaseline, hybridQueryBuilderOnlyDifferentFieldName);
        assertNotEquals(hybridQueryBuilderBaseline.hashCode(), hybridQueryBuilderOnlyDifferentFieldName.hashCode());

        assertNotEquals(hybridQueryBuilderBaseline, hybridQueryBuilderOnlyDifferentQuery);
        assertNotEquals(hybridQueryBuilderBaseline.hashCode(), hybridQueryBuilderOnlyDifferentQuery.hashCode());

        assertNotEquals(hybridQueryBuilderBaseline, hybridQueryBuilderOnlyDifferentTermValue);
        assertNotEquals(hybridQueryBuilderBaseline.hashCode(), hybridQueryBuilderOnlyDifferentTermValue.hashCode());
    }

    @SneakyThrows
    public void testRewrite_whenMultipleSubQueries_thenReturnBuilderForEachSubQuery() {
        setUpClusterService(Version.V_3_0_0);
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        NeuralQueryBuilder neuralQueryBuilder = NeuralQueryBuilder.builder()
            .fieldName(VECTOR_FIELD_NAME)
            .queryText(QUERY_TEXT)
            .modelId(MODEL_ID)
            .k(K)
            .vectorSupplier(TEST_VECTOR_SUPPLIER)
            .build();

        queryBuilder.add(neuralQueryBuilder);

        TermQueryBuilder termSubQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, TERM_QUERY_TEXT);
        queryBuilder.add(termSubQuery);

        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        KNNVectorFieldType mockKNNVectorField = mock(KNNVectorFieldType.class);
        KNNMappingConfig mockKNNMappingConfig = mock(KNNMappingConfig.class);
        when(mockKNNVectorField.getKnnMappingConfig()).thenReturn(mockKNNMappingConfig);
        Index dummyIndex = new Index("dummy", "dummy");
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        when(mockKNNVectorField.getKnnMappingConfig().getDimension()).thenReturn(4);
        when(mockQueryShardContext.fieldMapper(eq(VECTOR_FIELD_NAME))).thenReturn(mockKNNVectorField);

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        QueryBuilder queryBuilderAfterRewrite = queryBuilder.doRewrite(mockQueryShardContext);
        assertTrue(queryBuilderAfterRewrite instanceof HybridQueryBuilder);
        HybridQueryBuilder hybridQueryBuilder = (HybridQueryBuilder) queryBuilderAfterRewrite;
        assertNotNull(hybridQueryBuilder.queries());
        assertEquals(2, hybridQueryBuilder.queries().size());
        List<QueryBuilder> queryBuilders = hybridQueryBuilder.queries();
        // verify each sub-query builder
        assertTrue(queryBuilders.get(0) instanceof NeuralKNNQueryBuilder);
        NeuralKNNQueryBuilder neuralKNNQueryBuilder = (NeuralKNNQueryBuilder) queryBuilders.get(0);
        assertEquals(neuralQueryBuilder.fieldName(), neuralKNNQueryBuilder.fieldName());
        assertEquals((int) neuralQueryBuilder.k(), neuralKNNQueryBuilder.k());
        assertTrue(queryBuilders.get(1) instanceof TermQueryBuilder);
        TermQueryBuilder termQueryBuilder = (TermQueryBuilder) queryBuilders.get(1);
        assertEquals(termSubQuery.fieldName(), termQueryBuilder.fieldName());
        assertEquals(termSubQuery.value(), termQueryBuilder.value());
    }

    /**
     * Tests query with boost:
     * {
     *     "query": {
     *         "hybrid": {
     *              "queries": [
     *                  {
     *                      "term": {
     *                          "text": "keyword"
     *                      }
     *                  },
     *                  {
     *                      "term": {
     *                          "text": "keyword"
     *                       }
     *                  }
     *              ],
     *              "boost" : 2.0
     *          }
     *      }
     * }
     */
    @SneakyThrows
    public void testBoost_whenNonDefaultBoostSet_thenFail() {
        XContentBuilder xContentBuilderWithNonDefaultBoost = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .endArray()
            .field("boost", 2.0f)
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilderWithNonDefaultBoost.contentType().xContent(),
            BytesReference.bytes(xContentBuilderWithNonDefaultBoost)
        );
        contentParser.nextToken();

        ParsingException exception = expectThrows(ParsingException.class, () -> HybridQueryBuilder.fromXContent(contentParser));
        assertThat(exception.getMessage(), containsString("query does not support [boost]"));
    }

    @SneakyThrows
    public void testBoost_whenDefaultBoostSet_thenBuildSuccessfully() {
        setUpClusterService();
        // create query with 6 sub-queries, which is more than current max allowed
        XContentBuilder xContentBuilderWithNonDefaultBoost = XContentFactory.jsonBuilder()
            .startObject()
            .startArray("queries")
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .startObject()
            .startObject("term")
            .field(TEXT_FIELD_NAME, RandomizedTest.randomAsciiAlphanumOfLength(10))
            .endObject()
            .endObject()
            .endArray()
            .field("boost", DEFAULT_BOOST)
            .endObject();

        NamedXContentRegistry namedXContentRegistry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent),
                new NamedXContentRegistry.Entry(
                    QueryBuilder.class,
                    new ParseField(HybridQueryBuilder.NAME),
                    HybridQueryBuilder::fromXContent
                )
            )
        );
        XContentParser contentParser = createParser(
            namedXContentRegistry,
            xContentBuilderWithNonDefaultBoost.contentType().xContent(),
            BytesReference.bytes(xContentBuilderWithNonDefaultBoost)
        );
        contentParser.nextToken();

        HybridQueryBuilder hybridQueryBuilder = HybridQueryBuilder.fromXContent(contentParser);
        assertNotNull(hybridQueryBuilder);
    }

    @SneakyThrows
    public void testBuild_whenValidParameters_thenCreateQuery() {
        setUpClusterService();
        String queryText = "test query";
        String modelId = "test_model";
        String fieldName = "rank_features";

        // Create mock context
        QueryShardContext context = mock(QueryShardContext.class);
        MappedFieldType fieldType = mock(MappedFieldType.class);
        when(context.fieldMapper(fieldName)).thenReturn(fieldType);
        when(fieldType.typeName()).thenReturn("rank_features");
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(3)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(context.getIndexSettings()).thenReturn(indexSettings);

        // Create HybridQueryBuilder instance (no spy since it's final)
        NeuralSparseQueryBuilder neuralSparseQueryBuilder = new NeuralSparseQueryBuilder();
        neuralSparseQueryBuilder.fieldName(fieldName)
            .queryText(queryText)
            .modelId(modelId)
            .queryTokensMapSupplier(() -> Map.of("token1", 1.0f, "token2", 0.5f));
        HybridQueryBuilder builder = new HybridQueryBuilder().add(neuralSparseQueryBuilder);
        builder.paginationDepth(10);

        // Build query
        Query query = builder.toQuery(context);

        // Verify
        assertNotNull("Query should not be null", query);
        assertTrue("Should be HybridQuery", query instanceof HybridQuery);
    }

    @SneakyThrows
    public void testDoEquals_whenSameParameters_thenEqual() {
        setUpClusterService();
        // Create neural queries
        NeuralQueryBuilder neuralQueryBuilder1 = NeuralQueryBuilder.builder()
            .fieldName("test")
            .queryText("test")
            .modelId("test_model")
            .build();

        NeuralQueryBuilder neuralQueryBuilder2 = NeuralQueryBuilder.builder()
            .fieldName("test")
            .queryText("test")
            .modelId("test_model")
            .build();

        // Create neural sparse queries with queryTokensSupplier
        NeuralSparseQueryBuilder neuralSparseQueryBuilder1 = new NeuralSparseQueryBuilder().fieldName("test_field")
            .queryText("test")
            .modelId("test_model")
            .queryTokensMapSupplier(() -> Map.of("token1", 1.0f));

        NeuralSparseQueryBuilder neuralSparseQueryBuilder2 = new NeuralSparseQueryBuilder().fieldName("test_field")
            .queryText("test")
            .modelId("test_model")
            .queryTokensMapSupplier(() -> Map.of("token1", 1.0f));

        // Create builders
        HybridQueryBuilder builder1 = new HybridQueryBuilder().add(neuralQueryBuilder1).add(neuralSparseQueryBuilder1);

        HybridQueryBuilder builder2 = new HybridQueryBuilder().add(neuralQueryBuilder2).add(neuralSparseQueryBuilder2);

        // Verify
        assertTrue("Builders should be equal", builder1.equals(builder2));
        assertEquals("Hash codes should match", builder1.hashCode(), builder2.hashCode());
    }

    public void testValidate_whenInvalidParameters_thenThrowException() {
        // Test null query builder
        HybridQueryBuilder builderWithNull = new HybridQueryBuilder();
        IllegalArgumentException nullException = assertThrows(IllegalArgumentException.class, () -> builderWithNull.add(null));
        assertEquals("inner hybrid query clause cannot be null", nullException.getMessage());
    }

    public void testVisit() {
        setUpClusterService();
        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder().add(
            NeuralQueryBuilder.builder().fieldName("test").queryText("test").build()
        ).add(new NeuralSparseQueryBuilder());
        List<QueryBuilder> visitedQueries = new ArrayList<>();
        hybridQueryBuilder.visit(createTestVisitor(visitedQueries));
        assertEquals(3, visitedQueries.size());
    }

    public void testFilter() {
        setUpClusterService();
        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder().add(
            NeuralQueryBuilder.builder().fieldName("test").queryText("test").build()
        ).add(new NeuralSparseQueryBuilder());
        // Test for Null filter Case
        QueryBuilder queryBuilder = hybridQueryBuilder.filter(null);
        assertEquals(queryBuilder, hybridQueryBuilder);

        // Test for Non-Null filter case and assert every field as expected
        HybridQueryBuilder updatedHybridQueryBuilder = (HybridQueryBuilder) hybridQueryBuilder.filter(new MatchAllQueryBuilder());
        assertEquals(updatedHybridQueryBuilder.queryName(), hybridQueryBuilder.queryName());
        assertEquals(updatedHybridQueryBuilder.paginationDepth(), hybridQueryBuilder.paginationDepth());
        NeuralQueryBuilder updatedNeuralQueryBuilder = (NeuralQueryBuilder) updatedHybridQueryBuilder.queries().get(0);
        assertEquals(new MatchAllQueryBuilder(), updatedNeuralQueryBuilder.queryfilter());
        BoolQueryBuilder updatedNeuralSparseQueryBuilder = (BoolQueryBuilder) updatedHybridQueryBuilder.queries().get(1);
        assertEquals(new NeuralSparseQueryBuilder(), updatedNeuralSparseQueryBuilder.must().get(0));
        assertEquals(new MatchAllQueryBuilder(), updatedNeuralSparseQueryBuilder.filter().get(0));
    }

    public void testExtractInnerHitsBuilders() {
        NestedQueryBuilder nestedQueryBuilder1 = new NestedQueryBuilder(
            "path1",
            new MatchQueryBuilder("testFieldName1", "testValue1"),
            ScoreMode.Max
        );
        nestedQueryBuilder1.innerHit(new InnerHitBuilder());
        NestedQueryBuilder nestedQueryBuilder2 = new NestedQueryBuilder(
            "path2",
            new MatchQueryBuilder("testFieldName2", "testValue2"),
            ScoreMode.Max
        );
        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder().add(nestedQueryBuilder1).add(nestedQueryBuilder2);
        Map<String, InnerHitContextBuilder> innerHitsMap = new HashMap<>();
        hybridQueryBuilder.extractInnerHitBuilders(innerHitsMap);
        assertEquals("path1", innerHitsMap.keySet().iterator().next());
        assertEquals(1, innerHitsMap.size());
    }

    public void testExtractInnerHitsBuilders_whenMultipleInnerHitsOnSamePath_thenFail() {
        InnerHitBuilder innerHitBuilder = new InnerHitBuilder();
        NestedQueryBuilder nestedQueryBuilder1 = new NestedQueryBuilder(
            "path1",
            new MatchQueryBuilder("testFieldName1", "testValue1"),
            ScoreMode.Max
        );
        nestedQueryBuilder1.innerHit(innerHitBuilder);
        NestedQueryBuilder nestedQueryBuilder2 = new NestedQueryBuilder(
            "path1",
            new MatchQueryBuilder("testFieldName1", "testValue2"),
            ScoreMode.Max
        );
        nestedQueryBuilder2.innerHit(innerHitBuilder);
        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder().add(nestedQueryBuilder1).add(nestedQueryBuilder2);
        Map<String, InnerHitContextBuilder> innerHitsMap = new HashMap<>();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryBuilder.extractInnerHitBuilders(innerHitsMap)
        );
        assertEquals("[inner_hits] already contains an entry for key [path1]", e.getMessage());
    }

    private Map<String, Object> getInnerMap(Object innerObject, String queryName, String fieldName) {
        if (!(innerObject instanceof Map)) {
            fail("field name does not map to nested object");
        }
        Map<String, Object> secondInnerMap = (Map<String, Object>) innerObject;
        assertTrue(secondInnerMap.containsKey(queryName));
        assertTrue(secondInnerMap.get(queryName) instanceof Map);
        Map<String, Object> neuralInnerMap = (Map<String, Object>) secondInnerMap.get(queryName);
        assertTrue(neuralInnerMap.containsKey(fieldName));
        assertTrue(neuralInnerMap.get(fieldName) instanceof Map);
        Map<String, Object> vectorFieldInnerMap = (Map<String, Object>) neuralInnerMap.get(fieldName);
        return vectorFieldInnerMap;
    }

    // ---- geometric_mean / harmonic_mean in fused mode ----

    private static FusionSpec normProcessorSpec(String normalization, String combination) {
        return new FusionSpec(
            FusionSpec.Shape.NORMALIZATION_PROCESSOR,
            combination,
            normalization,
            FusionSpec.DEFAULT_RANK_CONSTANT,
            new float[0]
        );
    }

    /**
     * The three means are all in fused scope, paired with every normalization the classic compatibility matrix allows them
     * with. Fused mode does not get its own opinion about pairings — widening the combination set only decides what may be
     * asked for; {@code ScoreNormalizationFactory}'s matrix still decides what is legal, which is the next test.
     */
    public void testRequireSupportedTechniques_acceptsGeometricAndHarmonicWhereClassicDoes() {
        for (String combination : List.of("geometric_mean", "harmonic_mean")) {
            // rrf belongs here as much as the score-based two: the classic matrix's rrf row lists all three means, and the
            // score-ranker exemption above only covers rrf + rrf, so a normalization-processor rrf + mean falls through to
            // the matrix and is admitted. It is the one newly reachable normalization, so it is the one worth naming.
            for (String normalization : List.of("min_max", "l2", "rrf")) {
                HybridQueryBuilder.requireSupportedTechniques(normProcessorSpec(normalization, combination));
            }
        }
    }

    /**
     * {@code z_score} allows only arithmetic_mean, and that check was <b>dead code</b> until the two means were admitted:
     * the combination-scope set used to reject them first, so nothing reached the matrix. This is the test that makes the
     * matrix load-bearing, and it asserts the message comes from the matrix rather than from the scope check — otherwise a
     * later narrowing of the scope set would silently take this case over again.
     */
    public void testRequireSupportedTechniques_refusesZScoreWithGeometricOrHarmonic() {
        for (String combination : List.of("geometric_mean", "harmonic_mean")) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> HybridQueryBuilder.requireSupportedTechniques(normProcessorSpec("z_score", combination))
            );
            assertThat(
                "the refusal must come from the pairing matrix, not the fused scope set",
                e.getMessage(),
                containsString("does not support combination [" + combination + "] with normalization [z_score]")
            );
            assertThat(e.getMessage(), containsString("supported combinations for that normalization are"));
        }
    }

    // ---- resolver (in-query `fusion`) usage metrics ----

    /** Stats on, counters zeroed, so an increment assertion below measures this test alone. */
    private void enableStatsForCounting() {
        org.opensearch.neuralsearch.settings.NeuralSearchSettingsAccessor accessor = mock(
            org.opensearch.neuralsearch.settings.NeuralSearchSettingsAccessor.class
        );
        when(accessor.isStatsEnabled()).thenReturn(true);
        org.opensearch.neuralsearch.stats.events.EventStatsManager.instance().initialize(accessor);
        org.opensearch.neuralsearch.stats.events.EventStatsManager.instance().reset();
    }

    private long statValue(org.opensearch.neuralsearch.stats.events.EventStatName name) {
        return name.getEventStat().getValue();
    }

    /**
     * The combined counter must keep counting every hybrid, and the resolver must also land in its own. This is the property
     * the whole plan rests on: a classic-to-resolver migration has to read as a shift in the mix, not as a fall in hybrid
     * usage, and that only holds while both are incremented from the same parse.
     */
    @SneakyThrows
    public void testUpdateQueryStats_countsAResolverHybridInBothTheCombinedAndTheResolverCounter() {
        enableStatsForCounting();

        HybridQueryBuilder.updateQueryStats(false, false, false, true);

        assertEquals("a fused hybrid is still a hybrid", 1L, statValue(EventStatName.HYBRID_QUERY_REQUESTS));
        assertEquals("and is counted as a resolver request too", 1L, statValue(EventStatName.HYBRID_QUERY_FUSION_REQUESTS));
    }

    /** And a classic hybrid must not touch the resolver counter, or the share is meaningless. */
    @SneakyThrows
    public void testUpdateQueryStats_doesNotCountAClassicHybridAsResolver() {
        enableStatsForCounting();

        HybridQueryBuilder.updateQueryStats(false, false, false, false);

        assertEquals(1L, statValue(EventStatName.HYBRID_QUERY_REQUESTS));
        assertEquals("a classic hybrid is not a resolver request", 0L, statValue(EventStatName.HYBRID_QUERY_FUSION_REQUESTS));
    }

    /**
     * The parse path end to end, which is what actually decides the number in production: a body carrying a {@code fusion}
     * block must increment both counters, and the same body without one only the combined counter. Pins the wiring at
     * {@code fromXContent}, which no other test covers — a refactor that split the fused and classic parse paths would
     * otherwise silently halve the combined total.
     */
    @SneakyThrows
    public void testFromXContent_aFusionBlockIncrementsTheResolverCounter() {
        enableStatsForCounting();
        NamedXContentRegistry registry = new NamedXContentRegistry(
            List.of(
                new NamedXContentRegistry.Entry(QueryBuilder.class, new ParseField(TermQueryBuilder.NAME), TermQueryBuilder::fromXContent)
            )
        );
        XContentParser parser = createParser(
            registry,
            org.opensearch.common.xcontent.XContentType.JSON.xContent(),
            new org.opensearch.core.common.bytes.BytesArray(
                "{\"queries\":[{\"term\":{\"text\":\"hello\"}},{\"term\":{\"text\":\"world\"}}],"
                    + "\"fusion\":{\"normalization\":{\"technique\":\"min_max\"},\"combination\":{\"technique\":\"arithmetic_mean\"}}}"
            )
        );
        parser.nextToken();

        HybridQueryBuilder.fromXContent(parser);

        assertEquals(1L, statValue(EventStatName.HYBRID_QUERY_REQUESTS));
        assertEquals(1L, statValue(EventStatName.HYBRID_QUERY_FUSION_REQUESTS));

        enableStatsForCounting();
        XContentParser classic = createParser(
            registry,
            org.opensearch.common.xcontent.XContentType.JSON.xContent(),
            new org.opensearch.core.common.bytes.BytesArray(
                "{\"queries\":[{\"term\":{\"text\":\"hello\"}},{\"term\":{\"text\":\"world\"}}]}"
            )
        );
        classic.nextToken();

        HybridQueryBuilder.fromXContent(classic);

        assertEquals(1L, statValue(EventStatName.HYBRID_QUERY_REQUESTS));
        assertEquals("no fusion block, no resolver count", 0L, statValue(EventStatName.HYBRID_QUERY_FUSION_REQUESTS));
    }

    private static FusionSpec specOf(String normalization, String combination) {
        FusionSpec.Shape shape = "rrf".equals(combination) && "rrf".equals(normalization)
            ? FusionSpec.Shape.SCORE_RANKER_PROCESSOR
            : FusionSpec.Shape.NORMALIZATION_PROCESSOR;
        return new FusionSpec(shape, combination, normalization, 60, new float[0]);
    }

    /**
     * Each technique the resolver can actually be configured with lands in its own counter, and only that one. Table-driven
     * because the point is the mapping, and a switch that fell through to the wrong branch would otherwise be invisible —
     * the totals would still add up.
     *
     * <p>Counted at rewrite rather than at parse, because with {@code fusion: "pipeline"} the techniques come from the
     * resolved search pipeline and are unknown until then.
     */
    @SneakyThrows
    public void testUpdateFusionTechniqueStats_countsEachTechniqueInItsOwnCounter() {
        Object[][] cases = {
            {
                "min_max",
                "arithmetic_mean",
                EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS },
            {
                "z_score",
                "arithmetic_mean",
                EventStatName.HYBRID_QUERY_FUSION_NORM_ZSCORE_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS },
            {
                "l2",
                "arithmetic_mean",
                EventStatName.HYBRID_QUERY_FUSION_NORM_L2_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS },
            { "rrf", "rrf", EventStatName.HYBRID_QUERY_FUSION_NORM_RRF_EXECUTIONS, EventStatName.HYBRID_QUERY_FUSION_COMB_RRF_EXECUTIONS },
            // Admitted into fused mode by #2031. Paired with min_max because the pairing matrix refuses z_score with
            // either mean, so min_max is what a request can actually carry.
            {
                "min_max",
                "geometric_mean",
                EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_GEOMETRIC_EXECUTIONS },
            {
                "min_max",
                "harmonic_mean",
                EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_HARMONIC_EXECUTIONS } };

        for (Object[] c : cases) {
            String normalization = (String) c[0];
            String combination = (String) c[1];
            EventStatName expectedNorm = (EventStatName) c[2];
            EventStatName expectedComb = (EventStatName) c[3];
            enableStatsForCounting();

            HybridQueryBuilder.updateFusionTechniqueStats(specOf(normalization, combination));

            for (EventStatName name : List.of(
                EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_NORM_ZSCORE_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_NORM_L2_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_NORM_RRF_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_RRF_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_GEOMETRIC_EXECUTIONS,
                EventStatName.HYBRID_QUERY_FUSION_COMB_HARMONIC_EXECUTIONS
            )) {
                long expected = (name == expectedNorm || name == expectedComb) ? 1L : 0L;
                assertEquals(normalization + "/" + combination + " -> " + name, expected, statValue(name));
            }
        }
    }

    /**
     * A technique outside the resolver's scope counts nothing rather than counting as something else.
     * {@code requireSupportedTechniques} rejects these before this is reached, so it is unreachable today — the assertion is
     * about which way it fails if that scope ever widens and this mapping is not extended.
     *
     * <p>Named with values no technique will ever have. This case previously used geometric_mean/harmonic_mean, which #2031
     * then admitted into fused mode — at which point the test was asserting that a legitimate configuration is counted
     * nowhere, and it passed. That is the failure this mapping's coupling to the allowlists has to be read against.
     */
    @SneakyThrows
    public void testUpdateFusionTechniqueStats_anUnknownTechniqueIsNotMiscounted() {
        enableStatsForCounting();

        HybridQueryBuilder.updateFusionTechniqueStats(specOf("no_such_normalization", "no_such_combination"));

        for (EventStatName name : List.of(
            EventStatName.HYBRID_QUERY_FUSION_NORM_MINMAX_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_NORM_ZSCORE_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_NORM_L2_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_NORM_RRF_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_ARITHMETIC_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_RRF_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_GEOMETRIC_EXECUTIONS,
            EventStatName.HYBRID_QUERY_FUSION_COMB_HARMONIC_EXECUTIONS
        )) {
            assertEquals("a missing series beats an inflated one: " + name, 0L, statValue(name));
        }
    }

    private void initKNNSettings() {
        Set<Setting<?>> defaultClusterSettings = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        defaultClusterSettings.addAll(
            KNNSettings.state()
                .getSettings()
                .stream()
                .filter(s -> s.getProperties().contains(Setting.Property.NodeScope))
                .collect(Collectors.toList())
        );
        // The fused fast-path fetch gate reads its budget off this same ClusterService, so its settings have to be
        // registered here as well -- otherwise any test that ARMS the fast path dies with "setting has not been
        // registered" rather than exercising the gate.
        defaultClusterSettings.add(org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_ENABLED);
        defaultClusterSettings.add(org.opensearch.neuralsearch.settings.NeuralSearchSettings.MAX_FUSION_LEG_SEARCHES);
        defaultClusterSettings.add(org.opensearch.neuralsearch.settings.NeuralSearchSettings.HYBRID_FUSION_FAST_PATH_FETCH_BUDGET);
        when(clusterService.getClusterSettings()).thenReturn(new ClusterSettings(Settings.EMPTY, defaultClusterSettings));
        KNNSettings.state().setClusterService(clusterService);
    }

    private static IndexMetadata getIndexMetadata() {
        Map<String, String> remoteCustomData = Map.of(
            RemoteStoreEnums.PathType.NAME,
            HASHED_PREFIX.name(),
            RemoteStoreEnums.PathHashAlgorithm.NAME,
            RemoteStoreEnums.PathHashAlgorithm.FNV_1A_BASE64.name(),
            IndexMetadata.TRANSLOG_METADATA_KEY,
            "false"
        );
        Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            .build();
        IndexMetadata indexMetadata = new IndexMetadata.Builder("test").settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putCustom(IndexMetadata.REMOTE_STORE_CUSTOM_KEY, remoteCustomData)
            .build();
        return indexMetadata;
    }
}
