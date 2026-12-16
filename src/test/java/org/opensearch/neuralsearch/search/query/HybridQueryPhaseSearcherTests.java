/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.search.query;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.index.mapper.SeqNoFieldMapper.PRIMARY_TERM_NAME;
import static org.opensearch.index.remote.RemoteStoreEnums.PathType.HASHED_PREFIX;
import static org.opensearch.neuralsearch.common.MinClusterVersionUtil.MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD;
import static org.opensearch.neuralsearch.search.util.HybridSearchResultFormatUtil.isHybridQueryStartStopElement;

import java.io.IOException;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.DoubleValuesSource;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.opensearch.common.lucene.search.function.FunctionScoreQuery;
import org.opensearch.common.lucene.search.function.ScriptScoreQuery;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.search.join.ToChildBlockJoinQuery;
import org.apache.lucene.store.Directory;
import org.junit.Before;
import org.opensearch.Version;
import org.opensearch.script.Script;
import org.opensearch.script.ScoreScript;
import org.opensearch.action.search.SearchType;
import org.opensearch.action.OriginalIndices;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.UUIDs;
import org.opensearch.common.lucene.search.Queries;
import org.opensearch.common.lucene.search.TopDocsAndMaxScore;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.TextFieldMapper;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.ConstantScoreQueryBuilder;
import org.opensearch.index.query.DisMaxQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.ParsedQuery;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.QueryShardContext;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.remote.RemoteStoreEnums;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.SearchOperationListener;
import org.opensearch.neuralsearch.query.HybridQuery;
import org.opensearch.neuralsearch.query.HybridQueryBuilder;
import org.opensearch.neuralsearch.query.HybridQueryContext;
import org.opensearch.neuralsearch.util.NeuralSearchClusterTestUtils;
import org.opensearch.neuralsearch.sparse.data.SparseVector;
import org.opensearch.neuralsearch.sparse.query.SparseQueryContext;
import org.opensearch.neuralsearch.sparse.query.SparseVectorQuery;
import org.opensearch.index.search.OpenSearchToParentBlockJoinQuery;
import org.opensearch.neuralsearch.query.OpenSearchQueryTestCase;
import org.opensearch.neuralsearch.search.collector.HybridQueryCollectorContextSpecFactory;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.search.aggregations.AggregationProcessor;
import org.opensearch.search.internal.ContextIndexSearcher;
import org.opensearch.search.internal.SearchContext;

import com.carrotsearch.randomizedtesting.RandomizedTest;

import lombok.SneakyThrows;
import org.opensearch.search.query.QueryCollectorContext;
import org.opensearch.search.query.QueryCollectorContextSpecRegistry;
import org.opensearch.search.query.QuerySearchResult;

public class HybridQueryPhaseSearcherTests extends OpenSearchQueryTestCase {
    private static final String TEXT_FIELD_NAME = "field";
    private static final String TEST_DOC_TEXT1 = "Hello world";
    private static final String TEST_DOC_TEXT2 = "Hi to this place";
    private static final String TEST_DOC_TEXT3 = "We would like to welcome everyone";
    private static final String TEST_DOC_TEXT4 = "This is really nice place to be";
    private static final String QUERY_TEXT1 = "hello";
    private static final String QUERY_TEXT2 = "randomkeyword";
    private static final Index dummyIndex = new Index("dummy", "dummy");

    @Before
    public void setup() throws Exception {
        super.setUp();
        QueryCollectorContextSpecRegistry.registerFactory(new HybridQueryCollectorContextSpecFactory());
        // every node on the version under development, so the shard check is the visitor-based one unless a test lowers it
        NeuralSearchClusterTestUtils.setUpClusterService();
    }

    public void testQueryType_whenHybridQueryWithDfsQueryThenFetchSearchType_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        SearchContext searchContext = mock(SearchContext.class);
        when(searchContext.searchType()).thenReturn(SearchType.DFS_QUERY_THEN_FETCH);

        HybridQuery hybridQuery = new HybridQuery(
            List.of(new MatchNoDocsQuery()),
            HybridQueryContext.builder().paginationDepth(10).build()
        );

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(searchContext, null, hybridQuery, new LinkedList<>(), false, false)
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query does not support search_type [dfs_query_then_fetch]")
        );
    }

    @SneakyThrows
    public void testQueryType_whenQueryIsHybrid_thenCallHybridDocCollector() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = spy(new HybridQueryPhaseSearcher());
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        MapperService mapperService = createMapperService();
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();

        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT2, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT3, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        // Add multiple term queries to simulate a complex hybrid query
        TermQueryBuilder termSubQuery1 = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1);
        TermQueryBuilder termSubQuery2 = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2);
        queryBuilder.add(termSubQuery1);
        queryBuilder.add(termSubQuery2);
        queryBuilder.paginationDepth(10);

        Query query = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);

        releaseResources(directory, w, reader);

        verify(hybridQueryPhaseSearcher, atLeastOnce()).searchWith(any(), any(), any(), any(), anyBoolean(), anyBoolean());
    }

    @SneakyThrows
    public void testQueryType_whenQueryIsNotHybrid_thenDoNotCallHybridDocCollector() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = spy(new HybridQueryPhaseSearcher());
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        MapperService mapperService = createMapperService();
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();

        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT2, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT3, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.queryResult()).thenReturn(new QuerySearchResult());
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        TermQueryBuilder termSubQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1);

        Query query = termSubQuery.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testQueryResult_whenOneSubQueryWithHits_thenHybridResultsAreSet() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = spy(new HybridQueryPhaseSearcher());
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        MapperService mapperService = createMapperService();
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        int docId2 = RandomizedTest.randomInt();
        int docId3 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId2, TEST_DOC_TEXT2, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId3, TEST_DOC_TEXT3, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(3);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        TermQueryBuilder termSubQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1);
        queryBuilder.add(termSubQuery);
        queryBuilder.paginationDepth(10);

        Query query = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(4, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testQueryResult_whenMultipleTextSubQueriesWithSomeHits_thenHybridResultsAreSet() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        MapperService mapperService = createMapperService();
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.add(QueryBuilders.matchAllQuery());
        queryBuilder.paginationDepth(10);

        Query query = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(7, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridWrappedIntoBool_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.hasNested()).thenReturn(false);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        TermQueryBuilder termQuery3 = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1);

        BoolQueryBuilder boolQueryBuilder = QueryBuilders.boolQuery().should(queryBuilder).should(termQuery3);

        Query query = boolQueryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridNestedInHybrid_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.hasNested()).thenReturn(false);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);

        HybridQueryBuilder nestedQueryBuilder = new HybridQueryBuilder();
        nestedQueryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        nestedQueryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        nestedQueryBuilder.paginationDepth(10);
        queryBuilder.add(nestedQueryBuilder);

        Query query = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query cannot be nested in another hybrid query")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridNestedInDisjunctionQuery_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.hasNested()).thenReturn(false);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        // Create a HybridQueryBuilder
        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();
        hybridQueryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        hybridQueryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        hybridQueryBuilder.paginationDepth(10);

        // Create a regular term query
        TermQueryBuilder termQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2);

        // Create a disjunction query (OR) with the hybrid query and the term query
        DisMaxQueryBuilder disjunctionMaxQueryBuilder = QueryBuilders.disMaxQuery().add(hybridQueryBuilder).add(termQuery);

        Query query = disjunctionMaxQueryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridWrappedIntoBoolAndIncorrectStructure_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field");
            b.field("type", "text")
                .field("fielddata", true)
                .startObject("fielddata_frequency_filter")
                .field("min", 2d)
                .field("min_segment_size", 1000)
                .endObject();
            b.endObject();
            b.startObject("user");
            b.field("type", "nested");
            b.endObject();
        }));

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);

        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        builder.add(Queries.newNonNestedFilter(), BooleanClause.Occur.FILTER)
            .add(queryBuilder.toQuery(mockQueryShardContext), BooleanClause.Occur.SHOULD);
        Query query = builder.build();

        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridWrappedIntoBoolBecauseOfNested_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);

        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field");
            b.field("type", "text")
                .field("fielddata", true)
                .startObject("fielddata_frequency_filter")
                .field("min", 2d)
                .field("min_segment_size", 1000)
                .endObject();
            b.endObject();
            b.startObject("user");
            b.field("type", "nested");
            b.endObject();
        }));

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        when(mockQueryShardContext.getMapperService()).thenReturn(mapperService);
        when(mockQueryShardContext.simpleMatchToIndexNames(anyString())).thenReturn(Set.of(TEXT_FIELD_NAME));
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        int docId2 = RandomizedTest.randomInt();
        int docId3 = RandomizedTest.randomInt();
        int docId4 = RandomizedTest.randomInt();
        w.addDocument(document(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId2, TEST_DOC_TEXT2, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId3, TEST_DOC_TEXT3, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId4, TEST_DOC_TEXT4, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);

        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        builder.add(queryBuilder.toQuery(mockQueryShardContext), BooleanClause.Occur.MUST)
            .add(Queries.newNonNestedFilter(), BooleanClause.Occur.FILTER);
        Query query = builder.build();

        when(searchContext.query()).thenReturn(query);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(hybridQuery));

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(5, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridWrappedIntoBoolBecauseOfInnerHitsCollapse_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);

        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field");
            b.field("type", "text")
                .field("fielddata", true)
                .startObject("fielddata_frequency_filter")
                .field("min", 2d)
                .field("min_segment_size", 1000)
                .endObject();
            b.endObject();
            b.startObject("user");
            b.field("type", "nested");
            b.endObject();
        }));

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        when(mockQueryShardContext.getMapperService()).thenReturn(mapperService);
        when(mockQueryShardContext.simpleMatchToIndexNames(anyString())).thenReturn(Set.of(TEXT_FIELD_NAME));
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        int docId2 = RandomizedTest.randomInt();
        int docId3 = RandomizedTest.randomInt();
        int docId4 = RandomizedTest.randomInt();
        w.addDocument(document(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId2, TEST_DOC_TEXT2, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId3, TEST_DOC_TEXT3, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId4, TEST_DOC_TEXT4, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);

        MatchAllQueryBuilder matchAllQueryBuilder = new MatchAllQueryBuilder();

        BoolQueryBuilder boolQueryBuilder = QueryBuilders.boolQuery().must(queryBuilder).filter(matchAllQueryBuilder);
        Query query = boolQueryBuilder.toQuery(mockQueryShardContext);

        when(searchContext.query()).thenReturn(query);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(hybridQuery));

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(5, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenShardIsNotPartOfSlice_thenEmptyResult() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        MapperService mapperService = createMapperService();
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(document(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.addDocument(document(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT2, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(2);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        // the slice does not include this shard, so the query that reaches it is the slice's match-no-docs query
        Query query = new MatchNoDocsQuery("this shard is not part of the slice");
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(hybridQuery));

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, new LinkedList<>(), false, false);

        // the same result the hybrid collector returns for a shard without any matching document
        assertNotNull(querySearchResult.topDocs());
        TopDocs topDocs = querySearchResult.topDocs().topDocs;
        assertEquals(0, topDocs.totalHits.value());
        assertEquals(0, topDocs.scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testBoolQuery_whenTooManyNestedLevels_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);
        when(mapperService.hasNested()).thenReturn(false);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        Query query = createNestedBoolQuery(
            QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1).toQuery(mockQueryShardContext),
            QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2).toQuery(mockQueryShardContext),
            (int) (MapperService.INDEX_MAPPING_DEPTH_LIMIT_SETTING.getDefault(null) + 1)
        );

        when(searchContext.query()).thenReturn(query);

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertTrue(topDocs.totalHits.value() > 0);
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertTrue(scoreDocs.length > 0);
        assertFalse(isHybridQueryStartStopElement(scoreDocs[0]));
        assertFalse(isHybridQueryStartStopElement(scoreDocs[scoreDocs.length - 1]));

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testAggsProcessor_whenGettingAggsProcessor_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        SearchContext searchContext = mock(SearchContext.class);
        AggregationProcessor aggregationProcessor = hybridQueryPhaseSearcher.aggregationProcessor(searchContext);
        assertNotNull(aggregationProcessor);
        assertTrue(aggregationProcessor instanceof HybridAggregationProcessor);
    }

    @SneakyThrows
    public void testAggregations_whenMetricAggregation_thenSuccessful() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = spy(new HybridQueryPhaseSearcher());
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        MapperService mapperService = createMapperService();
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();

        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT2, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT3, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();

        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        // Add multiple queries to simulate a complex hybrid query
        TermQueryBuilder termSubQuery1 = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1);
        TermQueryBuilder termSubQuery2 = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2);
        queryBuilder.add(termSubQuery1);
        queryBuilder.add(termSubQuery2);
        queryBuilder.paginationDepth(10);

        Query query = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.query()).thenReturn(query);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);

        releaseResources(directory, w, reader);

        verify(hybridQueryPhaseSearcher, atLeastOnce()).searchWith(any(), any(), any(), any(), anyBoolean(), anyBoolean());
    }

    @SneakyThrows
    public void testAliasWithFilter_whenHybridWrappedIntoBoolBecauseOfIndexAlias_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);

        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field");
            b.field("type", "text")
                .field("fielddata", true)
                .startObject("fielddata_frequency_filter")
                .field("min", 2d)
                .field("min_segment_size", 1000)
                .endObject();
            b.endObject();
        }));

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        when(mockQueryShardContext.getMapperService()).thenReturn(mapperService);
        when(mockQueryShardContext.simpleMatchToIndexNames(anyString())).thenReturn(Set.of(TEXT_FIELD_NAME));

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        int docId2 = RandomizedTest.randomInt();
        int docId3 = RandomizedTest.randomInt();
        int docId4 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId2, TEST_DOC_TEXT2, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId3, TEST_DOC_TEXT3, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId4, TEST_DOC_TEXT4, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query termFilter = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1).toQuery(mockQueryShardContext);

        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        builder.add(queryBuilder.toQuery(mockQueryShardContext), BooleanClause.Occur.SHOULD).add(termFilter, BooleanClause.Occur.FILTER);
        Query query = builder.build();

        when(searchContext.query()).thenReturn(query);
        when(searchContext.aliasFilter()).thenReturn(termFilter);

        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(hybridQuery));

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(5, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridWrappedIntoBoolBecauseOfSecurityDlsRules_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = spy(new HybridQueryPhaseSearcher());
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        MapperService mapperService = createMapperService();
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        int docId2 = RandomizedTest.randomInt();
        int docId3 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId2, TEST_DOC_TEXT2, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId3, TEST_DOC_TEXT3, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(3);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);
        // the hybrid path reads the depth limit once a sub-query is a wrapper, as DLS makes each of them
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder hybridQueryBuilder = new HybridQueryBuilder();

        TermQueryBuilder termSubQuery = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1);
        hybridQueryBuilder.add(termSubQuery);
        hybridQueryBuilder.paginationDepth(10);

        ConstantScoreQueryBuilder dlsQuery = QueryBuilders.constantScoreQuery(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));

        Query query = new BooleanQuery.Builder().add(dlsQuery.toQuery(mockQueryShardContext), BooleanClause.Occur.SHOULD)
            .add(hybridQueryBuilder.toQuery(mockQueryShardContext), BooleanClause.Occur.MUST)
            .build();
        when(searchContext.query()).thenReturn(query);

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(4, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridWrappedIntoBoolBecauseOfNestedAndSecurityDlsRules_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);

        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field");
            b.field("type", "text")
                .field("fielddata", true)
                .startObject("fielddata_frequency_filter")
                .field("min", 2d)
                .field("min_segment_size", 1000)
                .endObject();
            b.endObject();
            b.startObject("user");
            b.field("type", "nested");
            b.endObject();
        }));

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        when(mockQueryShardContext.getMapperService()).thenReturn(mapperService);
        when(mockQueryShardContext.simpleMatchToIndexNames(anyString())).thenReturn(Set.of(TEXT_FIELD_NAME));
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        int docId2 = RandomizedTest.randomInt();
        int docId3 = RandomizedTest.randomInt();
        int docId4 = RandomizedTest.randomInt();
        w.addDocument(document(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId2, TEST_DOC_TEXT2, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId3, TEST_DOC_TEXT3, ft));
        w.addDocument(document(TEXT_FIELD_NAME, docId4, TEST_DOC_TEXT4, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);

        BooleanQuery.Builder dlsBuilder = new BooleanQuery.Builder();
        dlsBuilder.add(
            QueryBuilders.constantScoreQuery(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2)).toQuery(mockQueryShardContext),
            BooleanClause.Occur.SHOULD
        )
            .add(
                new ToChildBlockJoinQuery(
                    QueryBuilders.constantScoreQuery(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2)).toQuery(mockQueryShardContext),
                    mock(BitSetProducer.class)
                ),
                BooleanClause.Occur.SHOULD
            )
            .add(queryBuilder.toQuery(mockQueryShardContext), BooleanClause.Occur.MUST);
        BooleanQuery.Builder nestedBuilder = new BooleanQuery.Builder();
        nestedBuilder.add(dlsBuilder.build(), BooleanClause.Occur.MUST).add(Queries.newNonNestedFilter(), BooleanClause.Occur.FILTER);
        Query query = nestedBuilder.build();

        when(searchContext.query()).thenReturn(query);
        Query dlsQuery = dlsBuilder.build();
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(dlsQuery));

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(5, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testWrappedHybridQuery_whenHybridWrappedIntoBoolBecauseOfAliasFilterAndSecurityDlsRules_thenSuccess() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);

        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("field");
            b.field("type", "text")
                .field("fielddata", true)
                .startObject("fielddata_frequency_filter")
                .field("min", 2d)
                .field("min_segment_size", 1000)
                .endObject();
            b.endObject();
        }));

        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) mapperService.fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        when(mockQueryShardContext.getMapperService()).thenReturn(mapperService);
        when(mockQueryShardContext.simpleMatchToIndexNames(anyString())).thenReturn(Set.of(TEXT_FIELD_NAME));

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        int docId1 = RandomizedTest.randomInt();
        int docId2 = RandomizedTest.randomInt();
        int docId3 = RandomizedTest.randomInt();
        int docId4 = RandomizedTest.randomInt();
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId1, TEST_DOC_TEXT1, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId2, TEST_DOC_TEXT2, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId3, TEST_DOC_TEXT3, ft));
        w.addDocument(getDocument(TEXT_FIELD_NAME, docId4, TEST_DOC_TEXT4, ft));
        w.commit();

        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);

        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );

        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);
        // the hybrid path reads the depth limit once a sub-query is a wrapper, as DLS makes each of them
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();

        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);

        BooleanQuery.Builder dlsQueryBuilder = new BooleanQuery.Builder();
        dlsQueryBuilder.add(
            QueryBuilders.constantScoreQuery(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2)).toQuery(mockQueryShardContext),
            BooleanClause.Occur.SHOULD
        ).add(queryBuilder.toQuery(mockQueryShardContext), BooleanClause.Occur.MUST);

        Query aliasTermFilter = QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1).toQuery(mockQueryShardContext);
        BooleanQuery.Builder aliasQueryBuilder = new BooleanQuery.Builder();
        aliasQueryBuilder.add(dlsQueryBuilder.build(), BooleanClause.Occur.MUST).add(aliasTermFilter, BooleanClause.Occur.FILTER);
        Query query = aliasQueryBuilder.build();

        when(searchContext.query()).thenReturn(query);
        when(searchContext.aliasFilter()).thenReturn(aliasTermFilter);

        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        when(searchContext.parsedQuery()).thenReturn(new ParsedQuery(hybridQuery));

        hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        hybridQueryPhaseSearcher.aggregationProcessor(searchContext).postProcess(searchContext);

        assertNotNull(querySearchResult.topDocs());
        TopDocsAndMaxScore topDocsAndMaxScore = querySearchResult.topDocs();
        TopDocs topDocs = topDocsAndMaxScore.topDocs;
        assertEquals(1, topDocs.totalHits.value());
        ScoreDoc[] scoreDocs = topDocs.scoreDocs;
        assertNotNull(scoreDocs);
        assertEquals(5, scoreDocs.length);

        releaseResources(directory, w, reader);
    }

    private void releaseResources(Directory directory, IndexWriter w, IndexReader reader) throws IOException {
        w.close();
        reader.close();
        directory.close();
    }

    private BooleanQuery createNestedBoolQuery(final Query query1, final Query query2, int level) {
        if (level == 0) {
            BooleanQuery.Builder builder = new BooleanQuery.Builder();
            builder.add(query1, BooleanClause.Occur.SHOULD).add(query2, BooleanClause.Occur.SHOULD);
            return builder.build();
        }
        BooleanQuery.Builder builder = new BooleanQuery.Builder();
        builder.add(createNestedBoolQuery(query1, query2, level - 1), BooleanClause.Occur.MUST);
        return builder.build();
    }

    private static Document document(final String fieldName, int docId, final String fieldValue, final FieldType ft) {
        Document doc = new Document();
        doc.add(new TextField("id", Integer.toString(docId), Field.Store.YES));
        doc.add(new Field(fieldName, fieldValue, ft));
        doc.add(new NumericDocValuesField(PRIMARY_TERM_NAME, 0));
        return doc;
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

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInFunctionScore_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        // Create HybridQuery and wrap it in FunctionScoreQuery
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        Query query = new FunctionScoreQuery(hybridQuery, (Float) null, Float.MAX_VALUE);
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInConstantScore_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        // Create HybridQuery and wrap it in ConstantScoreQuery
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        Query query = new ConstantScoreQuery(hybridQuery);
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInFunctionScoreWrappingConstantScore_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        // Create HybridQuery nested in ConstantScoreQuery nested in FunctionScoreQuery
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        Query constantScoreQuery = new ConstantScoreQuery(hybridQuery);
        Query query = new FunctionScoreQuery(constantScoreQuery, (Float) null, Float.MAX_VALUE);
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInScriptScore_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        Query query = new ScriptScoreQuery(
            hybridQuery,
            new Script("_score"),
            mock(ScoreScript.LeafFactory.class),
            null,
            "test_index",
            0,
            Version.CURRENT
        );
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInBoolInsideFunctionScore_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        // function_score(bool(must: hybrid)) — mixed nesting across type boundaries
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        BooleanQuery boolWrapper = new BooleanQuery.Builder().add(hybridQuery, BooleanClause.Occur.MUST).build();
        Query query = new FunctionScoreQuery(boolWrapper, (Float) null, Float.MAX_VALUE);
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInFunctionScoreInsideBool_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        // bool(should: function_score(hybrid)) — wrapper query inside bool
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        Query functionScoreWrapper = new FunctionScoreQuery(hybridQuery, (Float) null, Float.MAX_VALUE);
        BooleanQuery query = new BooleanQuery.Builder().add(functionScoreWrapper, BooleanClause.Occur.SHOULD).build();
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInDisMaxInsideBool_thenFail() {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        // bool(must: dis_max(hybrid)) — dis_max inside bool, crossing type boundaries
        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query hybridQuery = queryBuilder.toQuery(mockQueryShardContext);
        DisjunctionMaxQuery disMaxWrapper = new DisjunctionMaxQuery(List.of(hybridQuery), 0.0f);
        BooleanQuery query = new BooleanQuery.Builder().add(disMaxWrapper, BooleanClause.Occur.MUST).build();
        when(searchContext.query()).thenReturn(query);

        IllegalArgumentException exception = expectThrows(
            IllegalArgumentException.class,
            () -> hybridQueryPhaseSearcher.searchWith(
                searchContext,
                contextIndexSearcher,
                query,
                collectors,
                hasFilterCollector,
                hasTimeout
            )
        );

        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );

        releaseResources(directory, w, reader);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInBoostQuery_thenFail() {
        assertWrappedHybridQueryFails(hybridQuery -> new BoostQuery(hybridQuery, 2.0f));
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInBoostingQuery_thenFail() {
        assertWrappedHybridQueryFails(
            hybridQuery -> org.apache.lucene.queries.function.FunctionScoreQuery.boostByQuery(hybridQuery, new MatchNoDocsQuery(), 0.5f)
        );
    }

    /**
     * A bool hands its non-MUST clauses to a second sub-visitor it asks for itself; the wrapper still costs one level of
     * depth, so a hybrid as deep as the limit allows is found.
     */
    @SneakyThrows
    public void testSearchWith_whenHybridIsAtTheDepthLimitBelowBoolShouldClauses_thenFail() {
        int depthLimit = MapperService.INDEX_MAPPING_DEPTH_LIMIT_SETTING.getDefault(Settings.EMPTY).intValue();
        assertWrappedHybridQueryFails(hybridQuery -> {
            Query query = hybridQuery;
            for (int i = 0; i < depthLimit; i++) {
                query = new BooleanQuery.Builder().add(query, BooleanClause.Occur.SHOULD)
                    .add(new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)), BooleanClause.Occur.SHOULD)
                    .build();
            }
            return query;
        });
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInLuceneFunctionScoreQuery_thenFail() {
        assertWrappedHybridQueryFails(
            hybridQuery -> new org.apache.lucene.queries.function.FunctionScoreQuery(hybridQuery, DoubleValuesSource.constant(2.0))
        );
    }

    /**
     * {@code MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD} has to name the first release whose shards run the
     * visitor-based check. While that release is not out, the only version it can be is the one under development: a released
     * version below it is one whose nodes pass the gate but run the earlier check, so an upgraded shard would refuse what they
     * serve.
     *
     * <p>Deliberately fails when the branch's core version moves past the constant, which is the moment the constant has to
     * be raised with it, unless the check shipped in that version. Delete this test in the release that ships the check: from
     * then on the constant names a released version and {@code Version.CURRENT} is legitimately ahead of it.
     */
    public void testWrappedHybridRefusalMinimumVersion_isNotBehindTheVersionUnderDevelopment() {
        assertTrue(
            "["
                + MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD
                + "] is behind the version under development ["
                + Version.CURRENT
                + "], so it names a release that cannot contain the visitor-based wrapped hybrid check",
            MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD.onOrAfter(Version.CURRENT)
        );
    }

    /** The shape the gate exists for: an older shard serves a hybrid in a boosting positive clause, so a mixed cluster does too. */
    public void testContainsWrappedHybridQuery_whenHybridInBoostingPositiveAndClusterIsMixed_thenNotFound() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertFalse(HybridQueryPhaseSearcher.containsWrappedHybridQuery(boostingPositive(simpleHybridQuery()), () -> 20));
    }

    public void testContainsWrappedHybridQuery_whenHybridInBoostingPositiveAndEveryNodeHasTheCheck_thenFound() {
        NeuralSearchClusterTestUtils.setUpClusterService(MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD);
        assertTrue(HybridQueryPhaseSearcher.containsWrappedHybridQuery(boostingPositive(simpleHybridQuery()), () -> 20));
    }

    /** A wrapper the earlier check already refused stays refused while the gate is closed. */
    public void testContainsWrappedHybridQuery_whenHybridInFunctionScoreAndClusterIsMixed_thenFound() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        Query query = new BooleanQuery.Builder().add(
            new FunctionScoreQuery(simpleHybridQuery(), (Float) null, Float.MAX_VALUE),
            BooleanClause.Occur.SHOULD
        ).build();
        assertTrue(HybridQueryPhaseSearcher.containsWrappedHybridQuery(query, () -> 20));
    }

    /**
     * Below a script_score everything is looked into, nested and neural_sparse filters included, as the earlier check does,
     * so these shapes are refused whether or not every node has the visitor-based check: nothing refused before is served.
     */
    public void testContainsWrappedHybridQuery_whenHybridUnderNestedInScriptScore_thenFoundWhetherOrNotClusterIsMixed() {
        Query query = scriptScore(nested(simpleHybridQuery()));
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertTrue(HybridQueryPhaseSearcher.containsWrappedHybridQuery(query, () -> 20));
        NeuralSearchClusterTestUtils.setUpClusterService(MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD);
        assertTrue(HybridQueryPhaseSearcher.containsWrappedHybridQuery(query, () -> 20));
    }

    public void testContainsWrappedHybridQuery_whenHybridInNeuralSparseFilterInScriptScore_thenFoundWhetherOrNotClusterIsMixed() {
        Query query = scriptScore(neuralSparseFilteredBy(simpleHybridQuery()));
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertTrue(HybridQueryPhaseSearcher.containsWrappedHybridQuery(query, () -> 20));
        NeuralSearchClusterTestUtils.setUpClusterService(MINIMAL_SUPPORTED_VERSION_WRAPPED_HYBRID_REFUSAL_ON_SHARD);
        assertTrue(HybridQueryPhaseSearcher.containsWrappedHybridQuery(query, () -> 20));
    }

    /** Outside a script_score, a hybrid under nested or in a neural_sparse filter is left alone, as the earlier check does. */
    public void testContainsWrappedHybridQuery_whenHybridUnderNestedOrInNeuralSparseFilterInBool_thenNotFound() {
        Query nestedInBool = new BooleanQuery.Builder().add(nested(simpleHybridQuery()), BooleanClause.Occur.SHOULD)
            .add(new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)), BooleanClause.Occur.SHOULD)
            .build();
        Query sparseInBool = new BooleanQuery.Builder().add(neuralSparseFilteredBy(simpleHybridQuery()), BooleanClause.Occur.SHOULD)
            .add(new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)), BooleanClause.Occur.SHOULD)
            .build();
        assertFalse(HybridQueryPhaseSearcher.containsWrappedHybridQuery(nestedInBool, () -> 20));
        assertFalse(HybridQueryPhaseSearcher.containsWrappedHybridQuery(sparseInBool, () -> 20));
    }

    /** Through searchWith, the script_score rule refuses a hybrid under nested there once every node has the new check. */
    @SneakyThrows
    public void testSearchWith_whenHybridUnderNestedInScriptScore_thenFail() {
        assertWrappedHybridQueryFails(hybridQuery -> scriptScore(nested(hybridQuery)));
    }

    /**
     * Through searchWith while the cluster is mixed: the earlier check serves a top-level hybrid holding function_score{hybrid},
     * so this fails if the query phase stopped asking the gate which check to run (the open-gate twin is
     * testSearchWith_whenTopLevelHybridHoldsFunctionScoreHybrid_thenFail).
     */
    @SneakyThrows
    public void testSearchWith_whenTopLevelHybridHoldsFunctionScoreHybridAndClusterIsMixed_thenRuns() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        searchWithWrappedHybridQuery(hybridQuery -> hybridHolding(new FunctionScoreQuery(hybridQuery, (Float) null, Float.MAX_VALUE)));
    }

    /** Like the visitor-based check, the earlier one does not read the depth limit for a leaf query. */
    public void testContainsWrappedHybridQuery_whenLeafQueryAndClusterIsMixed_thenDepthLimitNotRead() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertFalse(HybridQueryPhaseSearcher.containsWrappedHybridQuery(new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)), () -> {
            throw new AssertionError("the depth limit must not be read for a leaf query");
        }));
    }

    /** The earlier check walks a dis_max with no hybrid inside to the end and finds nothing. */
    public void testContainsWrappedHybridQuery_whenDisMaxOfTermQueriesAndClusterIsMixed_thenNotFound() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        Query query = new DisjunctionMaxQuery(
            List.of(new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)), new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT2))),
            0.0f
        );
        assertFalse(HybridQueryPhaseSearcher.containsWrappedHybridQuery(query, () -> 20));
    }

    // The dis_max, constant_score, boost and depth-limit shapes above, through searchWith while the cluster is mixed: setup()
    // puts every node on the version under development, so the tests above run the visitor-based check, and these the
    // earlier one (LegacyWrappedHybridQueryCheck)

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInDisjunctionQueryAndClusterIsMixed_thenFail() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertWrappedHybridQueryFails(
            hybridQuery -> new DisjunctionMaxQuery(List.of(hybridQuery, new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT2))), 0.0f)
        );
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInDisMaxInsideBoolAndClusterIsMixed_thenFail() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertWrappedHybridQueryFails(
            hybridQuery -> new BooleanQuery.Builder().add(new DisjunctionMaxQuery(List.of(hybridQuery), 0.0f), BooleanClause.Occur.MUST)
                .build()
        );
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInConstantScoreAndClusterIsMixed_thenFail() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertWrappedHybridQueryFails(ConstantScoreQuery::new);
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInFunctionScoreWrappingConstantScoreAndClusterIsMixed_thenFail() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertWrappedHybridQueryFails(
            hybridQuery -> new FunctionScoreQuery(new ConstantScoreQuery(hybridQuery), (Float) null, Float.MAX_VALUE)
        );
    }

    @SneakyThrows
    public void testSearchWith_whenHybridNestedInBoostQueryAndClusterIsMixed_thenFail() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        assertWrappedHybridQueryFails(hybridQuery -> new BoostQuery(hybridQuery, 2.0f));
    }

    @SneakyThrows
    public void testSearchWith_whenHybridIsAtTheDepthLimitBelowBoolShouldClausesAndClusterIsMixed_thenFail() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        int depthLimit = MapperService.INDEX_MAPPING_DEPTH_LIMIT_SETTING.getDefault(Settings.EMPTY).intValue();
        assertWrappedHybridQueryFails(hybridQuery -> {
            Query query = hybridQuery;
            for (int i = 0; i < depthLimit; i++) {
                query = new BooleanQuery.Builder().add(query, BooleanClause.Occur.SHOULD)
                    .add(new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)), BooleanClause.Occur.SHOULD)
                    .build();
            }
            return query;
        });
    }

    /** Like testBoolQuery_whenTooManyNestedLevels_thenSuccess: past the depth limit the check stops looking and the query runs. */
    @SneakyThrows
    public void testSearchWith_whenTooManyNestedLevelsAndClusterIsMixed_thenRuns() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        int depthLimit = MapperService.INDEX_MAPPING_DEPTH_LIMIT_SETTING.getDefault(Settings.EMPTY).intValue();
        searchWithWrappedHybridQuery(
            hybridQuery -> createNestedBoolQuery(
                new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)),
                new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT2)),
                depthLimit + 1
            )
        );
    }

    // A hybrid wrapped inside a sub-query of a top-level hybrid (review #5)

    public void testContainsHybridWrappedInSubQuery_whenFunctionScoreHoldsHybrid_thenFound() {
        HybridQuery query = hybridHolding(new FunctionScoreQuery(simpleHybridQuery(), (Float) null, Float.MAX_VALUE));
        assertTrue(HybridQueryPhaseSearcher.containsHybridWrappedInSubQuery(query, () -> 20));
    }

    public void testContainsHybridWrappedInSubQuery_whenBoostingPositiveHoldsHybrid_thenFound() {
        assertTrue(
            HybridQueryPhaseSearcher.containsHybridWrappedInSubQuery(hybridHolding(boostingPositive(simpleHybridQuery())), () -> 20)
        );
    }

    /** A hybrid under a nested sub-query is left alone, as under a nested query anywhere else (#1946). */
    public void testContainsHybridWrappedInSubQuery_whenNestedHoldsHybrid_thenNotFound() {
        HybridQuery query = hybridHolding(
            new OpenSearchToParentBlockJoinQuery(
                simpleHybridQuery(),
                new QueryBitSetProducer(new MatchAllDocsQuery()),
                org.apache.lucene.search.join.ScoreMode.Avg,
                "chapters"
            )
        );
        assertFalse(HybridQueryPhaseSearcher.containsHybridWrappedInSubQuery(query, () -> 20));
    }

    /** Leaf sub-queries, the usual shape, hold nothing, so the depth limit is not even read. */
    public void testContainsHybridWrappedInSubQuery_whenSubQueriesAreLeaves_thenNotFound() {
        assertFalse(HybridQueryPhaseSearcher.containsHybridWrappedInSubQuery(simpleHybridQuery(), () -> {
            throw new AssertionError("the depth limit must not be read for leaf sub-queries");
        }));
    }

    /** A shard of an earlier release checks only the sub-queries themselves, so a mixed cluster keeps serving this shape. */
    public void testContainsHybridWrappedInSubQuery_whenClusterIsMixed_thenNotFound() {
        NeuralSearchClusterTestUtils.setUpClusterService(Version.V_3_10_0);
        HybridQuery query = hybridHolding(new FunctionScoreQuery(simpleHybridQuery(), (Float) null, Float.MAX_VALUE));
        assertFalse(HybridQueryPhaseSearcher.containsHybridWrappedInSubQuery(query, () -> 20));
    }

    /** Through searchWith: the top-level hybrid path refuses a hybrid wrapped in one of its sub-queries. */
    @SneakyThrows
    public void testSearchWith_whenTopLevelHybridHoldsFunctionScoreHybrid_thenFail() {
        assertWrappedHybridQueryFails(hybridQuery -> hybridHolding(new FunctionScoreQuery(hybridQuery, (Float) null, Float.MAX_VALUE)));
    }

    private static Query scriptScore(final Query subQuery) {
        return new ScriptScoreQuery(
            subQuery,
            new Script("_score"),
            mock(ScoreScript.LeafFactory.class),
            null,
            "test_index",
            0,
            Version.CURRENT
        );
    }

    private static Query nested(final Query childQuery) {
        return new OpenSearchToParentBlockJoinQuery(
            childQuery,
            new QueryBitSetProducer(new MatchAllDocsQuery()),
            org.apache.lucene.search.join.ScoreMode.Avg,
            "chapters"
        );
    }

    private static Query neuralSparseFilteredBy(final Query filter) {
        return SparseVectorQuery.builder()
            .queryVector(mock(SparseVector.class))
            .queryContext(mock(SparseQueryContext.class))
            .fieldName("sparse_field")
            .fallbackQuery(new MatchNoDocsQuery())
            .filter(filter)
            .build();
    }

    private static HybridQuery hybridHolding(final Query subQuery) {
        return new HybridQuery(
            List.of(subQuery, new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT2))),
            HybridQueryContext.builder().paginationDepth(10).build()
        );
    }

    private static Query boostingPositive(final Query positive) {
        return org.apache.lucene.queries.function.FunctionScoreQuery.boostByQuery(positive, new MatchNoDocsQuery(), 0.5f);
    }

    private static HybridQuery simpleHybridQuery() {
        return new HybridQuery(
            List.of(new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT1)), new TermQuery(new Term(TEXT_FIELD_NAME, QUERY_TEXT2))),
            HybridQueryContext.builder().paginationDepth(10).build()
        );
    }

    private void assertWrappedHybridQueryFails(final Function<Query, Query> wrapper) {
        IllegalArgumentException exception = expectThrows(IllegalArgumentException.class, () -> searchWithWrappedHybridQuery(wrapper));
        org.hamcrest.MatcherAssert.assertThat(
            exception.getMessage(),
            containsString("hybrid query must be a top level query and cannot be wrapped into other queries")
        );
    }

    /** Runs {@code searchWith} on a one-document index with the query {@code wrapper} builds around a two-clause hybrid. */
    private void searchWithWrappedHybridQuery(final Function<Query, Query> wrapper) throws IOException {
        HybridQueryPhaseSearcher hybridQueryPhaseSearcher = new HybridQueryPhaseSearcher();
        QueryShardContext mockQueryShardContext = mock(QueryShardContext.class);
        when(mockQueryShardContext.index()).thenReturn(dummyIndex);
        TextFieldMapper.TextFieldType fieldType = (TextFieldMapper.TextFieldType) createMapperService().fieldType(TEXT_FIELD_NAME);
        when(mockQueryShardContext.fieldMapper(eq(TEXT_FIELD_NAME))).thenReturn(fieldType);
        MapperService mapperService = mock(MapperService.class);

        Directory directory = newDirectory();
        IndexWriter w = new IndexWriter(directory, newIndexWriterConfig());
        FieldType ft = new FieldType(TextField.TYPE_NOT_STORED);
        ft.freeze();
        w.addDocument(getDocument(TEXT_FIELD_NAME, RandomizedTest.randomInt(), TEST_DOC_TEXT1, ft));
        w.commit();
        IndexReader reader = DirectoryReader.open(w);
        SearchContext searchContext = mock(SearchContext.class);
        ContextIndexSearcher contextIndexSearcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            IndexSearcher.getDefaultQueryCachingPolicy(),
            true,
            null,
            searchContext
        );
        ShardId shardId = new ShardId(dummyIndex, 1);
        SearchShardTarget shardTarget = new SearchShardTarget(
            randomAlphaOfLength(10),
            shardId,
            randomAlphaOfLength(10),
            OriginalIndices.NONE
        );
        when(searchContext.shardTarget()).thenReturn(shardTarget);
        when(searchContext.searcher()).thenReturn(contextIndexSearcher);
        when(searchContext.size()).thenReturn(4);
        QuerySearchResult querySearchResult = new QuerySearchResult();
        when(searchContext.queryResult()).thenReturn(querySearchResult);
        when(searchContext.numberOfShards()).thenReturn(1);
        IndexShard indexShard = mock(IndexShard.class);
        when(indexShard.shardId()).thenReturn(new ShardId("test", "test", 0));
        when(indexShard.getSearchOperationListener()).thenReturn(mock(SearchOperationListener.class));
        when(searchContext.indexShard()).thenReturn(indexShard);
        when(searchContext.bucketCollectorProcessor()).thenReturn(SearchContext.NO_OP_BUCKET_COLLECTOR_PROCESSOR);
        when(searchContext.mapperService()).thenReturn(mapperService);
        when(searchContext.getQueryShardContext()).thenReturn(mockQueryShardContext);
        IndexMetadata indexMetadata = getIndexMetadata();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, Integer.toString(1)).build();
        IndexSettings indexSettings = new IndexSettings(indexMetadata, settings);
        when(mockQueryShardContext.getIndexSettings()).thenReturn(indexSettings);

        LinkedList<QueryCollectorContext> collectors = new LinkedList<>();
        boolean hasFilterCollector = randomBoolean();
        boolean hasTimeout = randomBoolean();

        HybridQueryBuilder queryBuilder = new HybridQueryBuilder();
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT1));
        queryBuilder.add(QueryBuilders.termQuery(TEXT_FIELD_NAME, QUERY_TEXT2));
        queryBuilder.paginationDepth(10);
        Query query = wrapper.apply(queryBuilder.toQuery(mockQueryShardContext));
        when(searchContext.query()).thenReturn(query);

        try {
            hybridQueryPhaseSearcher.searchWith(searchContext, contextIndexSearcher, query, collectors, hasFilterCollector, hasTimeout);
        } finally {
            releaseResources(directory, w, reader);
        }
    }
}
