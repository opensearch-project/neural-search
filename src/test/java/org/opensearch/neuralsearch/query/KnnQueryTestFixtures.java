/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.neuralsearch.query;

import java.util.Optional;

import org.opensearch.index.mapper.MappedFieldType;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.knn.index.SpaceType;
import org.opensearch.knn.index.VectorDataType;
import org.opensearch.knn.index.engine.KNNEngine;
import org.opensearch.knn.index.engine.KNNMethodContext;
import org.opensearch.knn.index.engine.MethodComponentContext;
import org.opensearch.knn.index.mapper.KNNMappingConfig;
import org.opensearch.knn.index.mapper.KNNVectorFieldType;
import org.opensearch.knn.index.query.KNNQueryBuilder;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** k-NN fixtures exposed as OpenSearch field and query types. */
final class KnnQueryTestFixtures {
    private KnnQueryTestFixtures() {}

    static MappedFieldType floatVectorField(String field, int dimension) {
        KNNMappingConfig config = mock(KNNMappingConfig.class);
        KNNMethodContext method = new KNNMethodContext(KNNEngine.FAISS, SpaceType.L2, MethodComponentContext.EMPTY);
        when(config.getKnnMethodContext()).thenReturn(Optional.of(method));
        when(config.getDimension()).thenReturn(dimension);
        KNNVectorFieldType fieldType = mock(KNNVectorFieldType.class);
        when(fieldType.getKnnMappingConfig()).thenReturn(config);
        when(fieldType.getVectorDataType()).thenReturn(VectorDataType.FLOAT);
        when(fieldType.typeName()).thenReturn("knn_vector");
        when(fieldType.name()).thenReturn(field);
        return fieldType;
    }

    static QueryBuilder maxDistance(String field, float[] vector, float distance) {
        return KNNQueryBuilder.builder().fieldName(field).vector(vector).maxDistance(distance).build();
    }

    static Integer size(QueryBuilder query) {
        if (query instanceof NeuralKNNQueryBuilder neural) {
            return neural.getKnnQueryBuilder().getSize();
        }
        return ((KNNQueryBuilder) query).getSize();
    }
}
