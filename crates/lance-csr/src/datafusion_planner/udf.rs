// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! User-Defined Functions (UDFs) for DataFusion
//!
//! This module contains UDF implementations for vector operations used in graph queries.

use crate::ast::DistanceMetric;
use crate::datafusion_planner::vector_ops;
use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use datafusion::logical_expr::{ScalarUDF, Signature, Volatility};
use datafusion::physical_plan::ColumnarValue;
use std::sync::{Arc, LazyLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum VectorOp {
    Distance,
    Similarity,
}

impl VectorOp {
    fn label(self) -> &'static str {
        match self {
            Self::Distance => "vector_distance",
            Self::Similarity => "vector_similarity",
        }
    }

    fn compute_batch(
        self,
        vectors: &[Vec<f32>],
        query: &[f32],
        metric: &DistanceMetric,
    ) -> Vec<f32> {
        match self {
            Self::Distance => vector_ops::compute_vector_distances(vectors, query, metric),
            Self::Similarity => vector_ops::compute_vector_similarities(vectors, query, metric),
        }
    }

    fn compute_pair(self, left: &[f32], right: &[f32], metric: &DistanceMetric) -> f32 {
        match (self, metric) {
            (Self::Distance, DistanceMetric::L2) => vector_ops::l2_distance(left, right),
            (Self::Distance, DistanceMetric::Cosine) => vector_ops::cosine_distance(left, right),
            (Self::Distance, DistanceMetric::Dot) => vector_ops::dot_product_distance(left, right),
            (Self::Similarity, DistanceMetric::L2) => {
                let dist = vector_ops::l2_distance(left, right);
                if dist == 0.0 {
                    1.0
                } else {
                    1.0 / (1.0 + dist)
                }
            }
            (Self::Similarity, DistanceMetric::Cosine) => {
                vector_ops::cosine_similarity(left, right)
            }
            (Self::Similarity, DistanceMetric::Dot) => {
                vector_ops::dot_product_similarity(left, right)
            }
        }
    }
}

/// Evaluate a vector distance or similarity UDF over all 4 array/scalar combinations.
fn eval_vector_metric(
    args: &[ColumnarValue],
    op: VectorOp,
    metric: &DistanceMetric,
) -> datafusion::error::Result<ColumnarValue> {
    use datafusion::error::DataFusionError;
    if args.len() != 2 {
        return Err(DataFusionError::Execution(format!(
            "{} requires exactly 2 arguments",
            op.label()
        )));
    }
    let exec_err = |e: crate::error::GraphError| DataFusionError::Execution(e.to_string());
    match (&args[0], &args[1]) {
        (ColumnarValue::Array(left_arr), ColumnarValue::Array(right_arr)) => {
            let left_vectors = vector_ops::extract_vectors(left_arr).map_err(exec_err)?;
            let right_vectors = vector_ops::extract_vectors(right_arr).map_err(exec_err)?;
            let values: Vec<f32> = if right_vectors.len() == 1 {
                op.compute_batch(&left_vectors, &right_vectors[0], metric)
            } else if left_vectors.len() == 1 {
                op.compute_batch(&right_vectors, &left_vectors[0], metric)
            } else if left_vectors.len() == right_vectors.len() {
                left_vectors
                    .iter()
                    .zip(right_vectors.iter())
                    .map(|(l, r)| op.compute_pair(l, r, metric))
                    .collect()
            } else {
                return Err(DataFusionError::Execution(format!(
                    "Vector count mismatch: left has {} vectors, right has {}",
                    left_vectors.len(),
                    right_vectors.len()
                )));
            };
            Ok(ColumnarValue::Array(
                Arc::new(arrow::array::Float32Array::from(values)) as ArrayRef,
            ))
        }
        (ColumnarValue::Array(arr), ColumnarValue::Scalar(scalar))
        | (ColumnarValue::Scalar(scalar), ColumnarValue::Array(arr)) => {
            let vectors = vector_ops::extract_vectors(arr).map_err(exec_err)?;
            let query = vector_ops::extract_single_vector_from_scalar(scalar).map_err(exec_err)?;
            let values = op.compute_batch(&vectors, &query, metric);
            Ok(ColumnarValue::Array(
                Arc::new(arrow::array::Float32Array::from(values)) as ArrayRef,
            ))
        }
        (ColumnarValue::Scalar(left_scalar), ColumnarValue::Scalar(right_scalar)) => {
            let left =
                vector_ops::extract_single_vector_from_scalar(left_scalar).map_err(exec_err)?;
            let right =
                vector_ops::extract_single_vector_from_scalar(right_scalar).map_err(exec_err)?;
            let value = op.compute_pair(&left, &right, metric);
            Ok(ColumnarValue::Scalar(
                datafusion::scalar::ScalarValue::Float32(Some(value)),
            ))
        }
    }
}

fn make_vector_udf(name: &'static str, op: VectorOp, metric: DistanceMetric) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(VectorMetricUDF {
        name,
        op,
        metric,
        signature: Signature::any(2, Volatility::Immutable),
    }))
}

static VECTOR_DISTANCE_L2_UDF: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| make_vector_udf("vector_distance_l2", VectorOp::Distance, DistanceMetric::L2));
static VECTOR_DISTANCE_COSINE_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    make_vector_udf(
        "vector_distance_cosine",
        VectorOp::Distance,
        DistanceMetric::Cosine,
    )
});
static VECTOR_DISTANCE_DOT_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    make_vector_udf(
        "vector_distance_dot",
        VectorOp::Distance,
        DistanceMetric::Dot,
    )
});

static VECTOR_SIMILARITY_L2_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    make_vector_udf(
        "vector_similarity_l2",
        VectorOp::Similarity,
        DistanceMetric::L2,
    )
});
static VECTOR_SIMILARITY_COSINE_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    make_vector_udf(
        "vector_similarity_cosine",
        VectorOp::Similarity,
        DistanceMetric::Cosine,
    )
});
static VECTOR_SIMILARITY_DOT_UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    make_vector_udf(
        "vector_similarity_dot",
        VectorOp::Similarity,
        DistanceMetric::Dot,
    )
});

/// Get a cached vector distance UDF for the given distance metric
pub(crate) fn create_vector_distance_udf(metric: &DistanceMetric) -> Arc<ScalarUDF> {
    match metric {
        DistanceMetric::L2 => VECTOR_DISTANCE_L2_UDF.clone(),
        DistanceMetric::Cosine => VECTOR_DISTANCE_COSINE_UDF.clone(),
        DistanceMetric::Dot => VECTOR_DISTANCE_DOT_UDF.clone(),
    }
}

/// Get a cached vector similarity UDF for the given distance metric
pub(crate) fn create_vector_similarity_udf(metric: &DistanceMetric) -> Arc<ScalarUDF> {
    match metric {
        DistanceMetric::L2 => VECTOR_SIMILARITY_L2_UDF.clone(),
        DistanceMetric::Cosine => VECTOR_SIMILARITY_COSINE_UDF.clone(),
        DistanceMetric::Dot => VECTOR_SIMILARITY_DOT_UDF.clone(),
    }
}

#[derive(Debug)]
struct VectorMetricUDF {
    name: &'static str,
    op: VectorOp,
    metric: DistanceMetric,
    signature: Signature,
}

impl datafusion::logical_expr::ScalarUDFImpl for VectorMetricUDF {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Float32)
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        eval_vector_metric(&args.args, self.op, &self.metric)
    }
}

impl PartialEq for VectorMetricUDF {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.op == other.op && self.metric == other.metric
    }
}

impl Eq for VectorMetricUDF {}

impl std::hash::Hash for VectorMetricUDF {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

#[cfg(test)]
fn vector_distance_func(
    args: &[ColumnarValue],
    metric: &DistanceMetric,
) -> datafusion::error::Result<ColumnarValue> {
    eval_vector_metric(args, VectorOp::Distance, metric)
}

#[cfg(test)]
fn vector_similarity_func(
    args: &[ColumnarValue],
    metric: &DistanceMetric,
) -> datafusion::error::Result<ColumnarValue> {
    eval_vector_metric(args, VectorOp::Similarity, metric)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, FixedSizeListArray, Float32Array};
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;

    /// Helper to create a FixedSizeListArray from vectors
    fn create_vector_array(vectors: Vec<Vec<f32>>) -> ArrayRef {
        let dim = vectors[0].len() as i32;
        let mut values = Vec::new();
        for vec in vectors {
            values.extend(vec);
        }

        let field = Arc::new(Field::new("item", DataType::Float32, true));
        let value_array = Arc::new(Float32Array::from(values));
        Arc::new(FixedSizeListArray::try_new(field, dim, value_array, None).unwrap())
    }

    #[test]
    fn test_vector_distance_l2_udf() {
        // Create test vectors: [1,0,0] and [0,1,0]
        let left = create_vector_array(vec![vec![1.0, 0.0, 0.0]]);
        let right = create_vector_array(vec![vec![0.0, 1.0, 0.0]]);

        let args = vec![ColumnarValue::Array(left), ColumnarValue::Array(right)];

        // Call the distance function directly
        let result = super::vector_distance_func(&args, &DistanceMetric::L2).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 1);
            // Distance should be sqrt(2) ≈ 1.414
            assert!((float_arr.value(0) - 1.414).abs() < 0.01);
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_vector_distance_cosine_udf() {
        // Create identical vectors: [1,0,0] and [1,0,0]
        let left = create_vector_array(vec![vec![1.0, 0.0, 0.0]]);
        let right = create_vector_array(vec![vec![1.0, 0.0, 0.0]]);

        let args = vec![ColumnarValue::Array(left), ColumnarValue::Array(right)];

        let result = super::vector_distance_func(&args, &DistanceMetric::Cosine).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 1);
            // Cosine distance of identical vectors should be 0
            assert_eq!(float_arr.value(0), 0.0);
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_vector_similarity_cosine_udf() {
        // Create identical vectors: [1,0,0] and [1,0,0]
        let left = create_vector_array(vec![vec![1.0, 0.0, 0.0]]);
        let right = create_vector_array(vec![vec![1.0, 0.0, 0.0]]);

        let args = vec![ColumnarValue::Array(left), ColumnarValue::Array(right)];

        let result = super::vector_similarity_func(&args, &DistanceMetric::Cosine).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 1);
            // Cosine similarity of identical vectors should be 1.0
            assert_eq!(float_arr.value(0), 1.0);
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_vector_distance_broadcast() {
        // Multiple left vectors, single right vector (broadcast)
        let left = create_vector_array(vec![
            vec![1.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0],
            vec![0.0, 0.0, 1.0],
        ]);
        let right = create_vector_array(vec![vec![1.0, 0.0, 0.0]]);

        let args = vec![ColumnarValue::Array(left), ColumnarValue::Array(right)];

        let result = super::vector_distance_func(&args, &DistanceMetric::L2).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 3);
            assert_eq!(float_arr.value(0), 0.0); // Identical
            assert!((float_arr.value(1) - 1.414).abs() < 0.01); // Orthogonal
            assert!((float_arr.value(2) - 1.414).abs() < 0.01); // Orthogonal
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_vector_distance_wrong_arg_count() {
        let left = create_vector_array(vec![vec![1.0, 0.0, 0.0]]);

        // Only 1 argument (should fail)
        let args = vec![ColumnarValue::Array(left)];

        let result = super::vector_distance_func(&args, &DistanceMetric::L2);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("requires exactly 2 arguments"));
    }

    /// Helper to create a scalar from a single vector
    fn create_vector_scalar(vec: Vec<f32>) -> datafusion::scalar::ScalarValue {
        use datafusion::scalar::ScalarValue;

        let dim = vec.len() as i32;
        let field = Arc::new(Field::new("item", DataType::Float32, true));
        let values = Arc::new(Float32Array::from(vec));
        let list_array = FixedSizeListArray::try_new(field, dim, values, None).unwrap();

        ScalarValue::try_from_array(&list_array, 0).unwrap()
    }

    #[test]
    fn test_vector_distance_array_vs_scalar() {
        // Test memory-efficient scalar broadcast: array of vectors vs single scalar query
        let left = create_vector_array(vec![
            vec![1.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0],
            vec![0.0, 0.0, 1.0],
        ]);
        let right_scalar = create_vector_scalar(vec![1.0, 0.0, 0.0]);

        let args = vec![
            ColumnarValue::Array(left),
            ColumnarValue::Scalar(right_scalar),
        ];

        let result = super::vector_distance_func(&args, &DistanceMetric::L2).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 3);
            assert_eq!(float_arr.value(0), 0.0); // Identical to query
            assert!((float_arr.value(1) - 1.414).abs() < 0.01); // Orthogonal
            assert!((float_arr.value(2) - 1.414).abs() < 0.01); // Orthogonal
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_vector_distance_scalar_vs_array() {
        // Test the reverse: scalar query vs array of vectors
        let left_scalar = create_vector_scalar(vec![1.0, 0.0, 0.0]);
        let right = create_vector_array(vec![vec![1.0, 0.0, 0.0], vec![0.0, 1.0, 0.0]]);

        let args = vec![
            ColumnarValue::Scalar(left_scalar),
            ColumnarValue::Array(right),
        ];

        let result = super::vector_distance_func(&args, &DistanceMetric::Cosine).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 2);
            assert_eq!(float_arr.value(0), 0.0); // Identical to query (cosine distance = 0)
            assert_eq!(float_arr.value(1), 1.0); // Orthogonal (cosine distance = 1)
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_vector_distance_scalar_vs_scalar() {
        // Test scalar vs scalar - should return a scalar result
        let left_scalar = create_vector_scalar(vec![1.0, 0.0, 0.0]);
        let right_scalar = create_vector_scalar(vec![0.0, 1.0, 0.0]);

        let args = vec![
            ColumnarValue::Scalar(left_scalar),
            ColumnarValue::Scalar(right_scalar),
        ];

        let result = super::vector_distance_func(&args, &DistanceMetric::L2).unwrap();

        // Should return a scalar, not an array
        if let ColumnarValue::Scalar(scalar) = result {
            if let datafusion::scalar::ScalarValue::Float32(Some(dist)) = scalar {
                assert!((dist - 1.414).abs() < 0.01); // sqrt(2) for orthogonal unit vectors
            } else {
                panic!("Expected Float32 scalar");
            }
        } else {
            panic!("Expected scalar result for scalar vs scalar");
        }
    }

    #[test]
    fn test_vector_similarity_array_vs_scalar() {
        // Test memory-efficient scalar broadcast for similarity
        let left = create_vector_array(vec![
            vec![1.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0],
            vec![0.707, 0.707, 0.0], // 45 degrees
        ]);
        let right_scalar = create_vector_scalar(vec![1.0, 0.0, 0.0]);

        let args = vec![
            ColumnarValue::Array(left),
            ColumnarValue::Scalar(right_scalar),
        ];

        let result = super::vector_similarity_func(&args, &DistanceMetric::Cosine).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 3);
            assert_eq!(float_arr.value(0), 1.0); // Identical to query
            assert_eq!(float_arr.value(1), 0.0); // Orthogonal
            assert!((float_arr.value(2) - 0.707).abs() < 0.01); // cos(45°) ≈ 0.707
        } else {
            panic!("Expected array result");
        }
    }

    #[test]
    fn test_vector_similarity_scalar_vs_scalar() {
        // Test scalar vs scalar for similarity
        let left_scalar = create_vector_scalar(vec![1.0, 0.0, 0.0]);
        let right_scalar = create_vector_scalar(vec![1.0, 0.0, 0.0]);

        let args = vec![
            ColumnarValue::Scalar(left_scalar),
            ColumnarValue::Scalar(right_scalar),
        ];

        let result = super::vector_similarity_func(&args, &DistanceMetric::Cosine).unwrap();

        // Should return a scalar, not an array
        if let ColumnarValue::Scalar(scalar) = result {
            if let datafusion::scalar::ScalarValue::Float32(Some(sim)) = scalar {
                assert_eq!(sim, 1.0); // Identical vectors have similarity 1.0
            } else {
                panic!("Expected Float32 scalar");
            }
        } else {
            panic!("Expected scalar result for scalar vs scalar");
        }
    }

    #[test]
    fn test_vector_distance_dot_product_with_scalar() {
        // Test dot product metric with scalar broadcast
        let left = create_vector_array(vec![vec![1.0, 0.0, 0.0], vec![0.9, 0.1, 0.0]]);
        let right_scalar = create_vector_scalar(vec![1.0, 0.0, 0.0]);

        let args = vec![
            ColumnarValue::Array(left),
            ColumnarValue::Scalar(right_scalar),
        ];

        let result = super::vector_distance_func(&args, &DistanceMetric::Dot).unwrap();

        if let ColumnarValue::Array(arr) = result {
            let float_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            assert_eq!(float_arr.len(), 2);
            // Dot product distance = -dot_product
            assert_eq!(float_arr.value(0), -1.0); // -1.0 * 1.0 = -1.0
            assert!((float_arr.value(1) + 0.9).abs() < 0.01); // -(0.9 * 1.0) = -0.9
        } else {
            panic!("Expected array result");
        }
    }
}
