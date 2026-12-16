// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Error types for the Lance graph query engine

use snafu::{prelude::*, Location};

pub type Result<T> = std::result::Result<T, GraphError>;

/// Errors that can occur during graph query processing
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum GraphError {
    /// Error parsing Cypher query syntax
    #[snafu(display("Cypher syntax error at line {line}, column {column}: {message}"))]
    ParseError {
        message: String,
        /// Byte offset of the error in the query text.
        position: usize,
        /// 1-based line and column (in characters) of the error.
        line: usize,
        column: usize,
        location: Location,
    },

    /// Error with graph configuration
    #[snafu(display("Graph configuration error: {message}"))]
    ConfigError { message: String, location: Location },

    /// Error during query planning
    #[snafu(display("Query planning error: {message}"))]
    PlanError { message: String, location: Location },

    /// Error during query execution
    #[snafu(display("Query execution error: {message}"))]
    ExecutionError { message: String, location: Location },

    /// Unsupported Cypher feature
    #[snafu(display("Unsupported Cypher feature: {feature}"))]
    UnsupportedFeature { feature: String, location: Location },

    /// A valid Cypher clause lance-csr doesn't run: a write clause such as `CREATE` or `SET`, or
    /// `CALL`. `line` and `column` (1-based, in characters) point at the clause.
    #[snafu(display(
        "Unsupported Cypher feature: {clause} (line {line}, column {column}). {}",
        if clause == "CALL" {
            "lance-csr doesn't run CALL subqueries or procedures."
        } else {
            "lance-csr runs read-only queries."
        }
    ))]
    UnsupportedClause {
        /// The clause keyword in upper case, such as `CREATE`, `DETACH DELETE` or `CALL`.
        clause: String,
        line: usize,
        column: usize,
        location: Location,
    },

    /// Invalid graph pattern
    #[snafu(display("Invalid graph pattern: {message}"))]
    InvalidPattern { message: String, location: Location },

    /// DataFusion integration error
    #[snafu(display("DataFusion error: {source}"))]
    DataFusion {
        source: datafusion_common::DataFusionError,
        location: Location,
    },

    /// Lance core error
    #[snafu(display("Lance core error: {source}"))]
    LanceCore {
        source: lance::Error,
        location: Location,
    },

    /// Arrow error
    #[snafu(display("Arrow error: {source}"))]
    Arrow {
        source: arrow::error::ArrowError,
        location: Location,
    },
}

impl GraphError {
    /// A planner invariant failed. That is a bug, reported as an error rather than a panic.
    #[track_caller]
    pub(crate) fn internal(message: impl Into<String>) -> Self {
        let caller = std::panic::Location::caller();
        Self::PlanError {
            message: format!("internal error: {}", message.into()),
            location: Location::new(caller.file(), caller.line(), caller.column()),
        }
    }
}

/// The error text for a node label with no node table. A node pattern with no label, and no
/// relationship to infer one from, gets the planner's default label `Node`, which users never wrote.
pub(crate) fn unknown_node_label_message(label: &str) -> String {
    if label == "Node" {
        "A node pattern has no label and no relationship to infer one from: \
         add a label, e.g. `(n:Person)`"
            .to_string()
    } else {
        format!(
            "Node label '{label}' doesn't exist. \
             Register it in your GraphConfig with a node table"
        )
    }
}

pub(crate) fn unknown_relationship_type_message(rel_type: &str) -> String {
    format!(
        "Relationship type '{rel_type}' doesn't exist. \
         Register it in your GraphConfig with a relationship table"
    )
}

impl From<datafusion_common::DataFusionError> for GraphError {
    fn from(source: datafusion_common::DataFusionError) -> Self {
        Self::DataFusion {
            source,
            location: Location::new(file!(), line!(), column!()),
        }
    }
}

impl From<lance::Error> for GraphError {
    fn from(source: lance::Error) -> Self {
        Self::LanceCore {
            source,
            location: Location::new(file!(), line!(), column!()),
        }
    }
}

impl From<arrow::error::ArrowError> for GraphError {
    fn from(source: arrow::error::ArrowError) -> Self {
        Self::Arrow {
            source,
            location: Location::new(file!(), line!(), column!()),
        }
    }
}
