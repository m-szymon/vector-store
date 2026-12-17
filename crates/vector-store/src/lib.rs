/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

/// The unit tests run on the allocator of the service (`main.rs`): the benchmarks among them
/// time searches beside writes, and on the system's allocator a search that follows a burst of
/// frees pays for it in its own allocations.
#[cfg(test)]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod alternator;
mod async_in_progress;
mod config_manager;
mod cql_types;
mod db;
mod db_cdc;
mod db_driver;
mod db_index;
mod db_value;
mod distance;
mod engine;
mod file_monitor;
mod fts_index;
mod highlight_body;
mod httproutes;
mod httpserver;
mod index_key;
mod indexes;
mod info;
mod internals;
mod invariant_key;
mod memory;
mod metrics;
mod monitor_indexes;
mod monitor_items;
mod node_state;
mod nonempty;
mod partition_key;
mod pattern_index;
mod perf;
mod primary_key;
mod similarity;
mod table;
mod tantivy;
mod timestamp;
pub mod tls;
mod tracing_output;
mod vector;
mod vs_index;
mod worker;

use crate::async_in_progress::AsyncInProgress;
pub use crate::config_manager::ConfigManager;
pub use crate::config_manager::ConfigReceivers;
pub use crate::config_manager::HttpServerConfig;
pub use crate::config_manager::load_config;
pub use crate::db_driver::CdcLogReaderConfig;
pub use crate::db_driver::DbColumn;
pub use crate::db_driver::DbDriver;
pub use crate::db_driver::DbIndexInfo;
pub use crate::db_value::DbRow;
pub use crate::db_value::DbValue;
pub use crate::distance::Distance;
pub use crate::httpserver::HttpServer;
pub use crate::httpserver::HttpServerExt;
pub use crate::index_key::IndexKey;
use crate::indexes::Indexes;
pub use crate::info::Info;
use crate::metrics::Metrics;
pub use crate::nonempty::NonemptyArc;
use crate::nonempty::NonemptyBox;
pub use crate::nonempty::NonemptyIteratorExt;
pub use crate::partition_key::PartitionKey;
pub use crate::pattern_index::KeyLayout;
pub use crate::primary_key::PrimaryKey;
pub use crate::similarity::SimilarityScore;
pub use crate::table::PartitionId;
pub use crate::table::PrimaryId;
use crate::timestamp::Timestamp;
use crate::timestamp::Timestamped;
pub use crate::tracing_output::TracingOutput;
pub use crate::tracing_output::stdout_is_journal;
pub use crate::tracing_output::stdout_is_terminal;
pub use crate::tracing_output::tracing_layer;
pub use crate::vector::Vector;
use crate::vs_index::VsIndexFactory;
use scylla::cluster::metadata::ColumnType;
use scylla::cluster::metadata::NativeType;
use scylla::serialize::SerializationError;
use scylla::serialize::value::SerializeValue;
use scylla::serialize::writers::CellWriter;
use scylla::serialize::writers::WrittenCellProof;
use scylla::value::CqlValue;
use scylla_cdc::CqlIdentifier;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Display;
use std::hash::Hash;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::signal;
use tokio::sync::mpsc::Sender;
use utoipa::openapi::OpenApi;
use uuid::Uuid;

/// A CQL string literal that is always properly single-quoted when formatted
/// for use in CQL statements.
///
/// The inner value stores the already-quoted form of the string.
/// The [`Display`](std::fmt::Display) implementation outputs it in single quotes
/// with embedded single-quote characters escaped by doubling them
/// (`'` -> `''`), following the CQL grammar for string constants.
pub(crate) struct CqlLiteral {
    quoted: String,
}

impl CqlLiteral {
    /// Creates a new `CqlLiteral`, preserving the value exactly as given.
    ///
    /// The value will be single-quoted when formatted, with any embedded
    /// single quotes escaped by doubling.
    pub(crate) fn new(value: impl AsRef<str>) -> Self {
        let quoted = format!("'{}'", value.as_ref().replace('\'', "''"));
        Self { quoted }
    }
}

impl std::fmt::Display for CqlLiteral {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.quoted)
    }
}

pub(crate) struct KeyspaceIdentifier {
    cql_identifier: CqlIdentifier,
    is_alternator: bool,
}

impl<T: AsRef<str>> From<T> for KeyspaceIdentifier {
    fn from(value: T) -> Self {
        let value = value.as_ref();
        Self {
            cql_identifier: CqlIdentifier::new(value),
            is_alternator: value.starts_with("alternator_"),
        }
    }
}

impl KeyspaceIdentifier {
    pub(crate) fn is_alternator(&self) -> bool {
        self.is_alternator
    }
}

impl std::fmt::Display for KeyspaceIdentifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cql_identifier.fmt(f)
    }
}

pub(crate) struct TableIdentifier {
    cql_identifier: CqlIdentifier,
}

impl<T: AsRef<str>> From<T> for TableIdentifier {
    fn from(value: T) -> Self {
        Self {
            cql_identifier: CqlIdentifier::new(value.as_ref()),
        }
    }
}

impl std::fmt::Display for TableIdentifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cql_identifier.fmt(f)
    }
}

/// Which data provider a DiskANN index is built on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DiskannBackendKind {
    #[default]
    Inmem,
    Scylla,
}

impl FromStr for DiskannBackendKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "inmem" => Ok(Self::Inmem),
            "scylla" => Ok(Self::Scylla),
            _ => Err(anyhow::anyhow!("Unknown DiskANN backend: {s}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct DiskannAlpha(f32);

impl DiskannAlpha {
    pub fn new(value: f32) -> Result<Self, String> {
        if !value.is_finite() {
            Err(format!("DiskannAlpha must be finite, got {value}"))
        } else if value <= 0.0 {
            Err(format!("DiskannAlpha must be > 0, got {value}"))
        } else {
            Ok(Self(value))
        }
    }

    pub fn get(self) -> f32 {
        self.0
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub vector_store_addr: std::net::SocketAddr,
    pub scylladb_uri: String,
    pub threads: Option<usize>,
    /// How long the oldest indexing task may wait while searches are served first; see
    /// `worker::Scheduling`. `None`: zero, indexing first.
    pub indexing_queue_budget: Option<Duration>,
    /// The minimum share of the workers' time, in percent, searches get while they wait; see
    /// `worker::Scheduling`. `None`: `worker::DEFAULT_MIN_SEARCH_SHARE`.
    pub min_search_share_pct: Option<u8>,
    /// The minimum share of the workers' time, in percent, the writes of a full scan get while
    /// other work waits; see `worker::Scheduling`. `None`: `worker::DEFAULT_MIN_BACKGROUND_SHARE`.
    pub min_background_share_pct: Option<u8>,
    /// How long one pattern search request may take before it returns what it has settled, with
    /// a cursor to go on from. `None`: `pattern_index::DEFAULT_SEARCH_BUDGET`. Zero: no limit.
    pub pattern_search_budget: Option<Duration>,
    pub memory_limit: Option<u64>,
    pub memory_usage_check_interval: Option<Duration>,
    pub opensearch_addr: Option<String>,
    pub credentials: Option<Credentials>,
    pub usearch_simulator: Option<Vec<Duration>>,
    pub diskann_alpha: Option<DiskannAlpha>,
    pub diskann_max_points: Option<NonZeroUsize>,
    pub diskann_backend: Option<DiskannBackendKind>,
    pub alter_index_simulator: bool,
    pub cql_connection_timeout: Option<Duration>,
    pub cql_keepalive_interval: Option<Duration>,
    pub cql_keepalive_timeout: Option<Duration>,
    pub cql_tcp_keepalive_interval: Option<Duration>,
    pub cql_uri_translation_map: Option<HashMap<SocketAddr, SocketAddr>>,
    pub cql_preferred_datacenter: Option<String>,
    pub cql_preferred_rack: Option<String>,
    pub cdc_safety_interval: Option<Duration>,
    pub cdc_sleep_interval: Option<Duration>,
    pub cdc_fine_safety_interval: Option<Duration>,
    pub cdc_fine_sleep_interval: Option<Duration>,
    /// The fetches of changed rows from the base table in flight at once for one index: the
    /// number of workers times three when not set.
    pub cdc_fetch_concurrency: Option<NonZeroUsize>,
    pub monitor_indexes_interval: Option<Duration>,
    pub engine_status_update_interval: Option<Duration>,
    pub disable_colors: bool,
    pub tls_cert_path: Option<std::path::PathBuf>,
    pub tls_key_path: Option<std::path::PathBuf>,
    pub mtls_addr: SocketAddr,
    pub mtls_ca_cert_path: Option<std::path::PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            vector_store_addr: "127.0.0.1:6080".parse().unwrap(),
            scylladb_uri: "127.0.0.1:9042".to_string(),
            threads: None,
            indexing_queue_budget: None,
            min_search_share_pct: None,
            min_background_share_pct: None,
            pattern_search_budget: None,
            memory_limit: None,
            memory_usage_check_interval: None,
            opensearch_addr: None,
            credentials: None,
            usearch_simulator: None,
            diskann_alpha: None,
            diskann_max_points: None,
            diskann_backend: None,
            alter_index_simulator: false,
            disable_colors: false,
            tls_cert_path: None,
            tls_key_path: None,
            mtls_addr: "127.0.0.1:6081".parse().unwrap(),
            mtls_ca_cert_path: None,
            cql_connection_timeout: None,
            cql_keepalive_interval: None,
            cql_keepalive_timeout: None,
            cql_tcp_keepalive_interval: None,
            cql_uri_translation_map: None,
            cql_preferred_datacenter: None,
            cql_preferred_rack: None,
            cdc_safety_interval: None,
            cdc_sleep_interval: None,
            cdc_fine_safety_interval: None,
            cdc_fine_sleep_interval: None,
            cdc_fetch_concurrency: None,
            monitor_indexes_interval: None,
            engine_status_update_interval: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Credentials {
    pub username: Option<String>,
    pub password: Option<secrecy::SecretString>,
    pub certificate_path: Option<std::path::PathBuf>,
}

#[derive(
    Clone,
    Debug,
    Eq,
    Hash,
    PartialEq,
    derive_more::AsRef,
    derive_more::Display,
    derive_more::From,
    derive_more::Into,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A keyspace name in a db.
pub struct KeyspaceName(String);

impl KeyspaceName {
    /// Returns true if this keyspace is backed by Alternator (DynamoDB-compatible API).
    /// Alternator keyspaces are prefixed with `alternator_`.
    fn is_alternator(&self) -> bool {
        self.0.starts_with("alternator_")
    }
}

impl SerializeValue for KeyspaceName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    derive_more::From,
    derive_more::AsRef,
    derive_more::Into,
    derive_more::Display,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A name of the vector index in a db.
pub struct IndexName(String);

impl SerializeValue for IndexName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Clone, Debug, PartialEq, Eq, Hash, derive_more::From, derive_more::AsRef, derive_more::Display,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A table name of the table with vectors in a db
pub struct TableName(String);

impl SerializeValue for TableName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    Ord,
    PartialOrd,
    derive_more::From,
    derive_more::Into,
    derive_more::AsRef,
    derive_more::Display,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// Name of the column in a db table.
pub struct ColumnName(String);

impl SerializeValue for ColumnName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    PartialOrd,
)]
/// Dimensions of embeddings
pub struct Dimensions(NonZeroUsize);

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    derive_more::FromStr,
)]
/// Limit number of neighbors per graph node
pub struct Connectivity(usize);

impl Default for Connectivity {
    fn default() -> Self {
        Self(16)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    derive_more::FromStr,
)]
/// Control the recall of indexing
pub struct ExpansionAdd(usize);

impl Default for ExpansionAdd {
    fn default() -> Self {
        Self(128)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    derive_more::FromStr,
)]
/// Control the quality of the search
pub struct ExpansionSearch(usize);

impl Default for ExpansionSearch {
    fn default() -> Self {
        Self(64)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default, derive_more::From)]
pub enum SpaceType {
    Euclidean,
    #[default]
    Cosine,
    DotProduct,
    Hamming,
}

impl FromStr for SpaceType {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "EUCLIDEAN" => Ok(Self::Euclidean),
            "COSINE" => Ok(Self::Cosine),
            "DOT_PRODUCT" => Ok(Self::DotProduct),
            "HAMMING" => Ok(Self::Hamming),
            _ => Err(anyhow::anyhow!("Unknown space type: {s}")),
        }
    }
}

impl Display for SpaceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Euclidean => write!(f, "EUCLIDEAN"),
            Self::Cosine => write!(f, "COSINE"),
            Self::DotProduct => write!(f, "DOT_PRODUCT"),
            Self::Hamming => write!(f, "HAMMING"),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default, derive_more::Display)]
/// Represents the quantization type for vectors.
///
/// Quantization is a process that reduces the precision of floating-point numbers,
/// which can lead to significant memory savings.
pub enum Quantization {
    /// 32-bit single-precision IEEE 754 floating-point.
    #[default]
    F32,
    /// 16-bit standard half-precision floating-point (IEEE 754).
    F16,
    /// 16-bit "Brain" floating-point.
    BF16,
    /// 8-bit signed integer.
    I8,
    /// 1-bit binary value (packed 8 per byte).
    B1,
}

impl FromStr for Quantization {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "F32" => Ok(Self::F32),
            "F16" => Ok(Self::F16),
            "BF16" => Ok(Self::BF16),
            "I8" => Ok(Self::I8),
            "B1" => Ok(Self::B1),
            _ => Err(anyhow::anyhow!("Unknown quantization type: {s}")),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default, derive_more::Display)]
/// A text analyzer a full-text index uses to split text into tokens.
pub enum Analyzer {
    #[default]
    #[display("standard")]
    Standard,
    #[display("english")]
    English,
    #[display("german")]
    German,
    #[display("french")]
    French,
    #[display("spanish")]
    Spanish,
    #[display("italian")]
    Italian,
    #[display("portuguese")]
    Portuguese,
    #[display("russian")]
    Russian,
    #[display("simple")]
    Simple,
    #[display("whitespace")]
    Whitespace,
}

impl FromStr for Analyzer {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "standard" => Ok(Self::Standard),
            "english" => Ok(Self::English),
            "german" => Ok(Self::German),
            "french" => Ok(Self::French),
            "spanish" => Ok(Self::Spanish),
            "italian" => Ok(Self::Italian),
            "portuguese" => Ok(Self::Portuguese),
            "russian" => Ok(Self::Russian),
            "simple" => Ok(Self::Simple),
            "whitespace" => Ok(Self::Whitespace),
            _ => Err(anyhow::anyhow!("Unknown analyzer: {s}")),
        }
    }
}

/// Parses the value of a boolean index option, ignoring letter case.
fn parse_bool_option(option: &str, value: &str) -> anyhow::Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(anyhow::anyhow!("Unknown {option} value: {value}")),
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::Display,
    derive_more::AsRef,
    derive_more::From,
)]
/// Whether a full-text index stores token positions, which are required by phrase queries.
pub struct Positions(bool);

impl Default for Positions {
    fn default() -> Self {
        Self(true)
    }
}

impl FromStr for Positions {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_bool_option("positions", s).map(Self)
    }
}

/// Upper bound of `min_gram` and `max_gram` of a pattern index. Every substring of a value up
/// to `max_gram` characters becomes an indexed term, so the bound keeps the index size sane.
pub const MAX_GRAM_LIMIT: usize = 8;

fn parse_gram(s: &str, name: &str) -> anyhow::Result<NonZeroUsize> {
    let value: usize = s
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("Unknown {name} value: {s}"))?;
    if value == 0 || value > MAX_GRAM_LIMIT {
        anyhow::bail!("{name} must be in 1..={MAX_GRAM_LIMIT}, got {value}");
    }
    Ok(NonZeroUsize::new(value).unwrap())
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, derive_more::AsRef, derive_more::From)]
/// Length in characters of the shortest term a pattern index stores for a value.
/// A query shorter than this cannot be answered by the index.
pub struct MinGram(NonZeroUsize);

impl Default for MinGram {
    fn default() -> Self {
        Self(NonZeroUsize::new(1).unwrap())
    }
}

impl FromStr for MinGram {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_gram(s, "min_gram").map(Self)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, derive_more::AsRef, derive_more::From)]
/// Length in characters of the longest term a pattern index stores for a value.
/// A query up to this length is a single exact term lookup; a longer one is answered by
/// intersecting its `max_gram`-long substrings and verifying the candidates.
pub struct MaxGram(NonZeroUsize);

impl Default for MaxGram {
    fn default() -> Self {
        Self(NonZeroUsize::new(3).unwrap())
    }
}

impl FromStr for MaxGram {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_gram(s, "max_gram").map(Self)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::Display,
    derive_more::AsRef,
    derive_more::From,
)]
/// Whether a pattern index distinguishes letter case. When false: values (documents) and
/// patterns are lowercased.
pub struct CaseSensitive(bool);

impl Default for CaseSensitive {
    fn default() -> Self {
        Self(true)
    }
}

impl FromStr for CaseSensitive {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_bool_option("case_sensitive", s).map(Self)
    }
}

impl CaseSensitive {
    /// Returns `text` lowercased when letter case is not distinguished, and as it is otherwise.
    pub(crate) fn fold(self, mut text: String) -> String {
        // Lowercases as tantivy's LowerCaser does. Unlike str::to_lowercase, it maps each character
        // on its own, so a final 'Σ' becomes 'σ' as elsewhere and 'ΑΣ%' matches 'ασα'.
        if self.0 {
            text
        } else if text.is_ascii() {
            text.make_ascii_lowercase();
            text
        } else {
            text.chars().flat_map(char::to_lowercase).collect()
        }
    }
}

/// The most columns a pattern index may order by.
pub const MAX_ORDER_COLUMNS: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
/// One column of a pattern index's declared order.
pub struct OrderColumn {
    pub name: ColumnName,
    /// Declared `DESC`: the index keeps the column's highest values first.
    pub descending: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
/// What a pattern index answers in: the `order_by` option.
///
/// - Absent: table order, the order a scan of the table returns, which is what a filtered `LIKE`
///   returns. Paged.
/// - `'a DESC, b'`: by those columns, each in its declared direction, then in table order; it
///   serves only queries that `ORDER BY` a prefix of them, declared or reversed.
/// - `'unordered'`: any matches, in no particular order, one page a query: no cursor to go on
///   from. It keeps no order, so it never writes a row again to put it in place, and it serves a
///   table whose key table order cannot handle.
///
/// A value that does not parse is kept as `Invalid` rather than replaced by a default, so that
/// the index is refused: an ordered index that silently became a table-order one would answer
/// `ORDER BY` queries in a plausible, wrong order.
pub enum OrderBy {
    #[default]
    Table,
    Columns(Arc<[OrderColumn]>),
    Unordered,
    Invalid(Arc<str>),
}

impl OrderBy {
    /// The declared ordering columns; none for table order or no order.
    pub fn columns(&self) -> &[OrderColumn] {
        match self {
            OrderBy::Columns(columns) => columns,
            OrderBy::Table | OrderBy::Unordered | OrderBy::Invalid(_) => &[],
        }
    }

    /// Whether the index keeps an order: table order or its declared columns.
    pub fn is_ordered(&self) -> bool {
        matches!(self, OrderBy::Table | OrderBy::Columns(_))
    }
}

impl FromStr for OrderBy {
    type Err = anyhow::Error;

    /// A comma-separated list of columns, each optionally followed by `ASC` or `DESC`, or the
    /// keyword `unordered`. Column names follow CQL's rules: unquoted ones are case-insensitive
    /// (lowercased), double-quoted ones are taken as written, with `""` for a quote. The keyword
    /// is unquoted only, so a column named `unordered` is written `"unordered"`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let items = split_order_items(s)?;
        if let [(name, false, None)] = items.as_slice()
            && name.eq_ignore_ascii_case("unordered")
        {
            return Ok(OrderBy::Unordered);
        }
        anyhow::ensure!(
            items.len() <= MAX_ORDER_COLUMNS,
            "order_by names {} columns, at most {MAX_ORDER_COLUMNS} are supported",
            items.len()
        );
        let mut columns: Vec<OrderColumn> = Vec::with_capacity(items.len());
        for (name, quoted, direction) in items {
            let name = if quoted {
                name
            } else {
                name.to_ascii_lowercase()
            };
            let name = ColumnName::from(name);
            anyhow::ensure!(
                columns.iter().all(|column| column.name != name),
                "order_by names column {name} twice"
            );
            columns.push(OrderColumn {
                name,
                descending: direction == Some(true),
            });
        }
        Ok(OrderBy::Columns(columns.into()))
    }
}

/// The items of an `order_by` value: each a name, whether it was quoted, and its direction
/// (`Some(true)` for `DESC`) if it had one.
fn split_order_items(s: &str) -> anyhow::Result<Vec<(String, bool, Option<bool>)>> {
    let mut items = Vec::new();
    let mut chars = s.chars().peekable();
    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let (name, quoted) = if chars.next_if_eq(&'"').is_some() {
            let mut name = String::new();
            loop {
                match chars.next() {
                    Some('"') if chars.next_if_eq(&'"').is_some() => name.push('"'),
                    Some('"') => break,
                    Some(c) => name.push(c),
                    None => anyhow::bail!("order_by has an unterminated quoted name: {s}"),
                }
            }
            anyhow::ensure!(!name.is_empty(), "order_by has an empty column name: {s}");
            (name, true)
        } else {
            let mut name = String::new();
            // CQL's unquoted identifiers are ASCII; anything else has to be quoted.
            while let Some(c) = chars.next_if(|c| c.is_ascii_alphanumeric() || *c == '_') {
                name.push(c);
            }
            anyhow::ensure!(!name.is_empty(), "order_by must name a column: {s}");
            (name, false)
        };
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let mut word = String::new();
        while let Some(c) = chars.next_if(|c| c.is_ascii_alphabetic()) {
            word.push(c);
        }
        let direction = match word.to_ascii_lowercase().as_str() {
            "" => None,
            "asc" => Some(false),
            "desc" => Some(true),
            _ => anyhow::bail!("order_by: expected ASC, DESC or a comma after {name}, got {word}"),
        };
        items.push((name, quoted, direction));
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        match chars.next() {
            None => return Ok(items),
            Some(',') => {}
            Some(c) => anyhow::bail!("order_by: unexpected {c:?} in {s}"),
        }
    }
}

/// A boolean index option, as ScyllaDB passes it through.
fn parse_flag(name: &str, s: &str) -> anyhow::Result<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" => Ok(true),
        "false" | "0" | "off" | "no" => Ok(false),
        _ => Err(anyhow::anyhow!("Unknown {name} value: {s}")),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
/// The order of partitions wherever the ordering columns do not decide it: the `partition_order`
/// option. Either way the rows of a partition stay together, in clustering order, and the order
/// is the same for every request, so it can be paged.
///
/// - `'scattered'`, the default: by a fixed scramble of the token. The first rows of a common
///   keyword are then partitions from all over the token ring, so the reads of their rows spread
///   over every tablet, shard and node, whatever the topology is.
/// - `'token'`: by token, the order a scan of the table returns. The first rows of every common
///   keyword are then the lowest tokens, all in the first tablet, and its replicas serve every
///   first page. In exchange a full scan delivers the rows already in the index's order.
pub enum PartitionOrder {
    #[default]
    Scattered,
    Token,
}

impl FromStr for PartitionOrder {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // In any letter case, as ScyllaDB validates the option.
        match s.to_ascii_lowercase().as_str() {
            "scattered" => Ok(Self::Scattered),
            "token" => Ok(Self::Token),
            _ => anyhow::bail!("partition_order must be 'scattered' or 'token': {s}"),
        }
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, derive_more::AsRef, derive_more::From,
)]
/// Whether a pattern index repairs the rows that arrived out of sort order into segments
/// disjoint in sort order: the `rewrite` option, on by default for an index with `order_by` and
/// a segment cap.
pub struct RewriteWideSegments(bool);

impl FromStr for RewriteWideSegments {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_flag("rewrite", s).map(Self)
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, derive_more::AsRef, derive_more::From,
)]
/// Whether a pattern index keeps the place of each gram in its value: the `positions` option,
/// off by default. With it a pattern of one run of characters, however long and whether tied to
/// an end of the value or not, is decided by the grams and no stored value is read for it. The
/// index is larger for it.
pub struct GramPositions(bool);

impl FromStr for GramPositions {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_flag("positions", s).map(Self)
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, derive_more::AsRef, derive_more::From,
)]
/// The cap on a segment's size for a pattern index that merges by sort range (P3a), or none
/// to keep Tantivy's default merge policy: the `segment_rows` option. `'0'` turns the cap off;
/// an index with `order_by` and no `segment_rows` gets [`DEFAULT_SEGMENT_ROWS`].
pub struct SegmentMaxDocs(Option<NonZeroU32>);

impl FromStr for SegmentMaxDocs {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let docs: u32 = s
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("segment_rows must be a non-negative integer: {e}"))?;
        Ok(Self(NonZeroU32::new(docs)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, derive_more::AsRef, derive_more::From)]
/// How many of a keyword's grams a pattern index intersects for a keyword past `max_gram`, the
/// ones with the fewest documents in each segment first, or none for all of them: the
/// `rarest_grams` option, `'0'` for all, [`DEFAULT_RAREST_GRAMS`] when absent. The verification
/// drops whatever the grams left out would have, so fewer grams open fewer posting lists and read
/// more candidates from the store; a keyword with no more grams than this is intersected whole.
pub struct RarestGrams(Option<NonZeroUsize>);

/// The `rarest_grams` of a pattern index that does not set it: at 10M rows on AWS (run a7be7f76,
/// `docs/dev/pattern/stage-2-ordering.md`) 4 grams took 8, 16 and 32 characters up 22-94% against
/// all of them, with no phase slower and the index the same size.
pub const DEFAULT_RAREST_GRAMS: NonZeroUsize = NonZeroUsize::new(4).unwrap();

impl Default for RarestGrams {
    fn default() -> Self {
        Self(Some(DEFAULT_RAREST_GRAMS))
    }
}

impl FromStr for RarestGrams {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let grams: usize = s
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("rarest_grams must be a non-negative integer: {e}"))?;
        Ok(Self(NonZeroUsize::new(grams)))
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, derive_more::AsRef, derive_more::From,
)]
/// The time a search request of a pattern index may take before it returns what it has settled,
/// in place of the node's (`VECTOR_STORE_PATTERN_SEARCH_BUDGET`): the `search_budget_ms` option,
/// in milliseconds, `'0'` for no limit. The node's when absent.
pub struct SearchBudgetMs(Option<u64>);

impl FromStr for SearchBudgetMs {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let millis: u64 = s
            .trim()
            .parse()
            .map_err(|e| anyhow::anyhow!("search_budget_ms must be a non-negative integer: {e}"))?;
        Ok(Self(Some(millis)))
    }
}

/// The segment cap of an ordered pattern index that does not set `segment_rows`: the flattest of
/// the caps measured at 10M rows on 2026-09-30 (`docs/dev/pattern/stage-2-ordering.md`).
pub const DEFAULT_SEGMENT_ROWS: NonZeroU32 = NonZeroU32::new(200_000).unwrap();

#[derive(Clone, Copy, derive_more::AsRef, derive_more::Display, derive_more::From)]
/// Limit the number of search result
pub struct Limit(NonZeroUsize);

impl Default for Limit {
    fn default() -> Self {
        Self(NonZeroUsize::new(1).unwrap())
    }
}

/// A restriction provided in a CQL query for filtering ANN search results.
#[derive(Debug, PartialEq)]
pub enum Restriction {
    Eq {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    In {
        lhs: ColumnName,
        rhs: Vec<CqlValue>,
    },
    Lt {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    Lte {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    Gt {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    Gte {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    EqTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    InTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Vec<CqlValue>>,
    },
    LtTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    LteTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    GtTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    GteTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
}

/// A filter to apply to an ANN search. It contains restrictions from a CQL query and a flag to
/// indicate whether ALLOW FILTERING was specified in the CQL query.
#[derive(Debug)]
pub struct Filter {
    pub restrictions: Vec<Restriction>,
    pub allow_filtering: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, derive_more::Display, derive_more::From)]
pub struct IndexVersion(Uuid);

impl IndexVersion {
    fn gregorian_ticks(&self) -> u64 {
        self.0
            .get_timestamp()
            .map(|ts| ts.to_gregorian().0)
            .unwrap_or(0)
    }
}

impl PartialOrd for IndexVersion {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IndexVersion {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.gregorian_ticks().cmp(&other.gregorian_ticks())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
/// Vector-search-specific index configuration.
pub struct IndexOptionsVs {
    pub dimensions: Dimensions,
    pub connectivity: Connectivity,
    pub expansion_add: ExpansionAdd,
    pub expansion_search: ExpansionSearch,
    pub space_type: SpaceType,
    pub quantization: Quantization,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
/// Full-text-search-specific index configuration.
pub struct IndexOptionsFts {
    pub analyzer: Analyzer,
    pub positions: Positions,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
/// Pattern-specific index configuration.
///
/// Not `Copy`: `order_by` holds column names. Clone it rather than reaching for a `*`.
pub struct IndexOptionsPattern {
    pub min_gram: MinGram,
    pub max_gram: MaxGram,
    pub case_sensitive: CaseSensitive,
    /// What the index answers in: table order, no order, or the declared columns.
    pub order_by: OrderBy,
    /// The order of partitions where the ordering columns do not decide it. The
    /// `partition_order` option.
    pub partition_order: PartitionOrder,
    /// The largest segment the index's own merge policy will build, in rows; none keeps Tantivy's
    /// default policy. The `segment_rows` option.
    pub segment_max_docs: SegmentMaxDocs,
    /// Repair the rows that arrived out of sort order (an index built by a full scan, a shuffled
    /// load, writes over the range) into segments disjoint in sort order, of at most
    /// `segment_max_docs` rows. Needs the cap. The `rewrite` option.
    pub rewrite_wide_segments: RewriteWideSegments,
    /// How many of a long keyword's rarest grams are intersected; none for all. The
    /// `rarest_grams` option.
    pub rarest_grams: RarestGrams,
    /// Whether the place of each gram is kept. The `positions` option.
    pub positions: GramPositions,
    /// The time a search request may take, where the index sets its own. The
    /// `search_budget_ms` option.
    pub search_budget: SearchBudgetMs,
}

impl IndexOptionsPattern {
    /// Checks the cross-option invariant `min_gram <= max_gram`. ScyllaDB rejects such an index
    /// at creation, so a violation here means the options were tampered with; fall back to the
    /// defaults with a warning, the same way an unparsable single option is handled.
    pub fn validated(self) -> Self {
        if self.min_gram.as_ref().get() > self.max_gram.as_ref().get() {
            tracing::warn!(
                "pattern index options min_gram={} > max_gram={}, using the defaults",
                self.min_gram.as_ref(),
                self.max_gram.as_ref()
            );
            // Only the grams are in doubt, so only the grams are reset. Dropping the sort columns
            // here would silently turn the index into one in table order, and the queries would
            // come back in the wrong order rather than failing.
            return Self {
                order_by: self.order_by,
                partition_order: self.partition_order,
                segment_max_docs: self.segment_max_docs,
                rewrite_wide_segments: self.rewrite_wide_segments,
                ..Self::default()
            };
        }
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
/// Discriminates between index types.
pub enum IndexKind {
    Vs(IndexOptionsVs),
    Fts(IndexOptionsFts),
    Pattern(IndexOptionsPattern),
}

impl IndexKind {
    pub fn as_vs(&self) -> Option<&IndexOptionsVs> {
        match self {
            IndexKind::Vs(vs) => Some(vs),
            IndexKind::Fts(_) | IndexKind::Pattern(_) => None,
        }
    }

    pub fn as_fts(&self) -> Option<&IndexOptionsFts> {
        match self {
            IndexKind::Fts(fts) => Some(fts),
            IndexKind::Vs(_) | IndexKind::Pattern(_) => None,
        }
    }

    pub fn as_pattern(&self) -> Option<&IndexOptionsPattern> {
        match self {
            IndexKind::Pattern(pattern) => Some(pattern),
            IndexKind::Vs(_) | IndexKind::Fts(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Information about an index
pub struct IndexMetadata {
    pub keyspace_name: KeyspaceName,
    pub index_name: IndexName,
    pub table_name: TableName,
    pub primary_key_columns: NonemptyArc<ColumnName>,
    pub partition_key_count: NonZeroUsize,
    pub target_columns: NonemptyArc<ColumnName>,
    pub partitioning: DbIndexPartitioning,
    pub filtering_columns: Arc<[ColumnName]>,
    /// For Alternator tables: the NativeType to decode each partition-key/
    /// filtering column with no real column in the table's CQL schema as
    /// (its value lives only in the ":attrs" map), derived from its
    /// declared DynamoDB type ("S", "N" or "B"). Empty for CQL-native
    /// tables and for columns that are real columns.
    pub alternator_attribute_types: Arc<BTreeMap<ColumnName, NativeType>>,
    pub version: IndexVersion,
    pub kind: IndexKind,
}

// Manual impl because `NativeType` (in `alternator_attribute_types`) doesn't
// implement `Hash`. Its variants are all fieldless, so hashing by
// `mem::discriminant` is exactly as precise as hashing the value itself.
impl std::hash::Hash for IndexMetadata {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.keyspace_name.hash(state);
        self.index_name.hash(state);
        self.table_name.hash(state);
        self.primary_key_columns.hash(state);
        self.partition_key_count.hash(state);
        self.target_columns.hash(state);
        self.partitioning.hash(state);
        self.filtering_columns.hash(state);
        self.alternator_attribute_types.len().hash(state);
        for (name, native_type) in self.alternator_attribute_types.iter() {
            name.hash(state);
            std::mem::discriminant(native_type).hash(state);
        }
        self.version.hash(state);
        self.kind.hash(state);
    }
}

impl IndexMetadata {
    pub fn key(&self) -> IndexKey {
        IndexKey::new(&self.keyspace_name, &self.index_name)
    }

    pub fn vs(&self) -> Option<&IndexOptionsVs> {
        self.kind.as_vs()
    }

    pub fn fts(&self) -> Option<&IndexOptionsFts> {
        self.kind.as_fts()
    }

    pub fn pattern(&self) -> Option<&IndexOptionsPattern> {
        self.kind.as_pattern()
    }

    /// The NativeType to treat `column` as, if it's a virtual Alternator
    /// attribute (see alternator_attribute_types) - None otherwise.
    pub fn alternator_native_type(&self, column: &ColumnName) -> Option<NativeType> {
        self.alternator_attribute_types.get(column).cloned()
    }

    fn discard_version(&self) -> Self {
        let mut copy = self.clone();
        copy.version = IndexVersion(Uuid::nil());
        copy
    }

    fn nonpk_partition_key_columns(&self) -> Option<impl Iterator<Item = &ColumnName>> {
        match &self.partitioning {
            DbIndexPartitioning::Global => None,
            DbIndexPartitioning::Local(pk_columns) => Some(
                pk_columns
                    .iter()
                    .filter(|col| !self.primary_key_columns.contains(col)),
            ),
        }
    }

    /// The subset of `filtering_columns` not already in `primary_key_columns`.
    /// Table::new() stores a primary-key column as Column::PrimaryKey, not a
    /// value slot, so it can't also be fetched/stored as a filtering column.
    fn nonpk_filtering_columns(&self) -> impl Iterator<Item = &ColumnName> {
        self.filtering_columns
            .iter()
            .filter(|col| !self.primary_key_columns.contains(col))
    }

    /// Every column whose value has to be fetched and kept alongside the indexed one: the filtering
    /// columns, plus a pattern index's ordering columns.
    ///
    /// Three places have to agree on this set -- the full-scan SELECT, the CDC re-SELECT and the
    /// table's column slots -- and a disagreement shows up as a row count mismatch far from the
    /// cause, so they all go through here rather than each assembling their own list.
    pub(crate) fn ingested_value_columns(&self) -> impl Iterator<Item = &ColumnName> {
        let order_columns = self
            .kind
            .as_pattern()
            .map(|options| options.order_by.columns())
            .unwrap_or_default()
            .iter()
            .map(|column| &column.name)
            .filter(move |col| {
                !self.primary_key_columns.contains(col) && !self.filtering_columns.contains(col)
            });
        self.nonpk_filtering_columns().chain(order_columns)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DbIndexPartitioning {
    Global,
    Local(NonemptyArc<ColumnName>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// The kind of custom index as declared in ScyllaDB index options.
pub enum DbIndexKind {
    VectorSearch,
    FullTextSearch,
    Pattern,
}

#[derive(Clone, Debug)]
pub struct DbCustomIndex {
    pub keyspace: KeyspaceName,
    pub index: IndexName,
    pub table: TableName,
    pub primary_key_columns: NonemptyArc<ColumnName>,
    pub partition_key_count: NonZeroUsize,
    pub target_columns: NonemptyArc<ColumnName>,
    pub partitioning: DbIndexPartitioning,
    pub filtering_columns: Arc<[ColumnName]>,
    /// See IndexMetadata::alternator_attribute_types.
    pub alternator_attribute_types: Arc<BTreeMap<ColumnName, NativeType>>,
    pub kind: DbIndexKind,
}

impl DbCustomIndex {
    pub fn key(&self) -> IndexKey {
        IndexKey::new(&self.keyspace, &self.index)
    }
}

/// A custom index present in the schema that Vector Store cannot serve.
#[derive(Clone, Debug)]
pub struct DbUnsupportedIndex {
    pub index: DbCustomIndex,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq)]
/// The indexed value read from a CDC row or full scan.
pub enum DbIndexedValue {
    Vector(Vector),
    Document(String),
    Filtering(CqlValue),
}

/// The operation read from a CDC row or full scan.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DbIndexedOperation {
    Upsert(NonemptyBox<Timestamped<DbIndexedValue>>),
    Delete(Timestamp),
}

/// A row read from a CDC row or full scan, containing the primary key and the operation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DbIndexedRow {
    pub(crate) primary_key: PrimaryKey,
    pub(crate) operation: DbIndexedOperation,
}

#[derive(Debug, derive_more::Display)]
struct NonRetryable;

/// A query-related failure caused by the caller's input (an unparsable query, or a query
/// construct that this endpoint cannot process, wrong pattern, etc.).
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct QueryError(pub(crate) String);

pub fn block_on<Output>(threads: Option<usize>, f: impl AsyncFnOnce() -> Output) -> Output {
    let mut builder = match threads {
        Some(0) | None => Builder::new_multi_thread(),
        Some(1) => Builder::new_current_thread(),
        Some(threads) => {
            let mut builder = Builder::new_multi_thread();
            builder.worker_threads(threads);
            builder
        }
    };
    builder
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move { f().await })
}

pub async fn run(
    db_driver: impl DbDriver,
    config_receivers: ConfigReceivers,
) -> anyhow::Result<(Sender<HttpServer>, Sender<HttpServer>)> {
    let node_state = node_state::new().await;

    let config_rx = config_receivers.config.clone();
    let opensearch_addr = config_rx.borrow().opensearch_addr.clone();
    let diskann_backend = config_rx.borrow().diskann_backend;

    let internals = internals::new(db_driver.clone());
    let memory = memory::new(internals.clone(), config_rx.clone());
    let pattern_config_rx = config_rx.clone();
    let worker = {
        // The pool follows the configuration as it is reloaded.
        let scheduling = |config: &Config| {
            let defaults = worker::Scheduling::default();
            worker::Scheduling {
                indexing_queue_budget: config
                    .indexing_queue_budget
                    .unwrap_or(defaults.indexing_queue_budget),
                min_search_share: config
                    .min_search_share_pct
                    .map_or(defaults.min_search_share, |pct| f64::from(pct) / 100.0),
                min_background_share: config
                    .min_background_share_pct
                    .map_or(defaults.min_background_share, |pct| f64::from(pct) / 100.0),
            }
        };
        let (scheduling_tx, scheduling_rx) =
            tokio::sync::watch::channel(scheduling(&config_rx.borrow()));
        tokio::spawn({
            let mut config_rx = config_rx.clone();
            async move {
                while config_rx.changed().await.is_ok() {
                    let new = scheduling(&config_rx.borrow_and_update());
                    scheduling_tx.send_if_modified(|current| {
                        let changed = *current != new;
                        if changed {
                            tracing::info!("worker scheduling changed: {current:?} -> {new:?}");
                            *current = new;
                        }
                        changed
                    });
                }
            }
        });
        worker::with_scheduling(scheduling_rx)
    };

    let vs_index_factory = if let Some(addr) = opensearch_addr {
        tracing::info!("Using OpenSearch index factory at {addr}");
        vs_index::new_index_factory_opensearch(addr, config_rx.clone())?
    } else if let Some(backend) = diskann_backend {
        tracing::info!("Using DiskANN index factory with the {backend:?} backend");
        vs_index::new_index_factory_diskann(config_rx.clone(), worker.clone(), memory.clone())?
    } else {
        tracing::info!("Using Usearch index factory");
        vs_index::new_index_factory_usearch(config_rx.clone(), worker.clone(), memory.clone())?
    };

    let metrics = Arc::new(Metrics::new());
    let db_actor = db::new(
        node_state.clone(),
        internals.clone(),
        config_rx,
        db_driver,
        Arc::clone(&metrics),
    )
    .await?;

    let index_engine_version = vs_index_factory.index_engine_version();
    let indexes = Arc::new(RwLock::new(Indexes::new()));
    let fts_index_factory =
        fts_index::new_fts_index_factory_tantivy(worker.clone(), memory.clone());
    let pattern_index_factory =
        pattern_index::new_factory_tantivy(worker, memory, Arc::clone(&metrics), pattern_config_rx);
    let engine = engine::new(
        db_actor,
        engine::IndexFactories {
            vs: vs_index_factory,
            fts: fts_index_factory,
            pattern: pattern_index_factory,
        },
        node_state.clone(),
        metrics.clone(),
        Arc::clone(&indexes),
        config_receivers.config,
    )
    .await?;
    metrics::spawn_refresh(Arc::clone(&metrics), engine.downgrade());

    let main = httpserver::new(
        node_state.clone(),
        Arc::clone(&indexes),
        engine.clone(),
        metrics.clone(),
        internals.clone(),
        index_engine_version.clone(),
        config_receivers.http,
    )
    .await?;

    let mtls = httpserver::new(
        node_state,
        indexes,
        engine,
        metrics,
        internals,
        index_engine_version,
        config_receivers.mtls_http,
    )
    .await?;

    Ok((main, mtls))
}

pub fn new_db_driver() -> impl DbDriver {
    db_driver::new_scylla()
}

pub fn openapi() -> OpenApi {
    httproutes::api()
}

pub async fn wait_for_shutdown() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl-C handler");
    };
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await
    };
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Percentage {
    value: f64,
}

impl Percentage {
    pub(crate) fn get(&self) -> f64 {
        self.value
    }
}

impl TryFrom<f64> for Percentage {
    type Error = String;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        if !(0.0..=100.0).contains(&value) {
            Err(format!(
                "Percentage must be between 0 and 100, got: {value}"
            ))
        } else {
            Ok(Self { value })
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Progress {
    Done,
    InProgress(Percentage),
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn test_percentage_from_f64() {
        assert_eq!(Percentage::try_from(50.0).unwrap().get(), 50.0);
        assert!(Percentage::try_from(-1.0).is_err());
        assert!(Percentage::try_from(101.0).is_err());
        assert!(Percentage::try_from(0.0).is_ok());
        assert!(Percentage::try_from(100.0).is_ok());
    }

    #[test]
    fn analyzer_parses_every_value_scylladb_accepts() {
        for (text, expected) in [
            ("standard", Analyzer::Standard),
            ("english", Analyzer::English),
            ("german", Analyzer::German),
            ("french", Analyzer::French),
            ("spanish", Analyzer::Spanish),
            ("italian", Analyzer::Italian),
            ("portuguese", Analyzer::Portuguese),
            ("russian", Analyzer::Russian),
            ("simple", Analyzer::Simple),
            ("whitespace", Analyzer::Whitespace),
        ] {
            assert_eq!(text.parse::<Analyzer>().unwrap(), expected);
            assert_eq!(text.to_uppercase().parse::<Analyzer>().unwrap(), expected);
            assert_eq!(expected.to_string(), text);
        }
    }

    #[test]
    fn analyzer_rejects_unknown_value() {
        assert!("klingon".parse::<Analyzer>().is_err());
    }

    fn index_metadata_with_alternator_types(
        types: impl IntoIterator<Item = (&'static str, NativeType)>,
    ) -> IndexMetadata {
        IndexMetadata {
            keyspace_name: "alternator_ks".into(),
            index_name: "idx".into(),
            table_name: "tbl".into(),
            primary_key_columns: NonemptyArc::new(["pk"]).unwrap(),
            partition_key_count: NonZeroUsize::new(1).unwrap(),
            target_columns: NonemptyArc::new(["embedding"]).unwrap(),
            partitioning: DbIndexPartitioning::Global,
            filtering_columns: Arc::new([]),
            alternator_attribute_types: Arc::new(
                types
                    .into_iter()
                    .map(|(name, typ)| (ColumnName::from(name), typ))
                    .collect(),
            ),
            version: IndexVersion(Uuid::new_v4()),
            kind: IndexKind::Vs(IndexOptionsVs {
                dimensions: NonZeroUsize::new(3).unwrap().into(),
                connectivity: Default::default(),
                expansion_add: Default::default(),
                expansion_search: Default::default(),
                space_type: SpaceType::Euclidean,
                quantization: Default::default(),
            }),
        }
    }

    #[test]
    fn alternator_native_type_none_for_unknown_column() {
        let metadata = index_metadata_with_alternator_types([("color", NativeType::Text)]);
        assert_eq!(metadata.alternator_native_type(&"size".into()), None);
    }

    #[test]
    fn alternator_native_type_returns_declared_type() {
        let metadata = index_metadata_with_alternator_types([("color", NativeType::Text)]);
        assert_eq!(
            metadata.alternator_native_type(&"color".into()),
            Some(NativeType::Text)
        );
    }

    #[test]
    fn analyzer_defaults_to_standard() {
        assert_eq!(Analyzer::default(), Analyzer::Standard);
    }

    #[test]
    fn positions_parses_booleans_case_insensitively() {
        assert!(*"true".parse::<Positions>().unwrap().as_ref());
        assert!(*"TRUE".parse::<Positions>().unwrap().as_ref());
        assert!(!*"false".parse::<Positions>().unwrap().as_ref());
        assert!(!*"False".parse::<Positions>().unwrap().as_ref());
        assert!("yes".parse::<Positions>().is_err());
    }

    #[test]
    fn positions_defaults_to_enabled() {
        assert!(*Positions::default().as_ref());
    }

    #[test]
    fn grams_parse_within_bounds_only() {
        assert_eq!("3".parse::<MinGram>().unwrap().as_ref().get(), 3);
        assert_eq!(" 8 ".parse::<MaxGram>().unwrap().as_ref().get(), 8);
        assert!("0".parse::<MinGram>().is_err());
        assert!("9".parse::<MaxGram>().is_err());
        assert!("three".parse::<MaxGram>().is_err());
    }

    #[test]
    fn grams_default_to_one_and_three() {
        assert_eq!(MinGram::default().as_ref().get(), 1);
        assert_eq!(MaxGram::default().as_ref().get(), 3);
    }

    #[test]
    fn pattern_options_fall_back_to_defaults_when_min_exceeds_max() {
        let inverted = IndexOptionsPattern {
            min_gram: "4".parse().unwrap(),
            max_gram: "3".parse().unwrap(),
            case_sensitive: CaseSensitive::from(false),
            order_by: OrderBy::default(),
            partition_order: crate::PartitionOrder::default(),
            segment_max_docs: SegmentMaxDocs::default(),
            rewrite_wide_segments: RewriteWideSegments::default(),
            rarest_grams: RarestGrams::default(),
            positions: GramPositions::default(),
            search_budget: SearchBudgetMs::default(),
        };
        assert_eq!(inverted.validated(), IndexOptionsPattern::default());

        // The sort column survives a gram fallback: dropping it would answer in the wrong order
        // rather than failing, which is far harder to notice.
        let inverted_ordered = IndexOptionsPattern {
            min_gram: "4".parse().unwrap(),
            max_gram: "3".parse().unwrap(),
            case_sensitive: CaseSensitive::from(false),
            order_by: "registered_at".parse().unwrap(),
            partition_order: crate::PartitionOrder::default(),
            segment_max_docs: "250000".parse().unwrap(),
            rewrite_wide_segments: RewriteWideSegments::from(true),
            rarest_grams: RarestGrams::default(),
            positions: GramPositions::default(),
            search_budget: SearchBudgetMs::default(),
        };
        assert_eq!(
            inverted_ordered.validated(),
            IndexOptionsPattern {
                order_by: "registered_at".parse().unwrap(),
                segment_max_docs: "250000".parse().unwrap(),
                rewrite_wide_segments: RewriteWideSegments::from(true),
                ..IndexOptionsPattern::default()
            }
        );

        let valid = IndexOptionsPattern {
            min_gram: "2".parse().unwrap(),
            max_gram: "2".parse().unwrap(),
            case_sensitive: CaseSensitive::from(false),
            order_by: OrderBy::default(),
            partition_order: crate::PartitionOrder::default(),
            segment_max_docs: SegmentMaxDocs::default(),
            rewrite_wide_segments: RewriteWideSegments::default(),
            rarest_grams: RarestGrams::default(),
            positions: GramPositions::default(),
            search_budget: SearchBudgetMs::default(),
        };
        assert_eq!(valid.clone().validated(), valid);
        assert_eq!(
            "0".parse::<SegmentMaxDocs>().unwrap(),
            SegmentMaxDocs::default()
        );
        assert!("many".parse::<SegmentMaxDocs>().is_err());

        assert!(*"TRUE".parse::<RewriteWideSegments>().unwrap().as_ref());
        assert!(!*"off".parse::<RewriteWideSegments>().unwrap().as_ref());
        assert!("maybe".parse::<RewriteWideSegments>().is_err());
    }

    #[test]
    fn nonpk_filtering_columns_excludes_primary_key_columns() {
        let metadata = IndexMetadata {
            keyspace_name: "ks".into(),
            index_name: "idx".into(),
            table_name: "tbl".into(),
            // "pk" is the partition key, "ck" a clustering key.
            primary_key_columns: NonemptyArc::new(["pk", "ck"]).unwrap(),
            partition_key_count: NonZeroUsize::new(1).unwrap(),
            target_columns: NonemptyArc::new(["embedding"]).unwrap(),
            partitioning: DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
            // "ck" is also a primary-key column; "f" is a genuine value column.
            filtering_columns: Arc::new(["ck".into(), "f".into()]),
            alternator_attribute_types: Arc::new(BTreeMap::new()),
            version: Uuid::new_v4().into(),
            kind: IndexKind::Vs(IndexOptionsVs {
                dimensions: Dimensions(NonZeroUsize::new(3).unwrap()),
                connectivity: Default::default(),
                expansion_add: Default::default(),
                expansion_search: Default::default(),
                space_type: Default::default(),
                quantization: Default::default(),
            }),
        };

        let filtering_columns: Vec<_> = metadata.nonpk_filtering_columns().cloned().collect();
        assert_eq!(filtering_columns, vec!["f".into()]);
    }

    #[test]
    fn case_sensitive_parses_booleans_case_insensitively() {
        assert!("true".parse::<CaseSensitive>().unwrap().0);
        assert!("TRUE".parse::<CaseSensitive>().unwrap().0);
        assert!(!"false".parse::<CaseSensitive>().unwrap().0);
        assert!(!"False".parse::<CaseSensitive>().unwrap().0);
        assert!("yes".parse::<CaseSensitive>().is_err());
    }

    #[test]
    fn case_sensitive_defaults_to_enabled() {
        assert!(CaseSensitive::default().0);
    }

    fn pattern_metadata(filtering_columns: Arc<[ColumnName]>, order_by: OrderBy) -> IndexMetadata {
        IndexMetadata {
            keyspace_name: "ks".into(),
            index_name: "idx".into(),
            table_name: "tbl".into(),
            primary_key_columns: NonemptyArc::new(["pk"]).unwrap(),
            partition_key_count: NonZeroUsize::new(1).unwrap(),
            target_columns: NonemptyArc::new(["nickname"]).unwrap(),
            partitioning: DbIndexPartitioning::Global,
            filtering_columns,
            alternator_attribute_types: Arc::new(BTreeMap::new()),
            version: Uuid::new_v4().into(),
            kind: IndexKind::Pattern(IndexOptionsPattern {
                order_by,
                ..IndexOptionsPattern::default()
            }),
        }
    }

    #[test]
    fn a_sort_column_joins_the_columns_whose_value_is_ingested() {
        let metadata = pattern_metadata(Arc::new([]), "registered_at".parse().unwrap());
        let columns: Vec<_> = metadata.ingested_value_columns().cloned().collect();
        assert_eq!(columns, vec!["registered_at".into()]);
    }

    #[test]
    fn without_a_sort_column_nothing_is_ingested_beyond_the_filtering_ones() {
        let metadata = pattern_metadata(Arc::new(["f".into()]), OrderBy::default());
        let columns: Vec<_> = metadata.ingested_value_columns().cloned().collect();
        assert_eq!(columns, vec!["f".into()]);
    }

    /// The three sites that build this list feed `Table::new()`'s column slots and the SELECT that
    /// fills them. A column listed twice would be fetched twice and throw the row-length check off
    /// far from the cause.
    #[test]
    fn a_sort_column_is_not_ingested_twice() {
        let already_filtering = pattern_metadata(Arc::new(["f".into()]), "f".parse().unwrap());
        let columns: Vec<_> = already_filtering
            .ingested_value_columns()
            .cloned()
            .collect();
        assert_eq!(columns, vec!["f".into()]);

        // A primary-key column is stored as a key offset rather than a value slot, so it must not
        // be fetched as one either.
        let primary_key = pattern_metadata(Arc::new([]), "pk".parse().unwrap());
        assert_eq!(primary_key.ingested_value_columns().count(), 0);
    }

    #[test]
    fn order_by_parses_columns_and_directions() {
        let columns = |order_by: OrderBy| -> Vec<(String, bool)> {
            order_by
                .columns()
                .iter()
                .map(|column| (column.name.as_ref().to_string(), column.descending))
                .collect()
        };
        assert_eq!(
            columns("registered_at".parse().unwrap()),
            vec![("registered_at".to_string(), false)]
        );
        // Trimmed, because CQL options come through as free text; directions in any case.
        assert_eq!(
            columns("  published_at desc ,score ASC  ".parse().unwrap()),
            vec![
                ("published_at".to_string(), true),
                ("score".to_string(), false)
            ]
        );
        // Unquoted names are case-insensitive as in CQL; quoted ones are kept, with "" for a quote.
        assert_eq!(
            columns(r#"Score, "MixedCase" DESC, "a""b""#.parse().unwrap()),
            vec![
                ("score".to_string(), false),
                ("MixedCase".to_string(), true),
                ("a\"b".to_string(), false)
            ]
        );
        assert_eq!(OrderBy::default(), OrderBy::Table);

        // The keyword, unquoted and alone; quoted or with a direction it is a column.
        assert_eq!("unordered".parse::<OrderBy>().unwrap(), OrderBy::Unordered);
        assert_eq!(
            " UNORDERED ".parse::<OrderBy>().unwrap(),
            OrderBy::Unordered
        );
        assert_eq!(
            columns(r#""unordered""#.parse().unwrap()),
            vec![("unordered".to_string(), false)]
        );
        assert_eq!(
            columns("unordered DESC".parse().unwrap()),
            vec![("unordered".to_string(), true)]
        );
        assert!(OrderBy::Table.is_ordered() && !OrderBy::Unordered.is_ordered());

        for bad in [
            "",
            "   ",
            "a,",
            ",a",
            "a b",
            "a DESC DESC",
            "a, a",
            "a; b",
            r#""unterminated"#,
            r#""""#,
            "a, b, c, d, e",
        ] {
            assert!(bad.parse::<OrderBy>().is_err(), "{bad:?} parsed");
        }
    }
}
