//! Record retriever for efficient record retrieval from Kinetica with multi-head support.
//!
//! This module provides the [`RecordRetriever`] struct which allows efficient retrieval
//! of records from GPUdb, with support for multi-head access. `RecordRetriever` instances
//! are thread safe and may be used from any number of tasks simultaneously.
//!
//! A retriever is given the [`Type`] of the table's records, takes typed key
//! values ([`ShardKeyValue`], with [`ShardKeyValue::Null`] for a null), and
//! returns the records decoded: as [`GenericRecord`]s, or as any type serde can
//! deserialize from the type's Avro schema.
//!
//! # Example
//!
//! ```no_run
//! use gpudb_api::{Kinetica, KineticaOptions, RecordRetriever, ShardKeyValue, Type};
//! use std::sync::Arc;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let options = KineticaOptions::new();
//! let kinetica = Arc::new(
//!     Kinetica::new(vec!["http://localhost:9191".to_string()], options).await?
//! );
//! let record_type = Arc::new(Type::from_table(&kinetica, "my_table").await?);
//!
//! // Create retriever with default options
//! let retriever = RecordRetriever::new(kinetica.clone(), "my_table", record_type).await?;
//!
//! // Retrieve all records
//! let response = retriever.get_by_key(&[], None).await?;
//!
//! // Retrieve records by key
//! let response = retriever.get_by_key(&[ShardKeyValue::Int(123)], None).await?;
//! for record in &response.data {
//!     println!("{:?}", record.get(0));
//! }
//!
//! // Retrieve with expression filter
//! let response = retriever.get_by_key(&[], Some("status = 'active'")).await?;
//! # Ok(())
//! # }
//! ```

use crate::bulk_inserter::same_snapshot;
use crate::bulk_inserter_common::ShardKeyValue;
use crate::generic_record::{GenericRecord, Type};
use crate::gpudb::{MultiHeadSnapshot, RingTrip};
use crate::record_key_builder::RecordKeyBuilder;
use crate::worker_list::WorkerList;
use crate::{
    AdminShowShardsRequest, GetRecordsByColumnRequest, GetRecordsByColumnResponse,
    GetRecordsRequest, GetRecordsResponse, Kinetica, KineticaError, RawGetRecordsByColumnResponse,
    ShowTableRequest,
};
use arc_swap::ArcSwap;
use log::{debug, info, warn};
use parking_lot::RwLock;
use rand::Rng;
use serde::de::DeserializeOwned;
use serde_bytes::ByteBuf;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;

/// End of set marker for retrieving all records
pub const END_OF_SET: i64 = -9999;

/// The encoding a retrieval asks the server to answer in.
///
/// Only the undecoded retrievals take one, since the decoded ones read the
/// Avro the server sends by default:
/// [`RecordRetriever::get_columns_by_key_raw`] hands the payload back as it
/// arrived, so a caller that reads Arrow or JSON itself does not pay for a
/// decode it would only undo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RecordEncoding {
    /// Avro, in `binary_encoded_response`, which is what the rest of this
    /// crate reads.
    #[default]
    Binary,
    /// JSON, in `json_encoded_response`.
    Json,
    /// An Arrow IPC stream, in `binary_encoded_response`.
    ///
    /// `/get/records/bycolumn` answers any table this way. `/get/records`
    /// takes it only for geometry columns, which is why the whole-record
    /// retrievals do not offer a choice.
    Arrow,
}

impl RecordEncoding {
    /// Returns the name the server knows this encoding by.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Binary => "binary",
            Self::Json => "json",
            Self::Arrow => "arrow",
        }
    }
}

/// Options for the RecordRetriever.
///
/// This struct provides configuration options that can be passed to the
/// `GetRecords` and `GetRecordsByColumn` calls.
#[derive(Debug, Clone, Default)]
pub struct RecordRetrieverOptions {
    /// Options map to pass to retrieval calls
    pub options: HashMap<String, String>,
}

impl RecordRetrieverOptions {
    /// Creates a new RecordRetrieverOptions with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets an option. Returns self for method chaining.
    pub fn set_option(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.options.insert(key.into(), value.into());
        self
    }

    /// Sets the expression option. Returns self for method chaining.
    pub fn set_expression(&mut self, expression: impl Into<String>) -> &mut Self {
        self.set_option("expression", expression)
    }

    /// Sets the fast index lookup option. Returns self for method chaining.
    pub fn set_fast_index_lookup(&mut self, enabled: bool) -> &mut Self {
        self.set_option("fast_index_lookup", if enabled { "true" } else { "false" })
    }
}

/// A record a [`RecordRetriever`] returns, decoded from the Avro binary form
/// the server sends by the [`Type`] the retriever was given.
///
/// Implemented for [`GenericRecord`], and for any type serde can deserialize,
/// whose fields are then read by the names in the type's Avro schema.
pub trait RetrievedRecord: Sized + Send + 'static {
    /// Decodes records of `record_type`. A failure reads "Could not decode
    /// object: ...".
    fn decode_records(
        record_type: &Arc<Type>,
        encoded: &[ByteBuf],
    ) -> Result<Vec<Self>, KineticaError>;
}

impl RetrievedRecord for GenericRecord {
    fn decode_records(
        record_type: &Arc<Type>,
        encoded: &[ByteBuf],
    ) -> Result<Vec<Self>, KineticaError> {
        GenericRecord::decode_all(record_type, encoded)
    }
}

impl<T: DeserializeOwned + Send + 'static> RetrievedRecord for T {
    fn decode_records(
        record_type: &Arc<Type>,
        encoded: &[ByteBuf],
    ) -> Result<Vec<Self>, KineticaError> {
        let could_not_decode =
            |e: &dyn std::fmt::Display| KineticaError::Api(format!("Could not decode object: {e}"));
        let schema: serde_avro_fast::Schema = record_type
            .schema_string()
            .parse()
            .map_err(|e| could_not_decode(&e))?;
        encoded
            .iter()
            .map(|record| {
                serde_avro_fast::from_datum_slice(&record[..], &schema)
                    .map_err(|e| could_not_decode(&e))
            })
            .collect()
    }
}

/// An immutable snapshot of where lookups get routed.
///
/// The counterpart of the bulk inserter's `RoutingState`, with two deliberate
/// differences:
///
/// - There is no `use_head_node`. The inserter sends a replicated table's
///   records to the head node; retrieval instead picks any live worker, since
///   every worker holds the whole table. So for retrieval "not using
///   multi-head" is exactly `!multi_head_enabled`, and a second flag could only
///   disagree with the first.
/// - `live_worker_indices` is *derived* here rather than passed in. It holds
///   indices **into** `worker_urls`, so computing it from that list in the
///   constructor makes a mismatched pair unconstructible rather than merely
///   rejected.
pub(crate) struct RetrieverRouting {
    /// Whether multi-head lookups are usable for this retriever.
    multi_head_enabled: bool,

    /// The `/get/records` URL per rank. Entry `i` is rank `i + 1`, and a rank
    /// removed from the cluster keeps its slot as `None` so the indices stay
    /// aligned with the rank numbering the shard routing table refers to.
    worker_urls: Vec<Option<Url>>,

    /// The indices of `worker_urls` holding a live worker. Derived from
    /// `worker_urls`, never supplied.
    live_worker_indices: Vec<usize>,

    /// The shard-to-rank mapping; `None` when not yet known.
    routing_table: Option<Vec<i32>>,
}

impl RetrieverRouting {
    fn new(
        multi_head_enabled: bool,
        worker_urls: Vec<Option<Url>>,
        routing_table: Option<Vec<i32>>,
    ) -> Self {
        let live_worker_indices = worker_urls
            .iter()
            .enumerate()
            .filter_map(|(i, slot)| slot.as_ref().map(|_| i))
            .collect();

        Self {
            multi_head_enabled,
            worker_urls,
            live_worker_indices,
            routing_table,
        }
    }

    /// Returns a copy carrying a different shard mapping. The URLs are
    /// unchanged, so the derived live-worker indices come out identical.
    fn with_routing_table(&self, routing_table: Option<Vec<i32>>) -> Self {
        Self {
            multi_head_enabled: self.multi_head_enabled,
            worker_urls: self.worker_urls.clone(),
            live_worker_indices: self.live_worker_indices.clone(),
            routing_table,
        }
    }
}

/// Whether an error is a connection failure: the server could not be reached,
/// including the connection failure the client reports once its own failover
/// has run out.
///
/// A server exit (`Exit`) is not one, and neither is a submit failure
/// (`Http`).
fn had_connection_failure(error: &KineticaError) -> bool {
    matches!(error, KineticaError::Connection(_))
}

/// Whether a failed look-up should fail over to another cluster: a server
/// exit, a connection failure, or an HTTP error, such as a request written in
/// full whose response was lost. A look-up changes nothing, so trying it again
/// on another cluster is safe.
fn is_failover_trigger(error: &KineticaError) -> bool {
    matches!(error, KineticaError::Exit(_) | KineticaError::Http(_))
        || had_connection_failure(error)
}

/// Object that permits efficient retrieval of records from GPUdb, with support
/// for multi-head access.
///
/// `RecordRetriever` instances are thread safe and may be used from any number
/// of tasks simultaneously. Records are returned as `R`: [`GenericRecord`]s by
/// default, or any type serde can deserialize (see [`RetrievedRecord`]).
pub struct RecordRetriever<R = GenericRecord> {
    // Table members
    kinetica: Arc<Kinetica>,
    table_name: String,
    record_type: Arc<Type>,
    options: RwLock<HashMap<String, String>>,
    table_replicated: bool,

    // Sharding members
    worker_list: RwLock<Option<WorkerList>>,
    /// The cluster a caller-supplied worker list was supplied for, by its
    /// URL, while the list is kept: it is honored as given on that cluster,
    /// and adopted from the connection only once the connection has left
    /// it, since a list of one cluster's rank addresses says nothing about
    /// another's. `None` where no list was supplied, or once it was let go.
    supplied_worker_list_cluster_url: parking_lot::Mutex<Option<String>>,

    /// Where lookups get routed, published as a single immutable value.
    ///
    /// The destination of a lookup depends on several things that must agree:
    /// whether multi-head is usable at all, the worker URL per rank, which of
    /// those slots hold a live worker, and the shard mapping. Holding them in
    /// one immutable value behind one pointer means a rebuild cannot be
    /// observed part way through: a reader sees either the whole old state or
    /// the whole new one.
    ///
    /// Every read on the lookup path must take this reference *once* into a
    /// local and use that local throughout. Re-loading mid-decision
    /// reintroduces exactly the inconsistency the snapshot exists to prevent —
    /// which is what four independent locks here used to allow.
    routing: ArcSwap<RetrieverRouting>,

    shard_key_builder: RecordKeyBuilder,

    shard_version: AtomicI64,
    shard_update_time: AtomicI64,

    // HA members
    /// The connection's multi-head snapshot this retriever last built its
    /// worker URLs from, compared by identity to tell whether the connection
    /// has moved or re-probed since; see [`MultiHeadSnapshot`].
    last_multi_head_snapshot: parking_lot::Mutex<Option<Arc<MultiHeadSnapshot>>>,
    /// Held by a failover and by an update or rebuild of the worker URLs, so
    /// none of them runs alongside another.
    monitor: tokio::sync::Mutex<()>,
    /// The shard mapping most recently fetched, which may not have been
    /// published yet. Only touched while holding `monitor`.
    pending_routing_table: parking_lot::Mutex<Option<Vec<i32>>>,
    current_head_node_url: RwLock<Option<Url>>,
    /// Mixed with a replicated table's lookup expression to choose its worker
    /// rank: drawn once per retriever, so this retriever keeps an expression
    /// on one rank and different retrievers spread it over the ranks.
    rank_salt: u64,

    /// The records this retriever returns.
    records: PhantomData<fn() -> R>,
}

impl RecordRetriever<GenericRecord> {
    /// Creates a retriever of the records of `table_name`, which are of
    /// `record_type`, returning them as [`GenericRecord`]s.
    ///
    /// The worker list is derived from the connection's own worker addresses,
    /// and records are retrieved with no options.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use gpudb_api::{Kinetica, KineticaOptions, RecordRetriever, Type};
    /// use std::sync::Arc;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let options = KineticaOptions::new();
    /// let kinetica = Arc::new(
    ///     Kinetica::new(vec!["http://localhost:9191".to_string()], options).await?
    /// );
    /// let record_type = Arc::new(Type::from_table(&kinetica, "my_table").await?);
    ///
    /// let retriever = RecordRetriever::new(kinetica, "my_table", record_type).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn new(
        kinetica: Arc<Kinetica>,
        table_name: &str,
        record_type: Arc<Type>,
    ) -> Result<Self, KineticaError> {
        Self::create(kinetica, table_name, record_type, None, None).await
    }

    /// Creates a retriever passing `options` to its retrievals.
    pub async fn with_retriever_options(
        kinetica: Arc<Kinetica>,
        table_name: &str,
        record_type: Arc<Type>,
        options: RecordRetrieverOptions,
    ) -> Result<Self, KineticaError> {
        Self::create(
            kinetica,
            table_name,
            record_type,
            None,
            Some(options.options),
        )
        .await
    }

    /// Creates a retriever with the given worker list.
    ///
    /// `None` derives the list from the connection's own worker addresses,
    /// which is the default; an empty list ([`WorkerList::empty`]) declines
    /// multi-head for this retriever.
    pub async fn with_workers(
        kinetica: Arc<Kinetica>,
        table_name: &str,
        record_type: Arc<Type>,
        workers: Option<WorkerList>,
    ) -> Result<Self, KineticaError> {
        Self::create(kinetica, table_name, record_type, workers, None).await
    }

    /// Creates a retriever with the given worker list and options.
    pub async fn with_options(
        kinetica: Arc<Kinetica>,
        table_name: &str,
        record_type: Arc<Type>,
        workers: Option<WorkerList>,
        options: Option<HashMap<String, String>>,
    ) -> Result<Self, KineticaError> {
        Self::create(kinetica, table_name, record_type, workers, options).await
    }
}

impl<T: DeserializeOwned + Send + 'static> RecordRetriever<T> {
    /// Creates a retriever returning records decoded as `T`, from the Avro
    /// schema of `record_type`. `workers` and `options` are as for
    /// [`RecordRetriever::with_options`].
    ///
    /// ```no_run
    /// use gpudb_api::{Kinetica, KineticaOptions, RecordRetriever, ShardKeyValue, Type};
    /// use std::sync::Arc;
    ///
    /// #[derive(serde::Deserialize)]
    /// struct Row {
    ///     id: i32,
    ///     name: Option<String>,
    /// }
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// # let kinetica = Arc::new(Kinetica::new(vec!["http://localhost:9191".to_string()], KineticaOptions::new()).await?);
    /// let record_type = Arc::new(Type::from_table(&kinetica, "my_table").await?);
    /// let retriever = RecordRetriever::<Row>::new_typed(kinetica, "my_table", record_type, None, None).await?;
    /// let rows: Vec<Row> = retriever.get_by_key(&[ShardKeyValue::Int(1)], None).await?.data;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn new_typed(
        kinetica: Arc<Kinetica>,
        table_name: &str,
        record_type: Arc<Type>,
        workers: Option<WorkerList>,
        options: Option<HashMap<String, String>>,
    ) -> Result<Self, KineticaError> {
        Self::create(kinetica, table_name, record_type, workers, options).await
    }
}

impl<R: RetrievedRecord> RecordRetriever<R> {
    /// The constructor the others call.
    async fn create(
        kinetica: Arc<Kinetica>,
        table_name: &str,
        record_type: Arc<Type>,
        workers: Option<WorkerList>,
        options: Option<HashMap<String, String>>,
    ) -> Result<Self, KineticaError> {
        let options = options.unwrap_or_default();

        // Keep track of which cluster the connection is on, to tell later
        // whether it failed over
        let current_head_node_url = kinetica.url();

        // Check whether the table is replicated; in case we can't figure it
        // out, we will pretend it is not. It's OK if the table does not exist
        // yet: the retriever may well be created before the table is.
        let table_replicated = match kinetica
            .show_table_raw(&ShowTableRequest {
                table_name: table_name.to_string(),
                options: HashMap::new(),
            })
            .await
        {
            Ok(response) => match response.table_descriptions.first() {
                Some(descriptions) => descriptions.iter().any(|d| d == "REPLICATED"),
                None => {
                    return Err(KineticaError::Config(
                        "The /show/table response has no table descriptions".to_string(),
                    ))
                }
            },
            Err(e) => {
                debug!("Could not read table '{table_name}' for record retrieval: {e}");
                false
            }
        };

        // If no worker list is given, use the rank URLs the connection has
        // determined for its current cluster, which is the route the bulk
        // inserter takes: acquired rather than read from the snapshot the
        // connection holds, so that the first retriever built after connecting
        // or after a fail-over does not start on unverified addresses and
        // rebuild on its first retrieval.
        //
        // Those URLs were filtered through the user's hostname regex, checked
        // to answer, and carry the empty slots for ranks removed from the
        // cluster.
        //
        // Note passing `None` does *not* disable multi-head; it is the default
        // behavior. To decline multi-head for one retriever, pass
        // `WorkerList::empty()`.
        let supplied_worker_list_cluster_url = workers
            .as_ref()
            .filter(|wl| !wl.is_empty() && !wl.disables_multi_head())
            .and_then(|_| kinetica.url().map(|u| u.to_string()));
        let (worker_list, last_multi_head_snapshot) = match workers {
            Some(workers) => (workers, kinetica.current_multi_head_snapshot()),
            None => {
                let snapshot = kinetica.acquire_multi_head_snapshot(false).await;
                let workers = WorkerList::from_snapshot(snapshot.as_deref());
                if workers.is_empty() {
                    info!("No worker rank URLs available for record retrieval; using head node instead.");
                }
                (workers, snapshot)
            }
        };

        // Multi-head lookups are usable if they are turned on at the server and
        // the rank URLs are reachable from this client
        let multi_head_enabled = !worker_list.is_empty();

        let shard_key_builder = RecordKeyBuilder::from_type(&record_type)?;

        let worker_urls = if multi_head_enabled {
            Self::build_worker_urls_from_list(&worker_list)
        } else {
            Vec::new()
        };

        let retriever = Self {
            kinetica,
            table_name: table_name.to_string(),
            record_type,
            options: RwLock::new(options),
            table_replicated,
            worker_list: RwLock::new(Some(worker_list)),
            supplied_worker_list_cluster_url: parking_lot::Mutex::new(
                supplied_worker_list_cluster_url,
            ),
            // Publish the initial routing state as one value, before anything
            // can read it. The shard mapping is not known yet; it is fetched
            // below and published as a snapshot of its own.
            routing: ArcSwap::from_pointee(RetrieverRouting::new(
                multi_head_enabled,
                worker_urls,
                None,
            )),
            shard_key_builder,
            shard_version: AtomicI64::new(0),
            shard_update_time: AtomicI64::new(0),
            // Remember the initial multi-head state, to detect a change after a
            // failover, fail-back or rebalance
            last_multi_head_snapshot: parking_lot::Mutex::new(last_multi_head_snapshot),
            monitor: tokio::sync::Mutex::new(()),
            pending_routing_table: parking_lot::Mutex::new(None),
            current_head_node_url: RwLock::new(current_head_node_url),
            rank_salt: rand::rng().random(),
            records: PhantomData,
        };

        if multi_head_enabled {
            // Fetch the shard mapping that goes with these URLs. A missing
            // mapping is reported when a lookup needs it.
            retriever.update_worker_queues(false).await?;
        }

        Ok(retriever)
    }

    // ==================== Getter Methods ====================

    /// Gets the connection from which records will be retrieved.
    pub fn kinetica(&self) -> &Arc<Kinetica> {
        &self.kinetica
    }

    /// Gets the name of the table from which records will be retrieved.
    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// Returns whether this RecordRetriever is using the head rank for simple
    /// record fetching (not utilizing the server's key lookup feature).
    pub fn is_using_head_rank(&self) -> bool {
        !self.routing.load().multi_head_enabled
    }

    /// Returns whether this RecordRetriever is using worker ranks for key lookups.
    pub fn is_doing_worker_lookup(&self) -> bool {
        self.routing.load().multi_head_enabled
    }

    /// Gets the options currently used for the retriever methods.
    pub fn options(&self) -> HashMap<String, String> {
        self.options.read().clone()
    }

    /// Sets the options to be used for the retriever methods.
    pub fn set_options(&self, options: HashMap<String, String>) {
        *self.options.write() = options;
    }

    // ==================== Thread-safe URL Management ====================

    fn current_head_node_url(&self) -> Option<Url> {
        self.current_head_node_url.read().clone()
    }

    fn set_current_head_node_url(&self, url: Option<Url>) {
        *self.current_head_node_url.write() = url;
    }

    /// Builds worker URLs from a worker list by appending /get/records path.
    fn build_worker_urls_from_list(worker_list: &WorkerList) -> Vec<Option<Url>> {
        worker_list
            .iter()
            .map(|opt_url| {
                opt_url
                    .as_ref()
                    .map(|url| crate::gpudb::append_path_to_url(url, "/get/records"))
            })
            .collect()
    }

    // ==================== HA Failover Methods ====================

    /// Whether a rebuild may replace the worker list: `false` while a
    /// caller-supplied list is kept, on the cluster it was supplied for. Lets
    /// the list go once the connection has left that cluster.
    fn keep_supplied_worker_list(&self) -> bool {
        let mut supplied = self.supplied_worker_list_cluster_url.lock();
        let Some(cluster_url) = supplied.as_deref() else {
            return true;
        };
        if self.kinetica.url().map(|u| u.to_string()).as_deref() == Some(cluster_url) {
            debug!("Keeping the caller-supplied worker list on its own cluster");
            return false;
        }
        debug!(
            "The connection has left the cluster the worker list was supplied for; adopting the \
             connection's list"
        );
        *supplied = None;
        true
    }

    /// Whether this retriever is on the head node for want of usable ranks,
    /// not by the caller's choice, so that a rank update finding the
    /// cluster's ranks answering again, on this cluster or on the one moved
    /// to, is followed rather than waited out for the life of the object.
    fn worker_ranks_may_be_usable_again(&self) -> bool {
        !self.routing.load().multi_head_enabled
            && !self
                .worker_list
                .read()
                .as_ref()
                .is_some_and(|wl| wl.disables_multi_head())
    }

    /// Asks the connection to fail over to another cluster, within the ring
    /// trip of the retrieval the failure belongs to, and records where it
    /// ended up. The selection is the connection's: it returns a cluster it
    /// found usable, having probed it.
    async fn force_failover(&self, old_url: &Url, trip: &RingTrip) -> Result<(), KineticaError> {
        let _monitor = self.monitor.lock().await;
        self.kinetica.switch_url_within_trip(old_url, trip).await?;

        // Record where the connection ended up
        self.set_current_head_node_url(self.kinetica.url());
        Ok(())
    }

    // ==================== Worker Queue Update Methods ====================

    /// Updates the shard mapping and, optionally, rebuilds the worker URLs.
    ///
    /// With the shard version unchanged and the connection's multi-head
    /// snapshot the one the URLs were built from, nothing has moved, and only
    /// a rebuild that was asked for is attempted. Otherwise the new mapping is
    /// published and the URLs are rebuilt if asked for, re-probing the cluster
    /// when the shard version changed.
    ///
    /// Returns whether the shard mapping was updated.
    async fn update_worker_queues(
        &self,
        do_reconstruct_worker_urls: bool,
    ) -> Result<bool, KineticaError> {
        let _monitor = self.monitor.lock().await;
        self.update_worker_queues_locked(do_reconstruct_worker_urls, true)
            .await
    }

    /// [`Self::update_worker_queues`], for a caller holding `monitor`.
    ///
    /// `publish_shard_mapping` is whether a newly fetched shard mapping is
    /// published on its own. The rebuild, about to publish a whole routing
    /// state of its own, passes `false` and takes the mapping from
    /// `pending_routing_table`, so a new mapping is never published alongside
    /// URLs it does not describe.
    fn update_worker_queues_locked(
        &self,
        do_reconstruct_worker_urls: bool,
        publish_shard_mapping: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, KineticaError>> + Send + '_>>
    {
        Box::pin(async move {
            // Rebuilt while multi-head is on for this retriever, and also
            // where it is on the head node for want of usable ranks, so that a
            // rank update finding them answering again is followed
            let reconstruct_worker_urls = do_reconstruct_worker_urls
                && (self.routing.load().multi_head_enabled
                    || self.worker_ranks_may_be_usable_again());
            debug!("Reconstruct worker URLs?: {reconstruct_worker_urls}");

            // Get the latest shard mapping information; this request may fail over
            let shard_info = match self
                .kinetica
                .admin_show_shards_raw(&AdminShowShardsRequest::default())
                .await
            {
                Ok(info) => info,
                Err(e) => {
                    // Only a connection failure returns false; any other failure,
                    // a submit failure (`Http`) included, is returned as an error.
                    if had_connection_failure(&e) {
                        debug!("Had connection failure: {e}");
                        return Ok(false);
                    }
                    return Err(e);
                }
            };

            let new_shard_version = shard_info.version;
            let shard_mapping_changed =
                self.shard_version.load(Ordering::SeqCst) != new_shard_version;

            if !shard_mapping_changed {
                // Also check whether the connection moved to another cluster, or
                // re-probed this one, since the URLs were last built
                let current_snapshot = self.kinetica.current_multi_head_snapshot();
                let unchanged =
                    same_snapshot(&current_snapshot, &self.last_multi_head_snapshot.lock());
                if unchanged {
                    debug!("Same cluster and shard version");
                    if reconstruct_worker_urls {
                        return self.reconstruct_worker_urls_locked(false).await;
                    }
                    debug!("Returning false");
                    return Ok(false);
                }
                // Record the snapshot now current, so the next call compares
                // against it rather than against the one left behind
                *self.last_multi_head_snapshot.lock() = current_snapshot;
            }

            // Save the new shard version and when it was updated
            self.shard_version
                .store(new_shard_version, Ordering::SeqCst);
            self.shard_update_time.store(now_millis(), Ordering::SeqCst);

            // Record the new shard mapping, and publish it unless the caller is
            // about to publish a routing state of its own
            *self.pending_routing_table.lock() = Some(shard_info.rank.clone());
            if publish_shard_mapping {
                let new_routing = self
                    .routing
                    .load()
                    .with_routing_table(Some(shard_info.rank));
                self.routing.store(Arc::new(new_routing));
            }

            // We may have failed over during /admin/show/shards
            self.set_current_head_node_url(self.kinetica.url());

            if reconstruct_worker_urls {
                self.reconstruct_worker_urls_locked(shard_mapping_changed)
                    .await?;
            }

            debug!("Returning true");
            Ok(true)
        })
    }

    /// Rebuilds the worker URLs for the cluster the connection is on now.
    ///
    /// `topology_may_have_moved` is what the caller observed: `true` when the
    /// server reported a shard mapping change, so the connection re-probes
    /// before answering; `false` after a cluster change, which the switch
    /// already probed. Returns whether the URLs were rebuilt. The caller holds
    /// `monitor`.
    async fn reconstruct_worker_urls_locked(
        &self,
        topology_may_have_moved: bool,
    ) -> Result<bool, KineticaError> {
        // A caller-supplied empty list is authoritative and never replaced; see
        // the matching note in the bulk inserter's rebuild.
        {
            let worker_list = self.worker_list.read();
            let Some(worker_list) = worker_list.as_ref() else {
                return Err(KineticaError::Config("No worker list exists!".to_string()));
            };
            if worker_list.disables_multi_head() {
                debug!("Worker list declines multi-head; not rebuilding");
                return Ok(false);
            }
        }

        // A caller-supplied list is honored as given on its own cluster, and
        // adopted from the connection only once the connection has left it
        if !self.keep_supplied_worker_list() {
            return Ok(false);
        }

        // Ask the connection for the current cluster's addresses, and build
        // from that same answer
        let snapshot = self
            .kinetica
            .acquire_multi_head_snapshot(topology_may_have_moved)
            .await;
        let new_worker_list = WorkerList::from_snapshot(snapshot.as_deref());

        // Two lists are equal when they name the same ranks, holes included
        if self.worker_list.read().as_ref() == Some(&new_worker_list) {
            debug!("Worker list remained the same; returning false");
            return Ok(false);
        }

        // Update the worker list, and remember the exact answer these
        // addresses came from, not the cluster
        *self.worker_list.write() = Some(new_worker_list.clone());
        *self.last_multi_head_snapshot.lock() = snapshot;

        // Recompute whether multi-head is still usable
        let multi_head_enabled = !new_worker_list.is_empty();
        let worker_urls = Self::build_worker_urls_from_list(&new_worker_list);

        // Fetch the shard mapping for the new URL set without letting it be
        // published on its own, so it is never paired with the URLs still in
        // place. The fetch leaves nothing pending when the shard version has
        // not moved, and the mapping in force then still applies. A failure
        // here leaves the new worker list recorded but the routing state as it
        // was.
        let mut routing_table = self.routing.load().routing_table.clone();
        if multi_head_enabled {
            *self.pending_routing_table.lock() = None;
            self.update_worker_queues_locked(false, false).await?;
            if let Some(pending) = self.pending_routing_table.lock().clone() {
                routing_table = Some(pending);
            }
        }

        // Publish the whole new routing state with one store, so a concurrent
        // lookup sees either all of the old state or all of the new one
        self.routing.store(Arc::new(RetrieverRouting::new(
            multi_head_enabled,
            worker_urls,
            routing_table,
        )));

        debug!("Worker list was updated, returning true");
        Ok(true)
    }

    // ==================== Record Retrieval Methods ====================

    /// Decides where a retrieval goes and builds its filter: returns whether
    /// to look up on a worker, the filter, and whether key values were given.
    ///
    /// Whether the retriever's options ask the server to sort what a lookup
    /// returns, which only the head node does: a non-empty `sort_by`, or a
    /// non-empty `order_by` for a read by column. A sort order given with no
    /// sort column asks for nothing and routes nothing.
    fn sorts(&self) -> bool {
        let options = self.options.read();
        ["sort_by", "order_by"].iter().any(|option| {
            options
                .get(*option)
                .is_some_and(|columns| !columns.is_empty())
        })
    }

    /// No key values (an empty slice) reads via the head node, unless the
    /// table is replicated and, for `get_by_key`, an expression is given. Key
    /// values must be given for a keyed table; they become a filter, joined
    /// with the expression if there is one.
    fn prepare_retrieval_params(
        &self,
        routing: &RetrieverRouting,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
        check_expression_for_replicated: bool,
        pinned: bool,
    ) -> Result<(bool, Option<String>, bool), KineticaError> {
        // A worker rank does not sort, and refuses a request that asks it to;
        // a sorted lookup goes to the head node whatever the table. A page
        // already pinned to a rank keeps it, so a sort set partway through a
        // lookup fails at the rank rather than silently reordering the pages
        // that remain.
        let mut do_worker_lookup = routing.multi_head_enabled && (pinned || !self.sorts());
        let mut composite_expression = expression.map(str::to_string);
        let key_values_specified = !key_values.is_empty();

        if !key_values_specified {
            // Use head rank if table is [randomly] sharded and no keys are given,
            // or if the table is replicated and no expression (or keys) is given.
            if !self.table_replicated
                || (check_expression_for_replicated && expression.is_none_or(str::is_empty))
            {
                do_worker_lookup = false;
            }
        } else {
            // Eliminate the case where key values are given, but the table has
            // no key columns with which to associate them
            if !self.shard_key_builder.has_key() {
                return Err(KineticaError::Config(
                    "Cannot associate the specified key values with columns, as the table has no primary or shard key.".to_string(),
                ));
            }

            // Since we have a keyed table, build the composite expression to be
            // used for both sharded-with-PK/SK and replicated-with-PK tables.
            // This runs before the retrieval is attempted, so a bad key value
            // is reported directly — never retried, and never the
            // cause of a shard-mapping refresh.
            let key_expression = self.shard_key_builder.build_expression(key_values)?;

            // If the key expression exists, but the filter expression doesn't,
            // use the key, otherwise if both exist, concatenate both
            if let Some(key_expression) = key_expression.filter(|k| !k.is_empty()) {
                composite_expression = match expression {
                    Some(expr) if !expr.is_empty() => {
                        Some(format!("({key_expression}) and ({expr})"))
                    }
                    _ => Some(key_expression),
                };
            }
        }

        Ok((do_worker_lookup, composite_expression, key_values_specified))
    }

    /// Recovers from a failed retrieval, and decides whether to retry.
    ///
    /// Every failure but an authorization one (which the caller propagates
    /// before getting here) comes through, and is handled in two steps:
    ///
    /// 1. A failover trigger ([`is_failover_trigger`]) fails over to another
    ///    cluster in the HA ring, within the retrieval's `trip`, which bounds
    ///    the fail-overs made for it to one round of the ring and gathers the
    ///    causes met on the way. Anything else — a server-side error such as
    ///    a bad filter, a submit failure, an unroutable key — does not.
    /// 2. Whatever the failure, the shard mapping and worker URLs are
    ///    refreshed, because a failure may be the symptom of a changed
    ///    cluster. Known cost: a failure that has nothing to do with the
    ///    cluster, a bad filter say, still costs an `/admin/show/shards` round
    ///    trip, and is retried if the mapping happened to change meanwhile.
    ///
    /// Returns Ok(true) if the retrieval should be retried, Ok(false) if not,
    /// or Err when failover has run out of clusters.
    async fn handle_retrieval_error(
        &self,
        error: &KineticaError,
        curr_url: &Option<Url>,
        trip: &mut RingTrip,
        retrieval_attempt_timestamp: i64,
    ) -> Result<bool, KineticaError> {
        let mut did_failover_succeed = false;

        if is_failover_trigger(error) {
            warn!("Got an exit or other connection error: {error}");

            if let Some(ref url) = curr_url {
                // The cause met on this cluster, after those met before it
                trip.met(format!("{url}: {}", error.cause_description()));
                match self.force_failover(url, trip).await {
                    Ok(()) => did_failover_succeed = true,
                    Err(e2) => {
                        // The retrieval has now tried every cluster in the HA
                        // ring, so propagate to the caller: what failed on
                        // each cluster, the first first, as its error (or
                        // that error's cause) prints, then why the failover
                        // did. Running out of clusters is reported as a
                        // connection failure, so it is a `Connection` error.
                        // The cost is the error chain — the causes are in
                        // the message, not attached as a source.
                        return Err(KineticaError::Connection(format!(
                            "{}; {}",
                            trip.causes_met(),
                            e2.message()
                        )));
                    }
                }
            }
        } else {
            debug!("Caught an error: {error}");
        }

        debug!("Did failover succeed? {did_failover_succeed}");

        // Update worker queues. A failure to rebuild must not displace the error
        // we are recovering from; report it and carry on to the retry decision
        // with the queues left unchanged.
        debug!("Updating worker queues");
        let updated_worker_queues = match self.update_worker_queues(true).await {
            Ok(updated) => updated,
            Err(rebuild_err) => {
                warn!(
                    "Could not update the worker queues while recovering from <{error}>: {rebuild_err}"
                );
                false
            }
        };
        debug!("Did we update the worker queue? {updated_worker_queues}");

        let shard_update_time = self.shard_update_time.load(Ordering::SeqCst);
        let retry = did_failover_succeed
            || updated_worker_queues
            || retrieval_attempt_timestamp < shard_update_time;

        debug!("'retry' value: {retry}");
        Ok(retry)
    }

    /// Retrieves records with the given key values and filter expression.
    ///
    /// This method operates in four modes, depending on the parameters passed:
    /// - **key values only**: attempts a direct-to-rank lookup for records matching the given key values
    /// - **key values and expression**: attempts a direct-to-rank lookup for records matching the
    ///   given key values, filtering them by the given expression
    /// - **expression only**: requests, via the head rank, all records in the table matching
    ///   the given filter expression
    /// - **neither**: retrieves all records from the table via the head rank
    ///
    /// # Arguments
    ///
    /// * `key_values` - The key values to use for the lookup, one per key column in
    ///   key order, or none; these must correspond to either the explicit or implicit
    ///   shard key for sharded tables or the primary key of replicated tables. Each
    ///   must be of a type its column takes (see [`RecordKeyBuilder::build_expression`]).
    /// * `expression` - A filter expression that will be applied to the data requested by the
    ///   key values; if no key values are specified this filter will be applied to all of the
    ///   data in the target table
    ///
    /// # Returns
    ///
    /// The requested records, decoded.
    pub async fn get_by_key(
        &self,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
    ) -> Result<GetRecordsResponse<R>, KineticaError> {
        self.get_by_key_with_offset(key_values, expression, 0).await
    }

    /// Retrieves records with the given key values and filter expression, starting from an offset.
    ///
    /// # Arguments
    ///
    /// * `key_values` - The key values to use for the lookup, or none
    /// * `expression` - A filter expression
    /// * `offset` - Offset of the record(s) within the result set to return
    ///
    /// # Returns
    ///
    /// The requested records, decoded.
    pub async fn get_by_key_with_offset(
        &self,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
        offset: i64,
    ) -> Result<GetRecordsResponse<R>, KineticaError> {
        // The retrieval's ring trip: it is sent to each cluster at most once
        let mut trip = self.kinetica.start_ring_trip();
        self.get_by_key_page(key_values, expression, offset, END_OF_SET, None, &mut trip)
            .await
    }

    /// Makes a lookup whose records are read a page at a time; see
    /// [`Lookup`]. The lookup is made here and sent when it is read.
    ///
    /// # Arguments
    ///
    /// * `key_values` - The key values to use for the lookup, as for
    ///   [`get_by_key`](Self::get_by_key), or none
    /// * `expression` - A filter expression applied to the records the key
    ///   values select, or to the whole table
    /// * `page_size` - How many records to read from the server at a time,
    ///   or 0 for the server's own page size
    ///
    /// # Errors
    ///
    /// Fails if the lookup is on a replicated table, would go to a worker
    /// rank, and no worker rank is live.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use gpudb_api::*;
    /// # async fn example(retriever: RecordRetriever) -> Result<(), KineticaError> {
    /// let mut lookup = retriever.lookup(&[], Some("id > 100"), 1000)?;
    /// println!("{} records", lookup.size().await?);
    /// while let Some(record) = lookup.next().await? {
    ///     println!("{record:?}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn lookup<'k>(
        &self,
        key_values: &[ShardKeyValue<'k>],
        expression: Option<&str>,
        page_size: i64,
    ) -> Result<Lookup<'_, 'k, R>, KineticaError> {
        Ok(Lookup {
            retriever: self,
            key_values: key_values.to_vec(),
            expression: expression.map(str::to_string),
            page_size: if page_size > 0 { page_size } else { END_OF_SET },
            routing: None,
            worker: None,
            page: std::collections::VecDeque::new(),
            offset: 0,
            started: false,
            more: true,
            total: -1,
        })
    }

    /// Retrieves up to `limit` records from `offset`, as
    /// [`get_by_key_with_offset`](Self::get_by_key_with_offset) does. With a
    /// `pinned` worker, a lookup that goes to a worker goes to that one, and a
    /// failure that would be retried after recovery fails instead: the page
    /// cannot come from another rank.
    async fn get_by_key_page(
        &self,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
        offset: i64,
        limit: i64,
        pinned: Option<&Url>,
        trip: &mut RingTrip,
    ) -> Result<GetRecordsResponse<R>, KineticaError> {
        // Take the routing state once and route this lookup entirely from that
        // snapshot. A rebuild running concurrently publishes a new one; this
        // lookup then goes wherever the state it was routed against said, which
        // is consistent, rather than to a destination assembled from both.
        // `load_full` rather than `load`: the snapshot is held across awaits,
        // and an ArcSwap guard is not Send.
        let routing = self.routing.load_full();

        let (do_worker_lookup, composite_expression, key_values_specified) = self
            .prepare_retrieval_params(&routing, key_values, expression, true, pinned.is_some())?;

        // Create the options for the key lookup; first include general options
        let mut retrieval_options = self.options.read().clone();

        // Add the retrieval expression to the options, if any
        if let Some(expr) = composite_expression.as_deref().filter(|e| !e.is_empty()) {
            retrieval_options.insert("expression".to_string(), expr.to_string());

            // If key values were specified, add fast index lookup option
            if key_values_specified {
                retrieval_options.insert("fast_index_lookup".to_string(), "true".to_string());
            }
        }

        let request = GetRecordsRequest {
            table_name: self.table_name.clone(),
            offset,
            limit,
            encoding: "binary".to_string(),
            options: retrieval_options,
        };

        let retrieval_attempt_timestamp = now_millis();
        let curr_url = self.current_head_node_url();

        let result = self
            .try_get_by_key(
                &routing,
                do_worker_lookup,
                key_values,
                &request,
                composite_expression.as_deref(),
                pinned,
            )
            .await;

        match result {
            Ok(records) => Ok(records),
            // Any permission related problem should get propagated
            Err(KineticaError::Unauthorized(msg)) => Err(KineticaError::Unauthorized(msg)),
            Err(e) => {
                let should_retry = self
                    .handle_retrieval_error(&e, &curr_url, trip, retrieval_attempt_timestamp)
                    .await?;

                if should_retry {
                    // A pinned page cannot be retried: the routing it was
                    // pinned against is gone, and a page from another rank
                    // could repeat or skip records
                    if let Some(worker) = pinned {
                        return Err(KineticaError::caused(
                            format!(
                                "The lookup cannot go on from rank <{worker}> after a change of cluster or shard \
                                 mapping: {}",
                                e.message()
                            ),
                            e,
                        ));
                    }
                    // Retried for the same page: the same offset, and the
                    // original expression rather than the composite one, which
                    // the retry builds again from the routing then in force.
                    //
                    // Each retry is a whole new attempt with its own recovery,
                    // on the same trip: a retry after a fail-over draws on it,
                    // so the page goes to each cluster at most once, while a
                    // shard mapping that keeps changing retries again. The
                    // recursion is boxed, so it grows the heap rather than
                    // the stack.
                    //
                    // Keep the original failure if the retry also fails. It is the
                    // diagnosis; the retry's own failure is usually a consequence
                    // of it, and replacing it loses the only useful message.
                    return Box::pin(
                        self.get_by_key_page(key_values, expression, offset, limit, None, trip),
                    )
                    .await
                    .map_err(|retry_err| {
                        KineticaError::caused(
                            format!(
                                "{}; the retry after recovery also failed: {}",
                                e.message(),
                                retry_err.message()
                            ),
                            e,
                        )
                    });
                }

                Err(KineticaError::caused(e.message(), e))
            }
        }
    }

    /// One attempt at a `get_by_key`. A failure anywhere in it, decoding and
    /// the refresh after rerouted data included, goes through the caller's
    /// recovery.
    async fn try_get_by_key(
        &self,
        routing: &RetrieverRouting,
        do_worker_lookup: bool,
        key_values: &[ShardKeyValue<'_>],
        request: &GetRecordsRequest,
        composite_expression: Option<&str>,
        pinned: Option<&Url>,
    ) -> Result<GetRecordsResponse<R>, KineticaError> {
        let expression_text = composite_expression.unwrap_or("null");
        let response = if !do_worker_lookup {
            debug!("Retrieving records from rank-0 with <{expression_text}>");
            self.kinetica.get_records_raw(request).await?
        } else {
            let url = match pinned {
                Some(worker) => worker.clone(),
                None => self.select_worker_url(routing, key_values, composite_expression)?,
            };
            debug!("Retrieving records from <{url}> with <{expression_text}>");
            self.kinetica
                .get_records_from_url(url.as_str(), request)
                .await?
        };

        // Check if shard re-balancing is under way at the server; if so, we
        // need to update the shard mapping
        if crate::gpudb::is_data_rerouted(&response.info) {
            self.update_worker_queues(true).await?;
        }

        Ok(GetRecordsResponse {
            data: R::decode_records(&self.record_type, &response.records_binary)?,
            table_name: response.table_name,
            type_name: response.type_name,
            type_schema: response.type_schema,
            total_number_of_records: response.total_number_of_records,
            has_more_records: response.has_more_records,
            info: HashMap::new(),
        })
    }

    /// Retrieves specific columns with the given key values and filter expression.
    ///
    /// # Arguments
    ///
    /// * `columns` - The requested columns (which can include expressions). May use "*" for all columns.
    /// * `key_values` - The key values to use for the lookup, or none
    /// * `expression` - A filter expression
    ///
    /// # Returns
    ///
    /// The requested records, typed by the response.
    pub async fn get_columns_by_key(
        &self,
        columns: Vec<String>,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
    ) -> Result<GetRecordsByColumnResponse, KineticaError> {
        self.get_columns_by_key_with_offset(columns, key_values, expression, 0)
            .await
    }

    /// Retrieves specific columns with the given key values and filter expression, starting from an offset.
    ///
    /// # Arguments
    ///
    /// * `columns` - The requested columns
    /// * `key_values` - The key values to use for the lookup, or none
    /// * `expression` - A filter expression
    /// * `offset` - Offset of the record(s) within the result set to return
    ///
    /// # Returns
    ///
    /// The requested records, typed by the response.
    pub async fn get_columns_by_key_with_offset(
        &self,
        columns: Vec<String>,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
        offset: i64,
    ) -> Result<GetRecordsByColumnResponse, KineticaError> {
        let mut trip = self.kinetica.start_ring_trip();
        self.by_column(
            columns,
            key_values,
            expression,
            offset,
            RecordEncoding::Binary,
            decode_by_column,
            &mut trip,
        )
        .await
    }

    /// Retrieves specific columns, handing the server's response back as it
    /// arrived rather than decoding it.
    ///
    /// The routing is the one [`RecordRetriever::get_columns_by_key`] does:
    /// the key picks the rank holding its shard, and a moved shard or a lost
    /// cluster is recovered from the same way. Only the end differs. The
    /// payload is left where the server put it — `binary_encoded_response`
    /// for `binary` and `arrow`, `json_encoded_response` for `json`, with
    /// `response_schema_str` describing the first of those — so a caller that
    /// reads Arrow or JSON itself does not pay for an Avro decode it would
    /// only undo.
    ///
    /// # Arguments
    ///
    /// * `columns` - The requested columns (which can include expressions). May use "*" for all columns.
    /// * `key_values` - The key values to use for the lookup, or none
    /// * `expression` - A filter expression
    /// * `encoding` - The encoding to ask the server to answer in
    ///
    /// # Returns
    ///
    /// The response as the server sent it.
    pub async fn get_columns_by_key_raw(
        &self,
        columns: Vec<String>,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
        encoding: RecordEncoding,
    ) -> Result<RawGetRecordsByColumnResponse, KineticaError> {
        self.get_columns_by_key_raw_with_offset(columns, key_values, expression, 0, encoding)
            .await
    }

    /// Retrieves specific columns undecoded, starting from an offset; see
    /// [`RecordRetriever::get_columns_by_key_raw`].
    pub async fn get_columns_by_key_raw_with_offset(
        &self,
        columns: Vec<String>,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
        offset: i64,
        encoding: RecordEncoding,
    ) -> Result<RawGetRecordsByColumnResponse, KineticaError> {
        let mut trip = self.kinetica.start_ring_trip();
        self.by_column(
            columns, key_values, expression, offset, encoding, Ok, &mut trip,
        )
        .await
    }

    /// The routing, recovery and retry the by-column retrievals share, with
    /// `finish` making of the server's response what the caller asked for.
    ///
    /// `finish` runs inside the attempt, so a response that cannot be decoded
    /// is recovered from like a worker that could not be reached: the shard
    /// mapping is refreshed, and the retrieval retried if it had moved. The
    /// retrieval's `trip` bounds the fail-overs made for it.
    #[allow(clippy::too_many_arguments)]
    async fn by_column<T>(
        &self,
        columns: Vec<String>,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
        offset: i64,
        encoding: RecordEncoding,
        finish: fn(RawGetRecordsByColumnResponse) -> Result<T, KineticaError>,
        trip: &mut RingTrip,
    ) -> Result<T, KineticaError> {
        // Take the routing state once; see the note in get_by_key_with_offset.
        let routing = self.routing.load_full();

        let (do_worker_lookup, composite_expression, _) =
            self.prepare_retrieval_params(&routing, key_values, expression, true, false)?;

        // Create the options for the key lookup; first include general options
        let mut retrieval_options = self.options.read().clone();

        // Add the retrieval expression to the options, if any
        if let Some(expr) = composite_expression.as_deref().filter(|e| !e.is_empty()) {
            retrieval_options.insert("expression".to_string(), expr.to_string());
        }

        let request = GetRecordsByColumnRequest {
            table_name: self.table_name.clone(),
            column_names: columns,
            offset,
            limit: END_OF_SET,
            encoding: encoding.as_str().to_string(),
            options: retrieval_options,
        };

        let retrieval_attempt_timestamp = now_millis();
        let curr_url = self.current_head_node_url();

        let result = self
            .try_by_column(
                &routing,
                do_worker_lookup,
                key_values,
                &request,
                composite_expression.as_deref(),
                finish,
            )
            .await;

        match result {
            Ok(records) => Ok(records),
            // Any permission related problem should get propagated
            Err(KineticaError::Unauthorized(msg)) => Err(KineticaError::Unauthorized(msg)),
            Err(e) => {
                let should_retry = self
                    .handle_retrieval_error(&e, &curr_url, trip, retrieval_attempt_timestamp)
                    .await?;

                if should_retry {
                    // Retried for the same page, on the same trip; see the
                    // matching note in get_by_key_with_offset. Keep the
                    // original failure if the retry also fails.
                    return Box::pin(self.by_column(
                        request.column_names,
                        key_values,
                        expression,
                        offset,
                        encoding,
                        finish,
                        trip,
                    ))
                    .await
                    .map_err(|retry_err| {
                        KineticaError::caused(
                            format!(
                                "{}; the retry after recovery also failed: {}",
                                e.message(),
                                retry_err.message()
                            ),
                            e,
                        )
                    });
                }

                Err(KineticaError::caused(e.message(), e))
            }
        }
    }

    /// One attempt at a by-column retrieval.
    async fn try_by_column<T>(
        &self,
        routing: &RetrieverRouting,
        do_worker_lookup: bool,
        key_values: &[ShardKeyValue<'_>],
        request: &GetRecordsByColumnRequest,
        composite_expression: Option<&str>,
        finish: fn(RawGetRecordsByColumnResponse) -> Result<T, KineticaError>,
    ) -> Result<T, KineticaError> {
        let expression_text = composite_expression.unwrap_or("null");
        let response = if !do_worker_lookup {
            debug!("Retrieving records from rank-0 with <{expression_text}>");
            self.kinetica.get_records_by_column_raw(request).await?
        } else {
            let url = self.select_worker_url(routing, key_values, composite_expression)?;
            debug!("Retrieving records from <{url}/bycolumn> with <{expression_text}>");
            let bycolumn_url = crate::gpudb::append_path_to_url(&url, "/bycolumn").to_string();
            self.kinetica
                .get_records_by_column_from_url(&bycolumn_url, request)
                .await?
        };

        // Check if shard re-balancing is under way at the server; if so, we
        // need to update the shard mapping
        if crate::gpudb::is_data_rerouted(&response.info) {
            self.update_worker_queues(true).await?;
        }

        finish(response)
    }

    // ==================== Helper Methods ====================

    /// Selects the worker to look up on: for a replicated table, the one this
    /// retriever chooses for `expression`, and otherwise the one owning the
    /// key's shard.
    fn select_worker_url(
        &self,
        routing: &RetrieverRouting,
        key_values: &[ShardKeyValue<'_>],
        expression: Option<&str>,
    ) -> Result<Url, KineticaError> {
        if self.table_replicated {
            // Each rank holds a replicated table in an order of its own, so the
            // pages of a lookup must all come from one rank, or they could
            // repeat or skip records. The rank is chosen by the expression,
            // not remembered from the last call, so another lookup or task in
            // between cannot move a lookup's later pages elsewhere.
            return Self::live_worker_url_for(routing, self.rank_salt, expression.unwrap_or(""));
        }

        // Not a replicated table; so calculate the shard to figure out which
        // worker rank contains the requested records
        let shard_key = self.shard_key_builder.build(key_values).map_err(|e| {
            KineticaError::caused(
                format!(
                    "Unable to calculate the shard value; please check data for unshardable values: {}",
                    e.message()
                ),
                e,
            )
        })?;

        // Routing by key requires the shard mapping. If the server could not
        // supply one, surface it.
        let Some(routing_table) = routing.routing_table.as_ref().filter(|t| !t.is_empty()) else {
            return Err(KineticaError::Api(format!(
                "No shard mapping is available for table '{}'; cannot route the lookup to a worker rank.",
                self.table_name
            )));
        };

        // A worker lookup on a sharded table has key values, which a table
        // without a key has been refused
        let shard_key = shard_key.expect("a keyed table has a shard key");
        // The index is signed: a rank of 0 in the mapping is -1
        Self::live_worker_url(routing, shard_key.route(routing_table) as isize)
    }

    /// Returns the URL of the live worker rank chosen for `expression` with
    /// `salt`, for lookups that are not routed by a shard key: the same rank
    /// for the same salt and expression while the live ranks stay the same.
    fn live_worker_url_for(
        routing: &RetrieverRouting,
        salt: u64,
        expression: &str,
    ) -> Result<Url, KineticaError> {
        if routing.live_worker_indices.is_empty() {
            return Err(KineticaError::Api(format!(
                "No live worker rank is available for record retrieval; all {} \
                 worker rank slot(s) are empty (removed ranks)",
                routing.worker_urls.len()
            )));
        }

        let idx = rank_choice(salt, expression, routing.live_worker_indices.len());
        Ok(routing.worker_urls[routing.live_worker_indices[idx]]
            .as_ref()
            .expect("live_worker_indices only names occupied slots")
            .clone())
    }

    /// Returns the URL of the worker rank at `worker_index`, as produced by
    /// the shard mapping. Fails for an index past either end of the worker
    /// list, and for the empty slot a removed rank leaves behind.
    fn live_worker_url(
        routing: &RetrieverRouting,
        worker_index: isize,
    ) -> Result<Url, KineticaError> {
        let count = routing.worker_urls.len();
        let slot = usize::try_from(worker_index)
            .ok()
            .and_then(|i| routing.worker_urls.get(i));
        match slot {
            Some(Some(url)) => Ok(url.clone()),
            Some(None) => Err(KineticaError::Api(format!(
                "Worker rank with index {worker_index} has been removed from the cluster; \
                 it cannot serve records (# worker ranks {count}); the shard mapping may \
                 need to be updated"
            ))),
            None => Err(KineticaError::Api(format!(
                "Sharded worker index is out of bound: {worker_index} (# worker ranks {count})"
            ))),
        }
    }
}

/// The records one lookup matches, read from the server a page at a time in a
/// single pass; made by [`RecordRetriever::lookup`].
///
/// On a replicated table every page is taken from one worker rank, drawn at
/// random with the first page: each rank holds the whole table in an order
/// of its own, so a page from another rank could repeat or skip records. If
/// the cluster or the shard mapping changes during the pass (the rank leaving
/// the cluster, a fail-over, a new shard mapping), the lookup fails rather
/// than go on from another rank. A lookup routed by key, or through the head
/// node, reads each page as [`RecordRetriever::get_by_key_with_offset`] does,
/// recovering as it does.
///
/// [`size`](Self::size) is the number of records the lookup matches, known
/// once its first page has been read; asking for it reads that page.
pub struct Lookup<'a, 'k, R = GenericRecord> {
    retriever: &'a RecordRetriever<R>,
    key_values: Vec<ShardKeyValue<'k>>,
    expression: Option<String>,
    page_size: i64,
    /// The routing the lookup's first page was read against, which a pinned
    /// lookup must still be reading from; `None` until that read
    routing: Option<Arc<RetrieverRouting>>,
    /// The rank every page comes from, for a lookup on a replicated table;
    /// drawn with the first page
    worker: Option<Url>,
    page: std::collections::VecDeque<R>,
    offset: i64,
    started: bool,
    more: bool,
    total: i64,
}

impl<R: RetrievedRecord> Lookup<'_, '_, R> {
    /// How many records the lookup matches in all; reads the first page if
    /// none has been read.
    ///
    /// # Errors
    ///
    /// Fails if the page cannot be read.
    pub async fn size(&mut self) -> Result<i64, KineticaError> {
        if !self.started {
            self.read_page().await?;
        }
        Ok(self.total)
    }

    /// The next record, reading the next page once the last is used up, or
    /// `None` after the last record.
    ///
    /// # Errors
    ///
    /// Fails if a page cannot be read, or if the lookup is on a replicated
    /// table and the cluster or shard mapping changed during it.
    pub async fn next(&mut self) -> Result<Option<R>, KineticaError> {
        if self.page.is_empty() && (!self.started || self.more) {
            self.read_page().await?;
        }
        Ok(self.page.pop_front())
    }

    async fn read_page(&mut self) -> Result<(), KineticaError> {
        if !self.started {
            // The pages of a replicated table must all come from one rank, as
            // each holds the table in its own order; drawn at random per
            // lookup, so lookups spread over the ranks. Drawn with the first
            // page rather than when the lookup is made, so a routing rebuild
            // before the first read does not fail a lookup that has read
            // nothing from anywhere yet.
            let routing = self.retriever.routing.load_full();
            let replicated_worker_lookup = routing.multi_head_enabled
                && !self.retriever.sorts()
                && self.retriever.table_replicated
                && (!self.key_values.is_empty()
                    || self.expression.as_deref().is_some_and(|e| !e.is_empty()));
            self.worker = if replicated_worker_lookup {
                Some(RecordRetriever::<R>::live_worker_url_for(
                    &routing,
                    rand::rng().random(),
                    "",
                )?)
            } else {
                None
            };
            self.routing = Some(routing);
        } else if let (Some(worker), Some(routing)) = (&self.worker, &self.routing) {
            // A rank drawn for this lookup is only right against the routing
            // it was drawn from
            if !Arc::ptr_eq(&self.retriever.routing.load_full(), routing) {
                return Err(KineticaError::Api(format!(
                    "The lookup cannot go on from rank <{worker}>: the cluster or shard mapping changed during it"
                )));
            }
        }
        // Each page is an operation of its own, with a ring trip of its own
        let mut trip = self.retriever.kinetica.start_ring_trip();
        let response = self
            .retriever
            .get_by_key_page(
                &self.key_values,
                self.expression.as_deref(),
                self.offset,
                self.page_size,
                self.worker.as_ref(),
                &mut trip,
            )
            .await?;
        let read = response.data.len() as i64;
        self.started = true;
        self.offset += read;
        self.total = response.total_number_of_records;
        self.more = read > 0 && (response.has_more_records || self.offset < self.total);
        debug!(
            "Lookup page of {read} record(s) at offset {}; has_more_records={}, total={}, from {}",
            self.offset - read,
            response.has_more_records,
            self.total,
            self.worker
                .as_ref()
                .map_or("the routing of each page".to_string(), Url::to_string)
        );
        self.page = response.data.into();
        Ok(())
    }
}

/// The index, below `count`, of the rank a replicated-table lookup with
/// `expression` goes to, for a retriever whose salt is `salt`.
fn rank_choice(salt: u64, expression: &str, count: usize) -> usize {
    use std::hash::{Hash, Hasher};
    // SipHash with fixed keys: the same input chooses the same rank
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    salt.hash(&mut hasher);
    expression.hash(&mut hasher);
    (hasher.finish() % count as u64) as usize
}

/// Types a by-column response by the dynamic schema it carries, which is what
/// [`RecordRetriever::get_columns_by_key`] returns.
fn decode_by_column(
    response: RawGetRecordsByColumnResponse,
) -> Result<GetRecordsByColumnResponse, KineticaError> {
    let data_type = Arc::new(Type::from_dynamic_schema(
        &response.response_schema_str,
        &response.binary_encoded_response,
    )?);
    let data = GenericRecord::transpose(
        &response.response_schema_str,
        &response.binary_encoded_response,
        &data_type,
    )?;
    Ok(GetRecordsByColumnResponse {
        table_name: response.table_name,
        data_type,
        data,
        total_number_of_records: response.total_number_of_records,
        has_more_records: response.has_more_records,
        info: response.info,
    })
}

/// The time now, in milliseconds since the epoch.
fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    // A replicated-table lookup's rank depends only on the retriever's salt
    // and the expression: one retriever keeps an expression on one rank, and
    // expressions, and retrievers, spread over the ranks.
    #[test]
    fn a_replicated_lookups_rank_follows_its_expression() {
        assert_eq!(rank_choice(7, "id > 0", 4), rank_choice(7, "id > 0", 4));
        let by_expression: std::collections::HashSet<usize> = (0..64)
            .map(|i| rank_choice(7, &format!("id > {i}"), 4))
            .collect();
        assert!(
            by_expression.len() > 1,
            "expressions spread over the ranks: {by_expression:?}"
        );
        let by_salt: std::collections::HashSet<usize> =
            (0..64).map(|salt| rank_choice(salt, "id > 0", 4)).collect();
        assert!(
            by_salt.len() > 1,
            "retrievers spread an expression over the ranks: {by_salt:?}"
        );
        assert!(
            (0..64).all(|i| rank_choice(i, "x", 3) < 3),
            "always a live rank"
        );
    }

    #[test]
    fn test_record_retriever_options() {
        let mut options = RecordRetrieverOptions::new();
        options
            .set_expression("id > 100")
            .set_fast_index_lookup(true);

        assert_eq!(
            options.options.get("expression"),
            Some(&"id > 100".to_string())
        );
        assert_eq!(
            options.options.get("fast_index_lookup"),
            Some(&"true".to_string())
        );
    }

    // The names are the server's, not Rust's: a renamed variant must not
    // quietly change what goes on the wire.
    #[test]
    fn an_encoding_is_named_as_the_server_knows_it() {
        assert_eq!(RecordEncoding::default().as_str(), "binary");
        assert_eq!(RecordEncoding::Json.as_str(), "json");
        assert_eq!(RecordEncoding::Arrow.as_str(), "arrow");
    }

    #[test]
    fn test_end_of_set_constant() {
        assert_eq!(END_OF_SET, -9999);
    }

    // ==================== Error classification ====================

    // An exit, a connection failure, or a request lost after it was sent in
    // full (`Http`) fails over: a look-up is safe to try on another cluster.
    #[test]
    fn exits_connection_and_http_failures_trigger_failover() {
        assert!(is_failover_trigger(&KineticaError::Exit(
            "Kinetica is exiting".into()
        )));
        assert!(is_failover_trigger(&KineticaError::Connection(
            "refused".into()
        )));
        assert!(is_failover_trigger(&KineticaError::Http(
            "Failed to read response".into()
        )));
    }

    // An ordinary server error such as a bad filter does not fail over.
    #[test]
    fn other_failures_do_not_trigger_failover() {
        for e in [
            KineticaError::Api("Invalid expression".into()),
            KineticaError::Config("No shard mapping".into()),
            KineticaError::Unauthorized("denied".into()),
            KineticaError::caused("wrapped", KineticaError::Connection("refused".into())),
        ] {
            assert!(!is_failover_trigger(&e), "{e:?} must not fail over");
        }
    }

    // The shard-mapping refresh swallows only a connection failure: an exit
    // and a submit failure are reported.
    #[test]
    fn only_a_connection_failure_is_swallowed_by_the_shard_refresh() {
        assert!(had_connection_failure(&KineticaError::Connection(
            "refused".into()
        )));
        for e in [
            KineticaError::Exit("Kinetica is exiting".into()),
            KineticaError::Http("Failed to read response".into()),
            KineticaError::Api("boom".into()),
        ] {
            assert!(!had_connection_failure(&e), "{e:?} must be reported");
        }
    }
}

/// Invariants of the lookup routing snapshot.
///
/// The destination of a lookup depends on the worker URLs, which of those slots
/// hold a live worker, and the shard mapping. These pin the rules that keep the
/// three from disagreeing — the reason they live in one immutable value rather
/// than behind four independent locks, which is what allowed a lookup to be
/// routed against a half-rebuilt state.
#[cfg(test)]
mod retriever_routing_tests {
    use super::*;

    fn url(port: u16) -> Url {
        Url::parse(&format!("http://127.0.0.1:{port}/get/records")).unwrap()
    }

    // ==================== Live-worker indices are derived ====================

    /// They hold indices *into* the URL list, so computing them from that list
    /// in the constructor makes a mismatched pair unconstructible rather than
    /// merely rejected.
    #[test]
    fn live_worker_indices_name_only_occupied_slots() {
        let routing =
            RetrieverRouting::new(true, vec![Some(url(9192)), None, Some(url(9194))], None);

        assert_eq!(routing.live_worker_indices, vec![0, 2]);
    }

    /// A removed rank keeps its slot, so the indices are rank-aligned rather
    /// than compacted — compacting would send every rank above the hole to the
    /// wrong host.
    #[test]
    fn a_removed_rank_keeps_its_slot_in_the_url_list() {
        let routing =
            RetrieverRouting::new(true, vec![Some(url(9192)), None, Some(url(9194))], None);

        assert_eq!(routing.worker_urls.len(), 3);
        assert!(routing.worker_urls[1].is_none());
    }

    #[test]
    fn an_all_holes_list_has_no_live_workers() {
        let routing = RetrieverRouting::new(true, vec![None, None], None);
        assert!(routing.live_worker_indices.is_empty());
    }

    #[test]
    fn no_urls_means_no_live_workers() {
        let routing = RetrieverRouting::new(false, Vec::new(), None);
        assert!(routing.live_worker_indices.is_empty());
        assert!(!routing.multi_head_enabled);
    }

    // ==================== Mapping-only changes ====================

    /// The mapping describes shards, not URLs, so it can be replaced on its own
    /// — and the derived indices must come out identical, not merely equal by
    /// luck.
    #[test]
    fn a_new_shard_mapping_leaves_the_urls_and_derived_indices_alone() {
        let before = RetrieverRouting::new(
            true,
            vec![Some(url(9192)), None, Some(url(9194))],
            Some(vec![1, 3]),
        );

        let after = before.with_routing_table(Some(vec![3, 1]));

        assert_eq!(after.routing_table, Some(vec![3, 1]));
        assert_eq!(after.worker_urls, before.worker_urls);
        assert_eq!(after.live_worker_indices, before.live_worker_indices);
        assert_eq!(after.multi_head_enabled, before.multi_head_enabled);
    }

    /// A rebuild that drops to head-node-only must take the mapping's
    /// applicability with it rather than leaving a stale one addressable.
    #[test]
    fn a_rebuild_can_turn_multi_head_off() {
        let before = RetrieverRouting::new(true, vec![Some(url(9192))], Some(vec![1]));
        let after = RetrieverRouting::new(false, Vec::new(), before.routing_table.clone());

        assert!(!after.multi_head_enabled);
        assert!(after.live_worker_indices.is_empty());
    }
}

/// Retrieving, and rebuilding, against stand-in servers.
#[cfg(test)]
mod server_tests {
    use super::*;
    use crate::generic_record::{Column, ColumnType, RecordValue};
    use crate::gpudb::fake_server::{self, address, cluster_properties, encode, FakeServer};
    use crate::{
        AdminShowShardsResponse, KineticaOptions, RawGetRecordsByColumnResponse,
        RawGetRecordsResponse, ShowTableResponse,
    };
    use parking_lot::Mutex;
    use std::sync::atomic::AtomicUsize;

    fn options() -> KineticaOptions {
        let mut options = KineticaOptions::default();
        options
            .set_server_connection_timeout(500)
            .set_max_retries(0);
        options
    }

    /// The table's type: keyed on `id`, with a nullable `name`.
    fn record_type() -> Arc<Type> {
        Arc::new(
            Type::new(
                "",
                vec![
                    Column::with_properties(
                        "id",
                        ColumnType::Integer,
                        vec!["primary_key".to_string()],
                    ),
                    Column::with_properties(
                        "name",
                        ColumnType::String,
                        vec!["nullable".to_string()],
                    ),
                ],
            )
            .unwrap(),
        )
    }

    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct Row {
        id: i32,
        name: Option<String>,
    }

    fn records_response(rows: &[Row], info: &[(&str, &str)]) -> Vec<u8> {
        let schema: serde_avro_fast::Schema = record_type().schema_string().parse().unwrap();
        let response = RawGetRecordsResponse {
            table_name: "t".to_string(),
            type_name: "t_type".to_string(),
            type_schema: record_type().schema_string().to_string(),
            records_binary: rows
                .iter()
                .map(|r| ByteBuf::from(encode(&schema, r)))
                .collect(),
            records_json: Vec::new(),
            total_number_of_records: rows.len() as i64,
            has_more_records: false,
            info: info
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        encode(&crate::generated::GET_RECORDS_RESPONSE_SCHEMA, &response)
    }

    fn shards_response(version: i64) -> Vec<u8> {
        let response = AdminShowShardsResponse {
            version,
            rank: vec![1; 16],
            tom: Vec::new(),
            info: HashMap::new(),
        };
        encode(
            &crate::generated::ADMIN_SHOW_SHARDS_RESPONSE_SCHEMA,
            &response,
        )
    }

    fn table_response(descriptions: &[&str]) -> Vec<u8> {
        let response = ShowTableResponse {
            table_name: "t".to_string(),
            table_names: vec!["t".to_string()],
            table_descriptions: vec![descriptions.iter().map(|d| d.to_string()).collect()],
            ..Default::default()
        };
        encode(&crate::generated::SHOW_TABLE_RESPONSE_SCHEMA, &response)
    }

    /// The bodies of the `/get/records` requests a server received.
    type Requests = Arc<Mutex<Vec<GetRecordsRequest>>>;

    /// Serves the table from `head`: `/show/table` with `descriptions`,
    /// `/admin/show/shards` with every shard on rank 1 (failing after the
    /// first answer if `shards_fail_later`), and `/get/records` with `rows`.
    fn serve_table(
        head: &FakeServer,
        descriptions: &'static [&'static str],
        shards_fail_later: bool,
    ) -> Requests {
        let requests: Requests = Arc::default();
        let received = requests.clone();
        let shard_answers = Arc::new(AtomicUsize::new(0));
        *head.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
            if path.ends_with("/show/table") {
                Some(Ok(table_response(descriptions)))
            } else if path.ends_with("/admin/show/shards") {
                if shards_fail_later && shard_answers.fetch_add(1, Ordering::SeqCst) > 0 {
                    Some(Err("shards unavailable".to_string()))
                } else {
                    Some(Ok(shards_response(1)))
                }
            } else if path.ends_with("/get/records") {
                received.lock().push(
                    serde_avro_fast::from_datum_slice(
                        body,
                        &crate::generated::GET_RECORDS_REQUEST_SCHEMA,
                    )
                    .unwrap(),
                );
                Some(Ok(records_response(&[Row { id: 1, name: None }], &[])))
            } else {
                None
            }
        }));
        requests
    }

    /// Serves `/get/records` from a worker with `rows` and `info`.
    fn serve_records(
        worker: &FakeServer,
        rows: Vec<(i32, Option<&'static str>)>,
        info: &'static [(&'static str, &'static str)],
    ) -> Requests {
        let requests: Requests = Arc::default();
        let received = requests.clone();
        *worker.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
            if !path.ends_with("/get/records") {
                return None;
            }
            received.lock().push(
                serde_avro_fast::from_datum_slice(
                    body,
                    &crate::generated::GET_RECORDS_REQUEST_SCHEMA,
                )
                .unwrap(),
            );
            let rows: Vec<Row> = rows
                .iter()
                .map(|(id, name)| Row {
                    id: *id,
                    name: name.map(str::to_string),
                })
                .collect();
            Some(Ok(records_response(&rows, info)))
        }));
        requests
    }

    async fn connect(head: &FakeServer, workers: &[&FakeServer]) -> Arc<Kinetica> {
        let workers: Vec<String> = workers.iter().map(|w| address(w)).collect();
        let workers: Vec<&str> = workers.iter().map(String::as_str).collect();
        *head.behavior.properties.lock() = cluster_properties(&address(head), &workers);
        Arc::new(
            Kinetica::new(vec![head.url.to_string()], options())
                .await
                .expect("client"),
        )
    }

    // A retriever built without a worker list waits for the connection's
    // capability check of the cluster, so it starts on checked addresses.
    #[tokio::test]
    async fn a_retriever_built_without_a_list_waits_for_the_clusters_check() {
        let head = fake_server::start("127.0.0.29").await;
        let worker = fake_server::start("127.0.0.30").await;
        serve_table(&head, &[], false);
        let k = connect(&head, &[&worker]).await;
        assert!(
            k.cluster_info().unwrap().is_probe_owed(),
            "the arrival owes a check"
        );
        let reads = head.behavior.count("/show/system/properties");

        let retriever = RecordRetriever::new(k.clone(), "t", record_type())
            .await
            .expect("retriever");
        assert!(
            !k.cluster_info().unwrap().is_probe_owed(),
            "the check ran first"
        );
        assert_eq!(
            head.behavior.count("/show/system/properties"),
            reads + 1,
            "once"
        );
        assert!(
            retriever.is_doing_worker_lookup(),
            "built on the checked worker"
        );
    }

    // A lookup the server refuses fails with the server's message, with no
    // kind of error before it.
    #[tokio::test]
    async fn a_refused_lookup_fails_with_the_servers_message() {
        let head = fake_server::start("127.0.0.63").await;
        let worker = fake_server::start("127.0.0.64").await;
        serve_table(&head, &[], false);
        *worker.behavior.handler.lock() = Some(Arc::new(|path: &str, _: &[u8]| {
            path.ends_with("/get/records")
                .then(|| Err("Table t is locked".to_string()))
        }));
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let err = retriever
            .get_by_key(&[ShardKeyValue::Int(7)], None)
            .await
            .unwrap_err();
        assert_eq!(err.message(), "Table t is locked");
        assert_eq!(err.to_string(), "Table t is locked");
    }

    // A lookup with key values: a filter of the key, with a fast
    // index lookup, sent to the worker owning the key's shard, and the
    // records decoded by the retriever's type.
    // A lookup retried after a failure that changed the shard mapping asks for
    // the same page again, not the first one.
    #[tokio::test]
    async fn a_retried_lookup_keeps_its_offset() {
        let head = fake_server::start("127.0.0.66").await;
        let worker = fake_server::start("127.0.0.67").await;
        // The mapping is version 1 until the worker fails, and 2 after
        let changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mapping = changed.clone();
        *head.behavior.handler.lock() = Some(Arc::new(move |path: &str, _: &[u8]| {
            if path.ends_with("/show/table") {
                Some(Ok(table_response(&[])))
            } else if path.ends_with("/admin/show/shards") {
                Some(Ok(shards_response(if mapping.load(Ordering::SeqCst) {
                    2
                } else {
                    1
                })))
            } else {
                None
            }
        }));
        let requests: Requests = Arc::default();
        let received = requests.clone();
        *worker.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
            if !path.ends_with("/get/records") {
                return None;
            }
            received.lock().push(
                serde_avro_fast::from_datum_slice(
                    body,
                    &crate::generated::GET_RECORDS_REQUEST_SCHEMA,
                )
                .unwrap(),
            );
            if !changed.swap(true, Ordering::SeqCst) {
                return Some(Err("Shard is being moved".to_string()));
            }
            Some(Ok(records_response(&[Row { id: 7, name: None }], &[])))
        }));
        let k = connect(&head, &[&worker]).await;

        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");
        retriever
            .get_by_key_with_offset(&[ShardKeyValue::Int(7)], None, 20)
            .await
            .expect("answered on the retry");

        let offsets: Vec<i64> = requests.lock().iter().map(|r| r.offset).collect();
        assert_eq!(offsets, [20, 20], "the retry asks for the same page");
    }

    #[tokio::test]
    async fn a_key_lookup_goes_to_the_worker_owning_the_key_and_is_decoded() {
        let head = fake_server::start("127.0.0.51").await;
        let worker = fake_server::start("127.0.0.52").await;
        let head_requests = serve_table(&head, &[], false);
        let worker_requests =
            serve_records(&worker, vec![(7, Some("seven"))], &[("note", "dropped")]);
        let k = connect(&head, &[&worker]).await;

        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");
        let result = retriever
            .get_by_key(&[ShardKeyValue::Int(7)], None)
            .await
            .expect("records");

        assert_eq!(result.table_name, "t");
        assert_eq!(result.type_name, "t_type");
        assert_eq!(result.total_number_of_records, 1);
        assert_eq!(result.data.len(), 1);
        assert_eq!(result.data[0].get(0), Some(&RecordValue::Int(7)));
        assert_eq!(
            result.data[0].get(1),
            Some(&RecordValue::String("seven".to_string()))
        );
        assert!(
            result.info.is_empty(),
            "the retriever leaves the info empty"
        );

        assert!(head_requests.lock().is_empty());
        let sent = worker_requests.lock();
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0].options.get("expression").map(String::as_str),
            Some("id = 7")
        );
        assert_eq!(
            sent[0].options.get("fast_index_lookup").map(String::as_str),
            Some("true")
        );
        assert_eq!((sent[0].offset, sent[0].limit), (0, END_OF_SET));
    }

    #[tokio::test]
    async fn a_typed_retriever_decodes_into_its_type() {
        let head = fake_server::start("127.0.0.53").await;
        let worker = fake_server::start("127.0.0.54").await;
        serve_table(&head, &[], false);
        serve_records(&worker, vec![(7, None), (8, Some("eight"))], &[]);
        let k = connect(&head, &[&worker]).await;

        let retriever = RecordRetriever::<Row>::new_typed(k, "t", record_type(), None, None)
            .await
            .expect("retriever");
        let rows = retriever
            .get_by_key(&[ShardKeyValue::Int(7)], Some("name is null"))
            .await
            .expect("records")
            .data;

        assert_eq!(
            rows,
            [
                Row { id: 7, name: None },
                Row {
                    id: 8,
                    name: Some("eight".to_string())
                }
            ]
        );
    }

    #[tokio::test]
    async fn a_key_of_the_wrong_type_fails_before_anything_is_sent() {
        let head = fake_server::start("127.0.0.55").await;
        let worker = fake_server::start("127.0.0.56").await;
        serve_table(&head, &[], false);
        let worker_requests = serve_records(&worker, Vec::new(), &[]);
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let err = retriever
            .get_by_key(&[ShardKeyValue::Long(7)], None)
            .await
            .unwrap_err();

        assert_eq!(
            err.to_string(),
            "Configuration error: Key value must be i32; found i64"
        );
        assert!(worker_requests.lock().is_empty());
    }

    // The refresh after the server reports rerouted data is part of the
    // attempt, so its failure goes through the recovery and is reported, even
    // though the records arrived.
    #[tokio::test]
    async fn a_failed_refresh_after_rerouted_data_fails_the_retrieval() {
        let head = fake_server::start("127.0.0.57").await;
        let worker = fake_server::start("127.0.0.58").await;
        serve_table(&head, &[], true);
        serve_records(&worker, vec![(7, None)], &[("data_rerouted", "true")]);
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let err = retriever
            .get_by_key(&[ShardKeyValue::Int(7)], None)
            .await
            .unwrap_err();

        assert!(err.to_string().contains("shards unavailable"), "got {err}");
    }

    // A retriever built while the cluster's worker was silent is on the head
    // node for want of ranks, not by choice: the rank update after a probe
    // that finds the worker answering rebuilds its worker URLs.
    #[tokio::test]
    async fn a_retriever_on_the_head_node_for_want_of_ranks_returns_to_them() {
        let head = fake_server::start("127.0.0.159").await;
        let worker = fake_server::start("127.0.0.168").await;
        serve_table(&head, &[], false);
        *worker.behavior.status.lock() = Some(HashMap::from([(
            "system".to_string(),
            r#"{"status":"stopped"}"#.to_string(),
        )]));
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k.clone(), "t", record_type())
            .await
            .expect("retriever");
        assert!(
            !retriever.routing.load().multi_head_enabled,
            "the worker was silent, so the head node serves"
        );

        *worker.behavior.status.lock() = None;
        assert!(
            k.probe_current_cluster_multi_head().await,
            "the worker answers"
        );
        retriever
            .update_worker_queues(true)
            .await
            .expect("the rank update");

        assert!(
            retriever.routing.load().multi_head_enabled,
            "the retriever followed the ranks back"
        );
    }

    // A worker list the caller supplied is honored as given on the cluster it
    // was supplied for, whatever the connection's own check finds there, and
    // adopted from the connection once the connection has moved to another
    // cluster.
    #[tokio::test]
    async fn a_supplied_worker_list_is_kept_until_the_connection_moves() {
        let a = fake_server::start("127.0.0.178").await;
        let a_worker = fake_server::start("127.0.0.179").await;
        let b = fake_server::start("127.0.0.180").await;
        let b_worker = fake_server::start("127.0.0.190").await;
        let supplied = fake_server::start("127.0.0.192").await;
        for (head, worker) in [(&a, &a_worker), (&b, &b_worker)] {
            serve_table(head, &[], false);
            let worker_address = address(worker);
            *head.behavior.properties.lock() =
                cluster_properties(&address(head), &[&worker_address]);
        }
        let k = Arc::new(
            Kinetica::new(vec![a.url.to_string(), b.url.to_string()], options())
                .await
                .expect("client"),
        );
        let retriever = RecordRetriever::<GenericRecord>::with_workers(
            k.clone(),
            "t",
            record_type(),
            Some(WorkerList::with_urls(vec![Some(supplied.url.clone())])),
        )
        .await
        .expect("retriever");
        let only_worker = |retriever: &RecordRetriever<GenericRecord>| -> String {
            let routing = retriever.routing.load();
            let live: Vec<&Url> = routing.worker_urls.iter().flatten().collect();
            assert_eq!(live.len(), 1, "one worker: {:?}", routing.worker_urls);
            live[0].to_string()
        };
        assert!(only_worker(&retriever).starts_with(supplied.url.as_str()));

        // The connection's own check of A finds A's worker; the supplied list
        // is kept all the same
        assert!(k.probe_current_cluster_multi_head().await);
        retriever
            .update_worker_queues(true)
            .await
            .expect("the rank update");
        assert!(
            only_worker(&retriever).starts_with(supplied.url.as_str()),
            "kept on its own cluster"
        );

        // Once the connection has moved to B, B's list is adopted
        k.switch_url(&a.url, k.num_cluster_switches())
            .await
            .expect("B is usable");
        retriever
            .update_worker_queues(true)
            .await
            .expect("the rank update");
        assert!(
            only_worker(&retriever).starts_with(b_worker.url.as_str()),
            "adopted from the connection on B: {}",
            only_worker(&retriever)
        );
    }

    // A lookup tries each cluster at most once: after a fail-over its retry
    // goes to the cluster failed over to, and once every cluster has been
    // tried it fails with the causes met on each, the first first.
    #[tokio::test]
    async fn a_lookup_is_sent_to_each_cluster_at_most_once() {
        let a = fake_server::start("127.0.0.110").await;
        let a_worker = fake_server::start("127.0.0.112").await;
        let b = fake_server::start("127.0.0.113").await;
        let b_worker = fake_server::start("127.0.0.114").await;
        for (head, worker) in [(&a, &a_worker), (&b, &b_worker)] {
            serve_table(head, &[], false);
            let worker_address = address(worker);
            *head.behavior.properties.lock() =
                cluster_properties(&address(head), &[&worker_address]);
            *worker.behavior.json_handler.lock() = Some(Arc::new(|path: &str, _: &[u8]| {
                (path == "/get/records")
                    .then(|| ("500 Internal Server Error".to_string(), "{}".to_string()))
            }));
        }
        let k = Arc::new(
            Kinetica::new(vec![a.url.to_string(), b.url.to_string()], options())
                .await
                .expect("client"),
        );
        assert_eq!(k.ha_ring_size(), 2);
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let err = retriever
            .get_by_key(&[ShardKeyValue::Int(7)], None)
            .await
            .unwrap_err();

        assert_eq!(
            a_worker.behavior.count("/get/records"),
            1,
            "refused once at A's worker"
        );
        assert_eq!(
            b_worker.behavior.count("/get/records"),
            1,
            "then once at B's, and not again at A's"
        );
        let message = err.to_string();
        assert!(
            message.contains("Every cluster in the ring has been tried"),
            "{message}"
        );
        let at_a = message.find(a.url.as_str()).expect("A's cause");
        let at_b = message.find(b.url.as_str()).expect("B's cause");
        assert!(at_a < at_b, "A's cause first: {message}");
    }

    /// A replicated table is read from any live worker when an expression is
    /// given, from the same one for a later page, and from the head node
    /// without one.
    #[tokio::test]
    async fn a_replicated_table_reads_from_one_worker_per_query() {
        let head = fake_server::start("127.0.0.59").await;
        let first = fake_server::start("127.0.0.60").await;
        let second = fake_server::start("127.0.0.61").await;
        let head_requests = serve_table(&head, &["REPLICATED"], false);
        let first_requests = serve_records(&first, vec![(1, None)], &[]);
        let second_requests = serve_records(&second, vec![(1, None)], &[]);
        let k = connect(&head, &[&first, &second]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        retriever
            .get_by_key(&[], Some("id > 0"))
            .await
            .expect("first page");
        retriever
            .get_by_key_with_offset(&[], Some("id > 0"), 1)
            .await
            .expect("second page");
        let (first_count, second_count) =
            (first_requests.lock().len(), second_requests.lock().len());
        assert!(
            matches!((first_count, second_count), (2, 0) | (0, 2)),
            "{first_count} and {second_count}"
        );
        {
            let sent = if first_count == 2 {
                first_requests.lock()
            } else {
                second_requests.lock()
            };
            assert_eq!(
                sent[0].options.get("fast_index_lookup"),
                None,
                "no key, no fast index lookup"
            );
        }

        retriever.get_by_key(&[], None).await.expect("all records");
        assert_eq!(head_requests.lock().len(), 1);
    }

    /// The pages of a lookup on a replicated table all come from one worker,
    /// even when other lookups run between them: each rank holds the table
    /// in its own order, so a page from another could repeat or skip records.
    #[tokio::test]
    async fn a_replicated_lookups_pages_stay_on_one_worker_around_other_lookups() {
        let head = fake_server::start("127.0.0.68").await;
        let first = fake_server::start("127.0.0.69").await;
        let second = fake_server::start("127.0.0.70").await;
        serve_table(&head, &["REPLICATED"], false);
        let first_requests = serve_records(&first, vec![(1, None)], &[]);
        let second_requests = serve_records(&second, vec![(1, None)], &[]);
        let k = connect(&head, &[&first, &second]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        for (page, other) in (0..8).map(|i| (i as i64, format!("id > {}", 100 + i))) {
            retriever
                .get_by_key_with_offset(&[], Some("id > 0"), page)
                .await
                .expect("a page of the lookup");
            retriever
                .get_by_key(&[], Some(&other))
                .await
                .expect("another lookup in between");
        }

        let on = |requests: &Requests| {
            requests
                .lock()
                .iter()
                .filter(|r| r.options.get("expression").map(String::as_str) == Some("id > 0"))
                .count()
        };
        let (on_first, on_second) = (on(&first_requests), on(&second_requests));
        assert!(
            matches!((on_first, on_second), (8, 0) | (0, 8)),
            "{on_first} and {on_second}"
        );
    }

    /// A `/get/records` answer holding `rows` out of `total`.
    fn page_response(rows: &[Row], total: i64, has_more: bool) -> Vec<u8> {
        let schema: serde_avro_fast::Schema = record_type().schema_string().parse().unwrap();
        let response = RawGetRecordsResponse {
            table_name: "t".to_string(),
            type_name: "t_type".to_string(),
            type_schema: record_type().schema_string().to_string(),
            records_binary: rows
                .iter()
                .map(|r| ByteBuf::from(encode(&schema, r)))
                .collect(),
            records_json: Vec::new(),
            total_number_of_records: total,
            has_more_records: has_more,
            info: HashMap::new(),
        };
        encode(&crate::generated::GET_RECORDS_RESPONSE_SCHEMA, &response)
    }

    /// Serves `/get/records` from `server` out of `count` rows, honoring each
    /// request's offset and limit; records the requests.
    fn serve_pages(server: &FakeServer, count: i64) -> Requests {
        let requests: Requests = Arc::default();
        let received = requests.clone();
        let previous = server.behavior.handler.lock().clone();
        *server.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
            if !path.ends_with("/get/records") {
                return previous.as_ref().and_then(|handle| handle(path, body));
            }
            let request: GetRecordsRequest = serde_avro_fast::from_datum_slice(
                body,
                &crate::generated::GET_RECORDS_REQUEST_SCHEMA,
            )
            .unwrap();
            let end = if request.limit > 0 {
                (request.offset + request.limit).min(count)
            } else {
                count
            };
            let rows: Vec<Row> = (request.offset..end)
                .map(|id| Row {
                    id: id as i32,
                    name: None,
                })
                .collect();
            received.lock().push(request);
            Some(Ok(page_response(&rows, count, end < count)))
        }));
        requests
    }

    // A lookup that asks the server to sort its records goes to the head
    // node whatever the table: a worker rank does not sort. Neither the key's
    // rank nor a pinned rank applies to it.
    #[tokio::test]
    async fn a_sorted_lookup_goes_to_the_head_node() {
        // A keyed lookup on a sharded table
        let head = fake_server::start("127.0.0.38").await;
        let worker = fake_server::start("127.0.0.39").await;
        let head_requests = serve_table(&head, &[], false);
        let worker_requests = serve_records(&worker, vec![(7, Some("seven"))], &[]);
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");
        retriever.set_options(HashMap::from([("sort_by".to_string(), "name".to_string())]));
        retriever
            .get_by_key(&[ShardKeyValue::Int(7)], None)
            .await
            .expect("records");
        assert!(worker_requests.lock().is_empty(), "not the key's rank");
        {
            let sent = head_requests.lock();
            assert_eq!(sent.len(), 1, "the head node");
            assert_eq!(
                sent[0].options.get("sort_by").map(String::as_str),
                Some("name")
            );
            assert_eq!(
                sent[0].options.get("expression").map(String::as_str),
                Some("id = 7")
            );
        }

        // An expression lookup on a replicated table, read a page at a time
        let head = fake_server::start("127.0.0.40").await;
        let worker = fake_server::start("127.0.0.44").await;
        let head_requests = serve_table(&head, &["REPLICATED"], false);
        let worker_requests = serve_pages(&worker, 6);
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");
        retriever.set_options(HashMap::from([("sort_by".to_string(), "name".to_string())]));
        let mut lookup = retriever.lookup(&[], Some("id >= 0"), 2).expect("lookup");
        lookup.next().await.expect("the first page");
        assert!(worker_requests.lock().is_empty(), "no pinned rank");
        assert_eq!(head_requests.lock().len(), 1, "the head node");

        // A sort set partway through a lookup does not move its pages to the
        // head node: the pinned rank keeps them, and refuses the sort itself
        retriever.set_options(HashMap::new());
        let mut lookup = retriever.lookup(&[], Some("id >= 0"), 2).expect("lookup");
        lookup.next().await.expect("the first page");
        assert_eq!(worker_requests.lock().len(), 1, "pinned to the worker");
        retriever.set_options(HashMap::from([("sort_by".to_string(), "name".to_string())]));
        for _ in 0..2 {
            lookup.next().await.expect("the next page");
        }
        assert_eq!(
            worker_requests.lock().len(),
            2,
            "the next page stays on the pinned rank"
        );
        assert_eq!(head_requests.lock().len(), 1, "not the head node");
    }

    // A read by column with neither key values nor an expression goes to the
    // head node whatever the table, as a read of records does; one with an
    // expression on a replicated table goes to a worker rank, unless it asks
    // for an order.
    #[tokio::test]
    async fn a_column_read_without_keys_or_expression_goes_to_the_head_node() {
        let head = fake_server::start("127.0.0.45").await;
        let worker = fake_server::start("127.0.0.46").await;
        serve_table(&head, &["REPLICATED"], false);
        let columns = || {
            Arc::new(|path: &str, _: &[u8]| {
                path.ends_with("/get/records/bycolumn").then(|| {
                    Ok(encode(
                        &crate::generated::GET_RECORDS_BY_COLUMN_RESPONSE_SCHEMA,
                        &RawGetRecordsByColumnResponse {
                            table_name: "t".to_string(),
                            response_schema_str: String::new(),
                            binary_encoded_response: ByteBuf::new(),
                            json_encoded_response: "{}".to_string(),
                            total_number_of_records: 0,
                            has_more_records: false,
                            info: HashMap::new(),
                        },
                    ))
                })
            })
        };
        let previous = head.behavior.handler.lock().clone().unwrap();
        let head_columns = columns();
        *head.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
            head_columns(path, body).or_else(|| previous(path, body))
        }));
        *worker.behavior.handler.lock() = Some(columns());
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");
        let reads = |server: &FakeServer| server.behavior.count("/get/records/bycolumn");

        retriever
            .get_columns_by_key_raw(vec!["id".to_string()], &[], None, RecordEncoding::Json)
            .await
            .expect("columns");
        assert_eq!((reads(&head), reads(&worker)), (1, 0), "the head node");

        retriever
            .get_columns_by_key_raw(
                vec!["id".to_string()],
                &[],
                Some("id > 2"),
                RecordEncoding::Json,
            )
            .await
            .expect("columns");
        assert_eq!((reads(&head), reads(&worker)), (1, 1), "a worker rank");

        retriever.set_options(HashMap::from([("order_by".to_string(), "id".to_string())]));
        retriever
            .get_columns_by_key_raw(
                vec!["id".to_string()],
                &[],
                Some("id > 2"),
                RecordEncoding::Json,
            )
            .await
            .expect("columns");
        assert_eq!(
            (reads(&head), reads(&worker)),
            (2, 1),
            "ordered: the head node"
        );
    }

    // A lookup reads its records a page at a time, of the size asked for,
    // and knows how many there are from its first page.
    #[tokio::test]
    async fn a_lookup_reads_its_records_a_page_at_a_time() {
        let head = fake_server::start("127.0.0.73").await;
        let worker = fake_server::start("127.0.0.74").await;
        serve_table(&head, &[], false);
        let requests = serve_pages(&head, 25);
        let k = connect(&head, &[&worker]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let mut lookup = retriever.lookup(&[], Some("id >= 0"), 10).expect("lookup");
        assert_eq!(lookup.size().await.expect("size"), 25);
        let mut ids = Vec::new();
        while let Some(record) = lookup.next().await.expect("record") {
            match record.get(0) {
                Some(RecordValue::Int(id)) => ids.push(*id),
                other => panic!("an id, not {other:?}"),
            }
        }
        assert_eq!(ids, (0..25).collect::<Vec<_>>());
        assert!(lookup.next().await.expect("after the end").is_none());
        let pages: Vec<(i64, i64)> = requests
            .lock()
            .iter()
            .map(|r| (r.offset, r.limit))
            .collect();
        assert_eq!(
            pages,
            [(0, 10), (10, 10), (20, 10)],
            "the first page read once, for the size and the records"
        );
    }

    // On a replicated table every page of a lookup comes from one worker,
    // whatever other lookups do between its pages.
    #[tokio::test]
    async fn a_replicated_tables_lookup_reads_every_page_from_one_worker() {
        let head = fake_server::start("127.0.0.75").await;
        let first = fake_server::start("127.0.0.76").await;
        let second = fake_server::start("127.0.0.77").await;
        serve_table(&head, &["REPLICATED"], false);
        let (first_requests, second_requests) = (serve_pages(&first, 6), serve_pages(&second, 6));
        let k = connect(&head, &[&first, &second]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let mut lookup = retriever.lookup(&[], Some("id >= 0"), 2).expect("lookup");
        let mut read = 0;
        while lookup.next().await.expect("record").is_some() {
            read += 1;
            retriever
                .get_by_key(&[], Some(&format!("id > {read}")))
                .await
                .expect("another lookup");
        }
        assert_eq!(read, 6);
        let of_lookup = |requests: &Requests| -> Vec<i64> {
            requests
                .lock()
                .iter()
                .filter(|r| r.limit == 2)
                .map(|r| r.offset)
                .collect()
        };
        let (on_first, on_second) = (of_lookup(&first_requests), of_lookup(&second_requests));
        assert!(
            (on_first == [0, 2, 4] && on_second.is_empty())
                || (on_second == [0, 2, 4] && on_first.is_empty()),
            "{on_first:?} and {on_second:?}"
        );
    }

    // A replicated table's lookup fails rather than go on from another rank
    // once the shard mapping changes during it.
    #[tokio::test]
    async fn a_replicated_tables_lookup_fails_when_the_mapping_changes_during_it() {
        let head = fake_server::start("127.0.0.78").await;
        let first = fake_server::start("127.0.0.79").await;
        let second = fake_server::start("127.0.0.72").await;
        // The mapping is version 1 until another lookup fails, and 2 after
        let changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mapping = changed.clone();
        *head.behavior.handler.lock() = Some(Arc::new(move |path: &str, _: &[u8]| {
            if path.ends_with("/show/table") {
                Some(Ok(table_response(&["REPLICATED"])))
            } else if path.ends_with("/admin/show/shards") {
                Some(Ok(shards_response(if mapping.load(Ordering::SeqCst) {
                    2
                } else {
                    1
                })))
            } else {
                None
            }
        }));
        for worker in [&first, &second] {
            let changed = changed.clone();
            *worker.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
                if !path.ends_with("/get/records") {
                    return None;
                }
                let request: GetRecordsRequest = serde_avro_fast::from_datum_slice(
                    body,
                    &crate::generated::GET_RECORDS_REQUEST_SCHEMA,
                )
                .unwrap();
                if request.options.get("expression").map(String::as_str) == Some("id > 100")
                    && !changed.swap(true, Ordering::SeqCst)
                {
                    return Some(Err("Shard is being moved".to_string()));
                }
                let rows: Vec<Row> = (request.offset..(request.offset + 1).min(3))
                    .map(|id| Row {
                        id: id as i32,
                        name: None,
                    })
                    .collect();
                Some(Ok(page_response(&rows, 3, request.offset + 1 < 3)))
            }));
        }
        let k = connect(&head, &[&first, &second]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let mut lookup = retriever.lookup(&[], Some("id >= 0"), 1).expect("lookup");
        assert!(lookup.next().await.expect("the first page").is_some());
        retriever
            .get_by_key(&[], Some("id > 100"))
            .await
            .expect("recovered by the new mapping");
        let err = lookup.next().await.expect_err("the mapping changed");
        assert!(err.to_string().contains("cannot go on from rank"), "{err}");
    }

    // A lookup draws its rank with its first page, so a mapping change
    // between making the lookup and reading it does not fail it.
    #[tokio::test]
    async fn a_replicated_tables_lookup_draws_its_rank_with_its_first_page() {
        let head = fake_server::start("127.0.0.35").await;
        let first = fake_server::start("127.0.0.36").await;
        let second = fake_server::start("127.0.0.37").await;
        // The mapping is version 1 until another lookup fails, and 2 after
        let changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mapping = changed.clone();
        *head.behavior.handler.lock() = Some(Arc::new(move |path: &str, _: &[u8]| {
            if path.ends_with("/show/table") {
                Some(Ok(table_response(&["REPLICATED"])))
            } else if path.ends_with("/admin/show/shards") {
                Some(Ok(shards_response(if mapping.load(Ordering::SeqCst) {
                    2
                } else {
                    1
                })))
            } else {
                None
            }
        }));
        for worker in [&first, &second] {
            let changed = changed.clone();
            *worker.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
                if !path.ends_with("/get/records") {
                    return None;
                }
                let request: GetRecordsRequest = serde_avro_fast::from_datum_slice(
                    body,
                    &crate::generated::GET_RECORDS_REQUEST_SCHEMA,
                )
                .unwrap();
                if request.options.get("expression").map(String::as_str) == Some("id > 100")
                    && !changed.swap(true, Ordering::SeqCst)
                {
                    return Some(Err("Shard is being moved".to_string()));
                }
                let rows: Vec<Row> = (request.offset..(request.offset + 1).min(3))
                    .map(|id| Row {
                        id: id as i32,
                        name: None,
                    })
                    .collect();
                Some(Ok(page_response(&rows, 3, request.offset + 1 < 3)))
            }));
        }
        let k = connect(&head, &[&first, &second]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let mut lookup = retriever.lookup(&[], Some("id >= 0"), 1).expect("lookup");
        retriever
            .get_by_key(&[], Some("id > 100"))
            .await
            .expect("recovered by the new mapping");
        let mut read = 0;
        while lookup
            .next()
            .await
            .expect("a page from the rank drawn at the first read")
            .is_some()
        {
            read += 1;
        }
        assert_eq!(read, 3, "every page, from one rank");
    }

    // A column retrieval types the response by its own schema and passes its
    // info on.
    #[tokio::test]
    async fn a_column_retrieval_is_typed_by_the_response() {
        let head = fake_server::start("127.0.0.62").await;
        serve_table(&head, &[], false);
        let k = connect(&head, &[]).await;
        let schema = r#"{"type":"record","name":"generic_response","fields":[
            {"name":"column_1","type":{"type":"array","items":"int"}},
            {"name":"column_headers","type":{"type":"array","items":"string"}},
            {"name":"column_datatypes","type":{"type":"array","items":"string"}}]}"#;
        #[derive(serde::Serialize)]
        struct Columns {
            column_1: Vec<i32>,
            column_headers: Vec<String>,
            column_datatypes: Vec<String>,
        }
        let data = encode(
            &schema.parse().unwrap(),
            &Columns {
                column_1: vec![3, 4],
                column_headers: vec!["id".into()],
                column_datatypes: vec!["int".into()],
            },
        );
        let previous = head.behavior.handler.lock().clone().unwrap();
        *head.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
            if !path.ends_with("/get/records/bycolumn") {
                return previous(path, body);
            }
            let request: GetRecordsByColumnRequest = serde_avro_fast::from_datum_slice(
                body,
                &crate::generated::GET_RECORDS_BY_COLUMN_REQUEST_SCHEMA,
            )
            .unwrap();
            assert_eq!(request.column_names, ["id"]);
            assert_eq!(
                request.encoding, "binary",
                "the retrieval that decodes asks for Avro"
            );
            assert_eq!(
                request.options.get("expression").map(String::as_str),
                Some("id > 2")
            );
            let response = RawGetRecordsByColumnResponse {
                table_name: "t".to_string(),
                response_schema_str: schema.to_string(),
                binary_encoded_response: ByteBuf::from(data.clone()),
                json_encoded_response: String::new(),
                total_number_of_records: 2,
                has_more_records: true,
                info: HashMap::from([("k".to_string(), "v".to_string())]),
            };
            Some(Ok(encode(
                &crate::generated::GET_RECORDS_BY_COLUMN_RESPONSE_SCHEMA,
                &response,
            )))
        }));
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let result = retriever
            .get_columns_by_key(vec!["id".to_string()], &[], Some("id > 2"))
            .await
            .expect("columns");

        assert_eq!(
            result
                .data_type
                .columns()
                .map(Column::name)
                .collect::<Vec<_>>(),
            ["id"]
        );
        assert_eq!(
            result
                .data
                .iter()
                .map(|r| r.get(0).cloned())
                .collect::<Vec<_>>(),
            [Some(RecordValue::Int(3)), Some(RecordValue::Int(4))]
        );
        assert!(result.has_more_records);
        assert_eq!(result.info.get("k").map(String::as_str), Some("v"));
    }

    // An undecoded column retrieval asks for the encoding the caller named and
    // hands back what the server sent, which is the only way a payload this
    // crate cannot decode -- an Arrow stream -- can be read at all.
    #[tokio::test]
    async fn an_undecoded_column_retrieval_asks_for_the_callers_encoding() {
        let head = fake_server::start("127.0.0.65").await;
        serve_table(&head, &[], false);
        let k = connect(&head, &[]).await;
        // The four bytes an Arrow IPC stream opens with, which is not Avro and
        // not the dynamic schema the decoded retrieval expects.
        let payload: &[u8] = &[0xff, 0xff, 0xff, 0xff, 0x10, 0x00, 0x00, 0x00];
        let encodings: Arc<Mutex<Vec<String>>> = Arc::default();
        let asked = encodings.clone();
        let previous = head.behavior.handler.lock().clone().unwrap();
        *head.behavior.handler.lock() = Some(Arc::new(move |path: &str, body: &[u8]| {
            if !path.ends_with("/get/records/bycolumn") {
                return previous(path, body);
            }
            let request: GetRecordsByColumnRequest = serde_avro_fast::from_datum_slice(
                body,
                &crate::generated::GET_RECORDS_BY_COLUMN_REQUEST_SCHEMA,
            )
            .unwrap();
            asked.lock().push(request.encoding.clone());
            let response = RawGetRecordsByColumnResponse {
                table_name: "t".to_string(),
                response_schema_str: String::new(),
                binary_encoded_response: ByteBuf::from(payload.to_vec()),
                json_encoded_response: String::new(),
                total_number_of_records: 2,
                has_more_records: false,
                info: HashMap::from([("k".to_string(), "v".to_string())]),
            };
            Some(Ok(encode(
                &crate::generated::GET_RECORDS_BY_COLUMN_RESPONSE_SCHEMA,
                &response,
            )))
        }));
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");

        let response = retriever
            .get_columns_by_key_raw(vec!["id".to_string()], &[], None, RecordEncoding::Arrow)
            .await
            .expect("the payload is passed on, not decoded");

        assert_eq!(
            &response.binary_encoded_response[..],
            payload,
            "handed back as it arrived"
        );
        assert_eq!(response.total_number_of_records, 2);
        assert_eq!(response.info.get("k").map(String::as_str), Some("v"));
        assert_eq!(encodings.lock().as_slice(), ["arrow".to_string()]);
    }

    /// Answers `/admin/show/shards` with a new version each time, whose
    /// mapping has as many shards as the version number, so a mapping tells
    /// which fetch it came from.
    fn serve_moving_shards(server: &FakeServer) {
        let version = Arc::new(AtomicI64::new(0));
        *server.behavior.handler.lock() = Some(Arc::new(move |path: &str, _: &[u8]| {
            if path.ends_with("/admin/show/shards") {
                let version = version.fetch_add(1, Ordering::SeqCst) + 1;
                let response = AdminShowShardsResponse {
                    version,
                    rank: vec![1; version as usize],
                    tom: Vec::new(),
                    info: HashMap::new(),
                };
                Some(Ok(encode(
                    &crate::generated::ADMIN_SHOW_SHARDS_RESPONSE_SCHEMA,
                    &response,
                )))
            } else if path.ends_with("/show/table") {
                Some(Err("Table t does not exist".to_string()))
            } else {
                None
            }
        }));
    }

    // A rebuild fetches the shard mapping that goes with the ranks it
    // moves to, and publishes the two together, rather than pairing the new
    // ranks with the mapping fetched before it.
    #[tokio::test]
    async fn a_rebuild_fetches_the_shard_mapping_of_the_ranks_it_moves_to() {
        let head = fake_server::start("127.0.0.41").await;
        let first = fake_server::start("127.0.0.42").await;
        let second = fake_server::start("127.0.0.43").await;
        serve_moving_shards(&head);
        let k = connect(&head, &[&first]).await;
        let retriever = RecordRetriever::new(k, "t", record_type())
            .await
            .expect("retriever");
        assert_eq!(
            retriever
                .routing
                .load()
                .routing_table
                .as_ref()
                .map(Vec::len),
            Some(1)
        );

        // The worker moves, and the shard version with it
        *head.behavior.properties.lock() =
            cluster_properties(&address(&head), &[&address(&second)]);
        assert!(retriever.update_worker_queues(true).await.unwrap());

        let routing = retriever.routing.load();
        assert_eq!(
            routing.worker_urls,
            [Some(second.url.join("get/records").unwrap())]
        );
        assert_eq!(
            routing.routing_table.as_ref().map(Vec::len),
            Some(3),
            "the mapping fetched for the new ranks, not the one fetched before the rebuild"
        );
        assert_eq!(retriever.shard_version.load(Ordering::SeqCst), 3);
        assert_eq!(head.behavior.count("/admin/show/shards"), 3);
    }
}

// Routing for clusters that have had a rank removed (KECO-2689).
//
// A rank removed from the middle of the rank list is reported by the server as
// a blank entry in `conf.worker_http_server_urls`. The client keeps an empty
// slot, `None`, for such a rank so that the worker indices produced by the
// server's shard routing table stay aligned with the rank numbering. These
// tests pin down both halves of that contract: that the placeholder survives,
// and that no worker index handed out for use ever names such a slot. Parsing
// the property, and mapping rank numbers to queue indices across a hole, are
// covered beside that code, in gpudb.rs and bulk_inserter_common.rs.
#[cfg(test)]
mod removed_rank_tests {
    use super::*;
    use crate::gpudb::ClusterAddressInfo;
    use std::collections::HashSet;

    fn url(port: u16) -> Url {
        Url::parse(&format!("http://127.0.0.1:{port}")).unwrap()
    }

    // The worker ranks of a four-rank cluster (ranks 0-3) whose rank 2 has
    // been removed, as the client holds them: the head rank is not included,
    // so entry `i` is rank `i + 1`.
    fn workers_with_removed_rank_2() -> WorkerList {
        WorkerList::with_urls(vec![
            Some(url(9192)), // rank 1
            None,            // rank 2, removed
            Some(url(9194)), // rank 3
        ])
    }

    // The indices a retriever picks from for a replicated table, as its
    // routing derives them from the list.
    fn live_worker_indices(workers: &WorkerList) -> Vec<usize> {
        RetrieverRouting::new(true, workers.urls().clone(), None).live_worker_indices
    }

    // Worker rank N lives at index N-1. This is the contract `RecordKey::route`
    // relies on, and the one a compacted list breaks.
    #[test]
    fn worker_indices_stay_aligned_with_rank_numbering() {
        let workers = workers_with_removed_rank_2();

        assert_eq!(workers.len(), 3, "the removed rank must keep its slot");
        assert_eq!(
            workers.get(0).map(Url::as_str),
            Some("http://127.0.0.1:9192/"),
            "rank 1 at index 0"
        );
        assert!(
            workers.get(1).is_none(),
            "removed rank 2 must be an empty slot at index 1"
        );
        assert_eq!(
            workers.get(2).map(Url::as_str),
            Some("http://127.0.0.1:9194/"),
            "rank 3 must be reachable at index 2; a compacted list would hand back rank 3's URL for rank 2 \
             and run off the end for rank 3"
        );
    }

    // The server's routing table names live ranks only; rank 2 is gone, so it
    // can only ever hand back 1 or 3. Turning a rank number into an index
    // subtracts 1.
    #[test]
    fn routing_table_entries_name_live_workers() {
        let workers = workers_with_removed_rank_2();
        for rank in [1usize, 3] {
            let worker_index = rank - 1;
            assert!(
                worker_index < workers.len(),
                "index for rank {rank} must be in bounds"
            );
            assert!(
                workers.get(worker_index).is_some(),
                "rank {rank} must resolve to a live worker"
            );
        }
    }

    // Index 1 holds removed rank 2; a random pick, as made for a replicated
    // table, where every live rank holds the whole table, must never land
    // there.
    #[test]
    fn live_worker_indices_skip_removed_ranks() {
        let workers = workers_with_removed_rank_2();
        let live = live_worker_indices(&workers);
        assert_eq!(
            live,
            vec![0, 2],
            "only the slots holding a live worker may be picked"
        );
        for i in live {
            assert!(
                workers.get(i).is_some(),
                "index {i} must hold a live worker"
            );
        }
    }

    #[test]
    fn no_live_workers_yields_no_live_indices() {
        let workers = WorkerList::with_urls(vec![None, None]);
        assert!(
            live_worker_indices(&workers).is_empty(),
            "an all-empty worker list must yield no live indices, so that the caller reports it rather than \
             picking a hole"
        );
    }

    #[test]
    fn no_removed_ranks_yields_no_empty_slots() {
        let workers =
            WorkerList::with_urls(vec![Some(url(9192)), Some(url(9193)), Some(url(9194))]);
        assert_eq!(workers.len(), 3);
        for i in 0..workers.len() {
            assert!(
                workers.get(i).is_some(),
                "index {i} must hold a live worker"
            );
        }
        assert_eq!(live_worker_indices(&workers), vec![0, 1, 2]);
    }

    // `str::split` keeps trailing empty strings, so the slot of a removed
    // *last* rank survives: `"a;b;c;".split(';')` yields four entries. That is
    // benign for routing: every surviving rank keeps its index, and the
    // routing table can never name the departed rank.
    #[test]
    fn removed_last_rank_keeps_its_slot() {
        let property = "http://127.0.0.1:9191;http://127.0.0.1:9192;http://127.0.0.1:9193;";
        let entries: Vec<&str> = property.split(';').collect();
        assert_eq!(entries.len(), 4, "split keeps the trailing empty entry");
        assert_eq!(entries[3], "", "the removed last rank is the empty entry");

        // Held as the client holds them, the head rank dropped: rank 3 removed
        let workers = WorkerList::with_urls(vec![Some(url(9192)), Some(url(9193)), None]);
        assert_eq!(workers.len(), 3);
        assert!(workers.get(2).is_none());
        // The ranks below it are untouched, which is why the difference is benign
        assert_eq!(live_worker_indices(&workers), vec![0, 1]);
    }

    // A removed rank contributes no hostname and must not be counted as a node
    // of the cluster, but it must still occupy its slot in the rank list.
    #[test]
    fn cluster_address_info_skips_removed_ranks() {
        let head = Url::parse("http://head:9191").unwrap();
        let info = ClusterAddressInfo::new(
            head.clone(),
            HashMap::new(),
            vec![Some(url(9192)), None, Some(url(9194))],
            HashSet::new(),
            head,
        );

        assert_eq!(
            info.worker_rank_urls().len(),
            3,
            "the rank list keeps the removed rank's slot"
        );
        assert_eq!(
            info.live_worker_rank_urls().count(),
            2,
            "only live ranks are visited by callers that do not care about rank numbers"
        );
        assert!(info.does_cluster_contain_node("head"));
        assert!(info.does_cluster_contain_node("127.0.0.1"));
        // Head plus the one distinct worker host; the removed rank added nothing
        assert_eq!(info.host_names().len(), 2);
    }
}
