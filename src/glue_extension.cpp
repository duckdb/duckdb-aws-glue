#define DUCKDB_EXTENSION_MAIN

#include "glue_extension.hpp"

#include "duckdb.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/storage/storage_extension.hpp"

#include "catalog/glue_attach.hpp"
#include "core/readers/hive_csv_options.hpp"
#include "functions/glue_functions.hpp"
#include "functions/glue_repair_table.hpp"
#include "execution/glue_written_files.hpp"
#include "grammar/glue_grammar.hpp"
#include "planning/hive_limit_bound.hpp"
#include "planning/stats/hive_stats.hpp"
#include "api/glue_api.hpp"
#include "api/glue_http_client.hpp"
#include "api/glue_request_metrics.hpp"
#include "core/glue_log_types.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/planner/planner_extension.hpp"

#include <aws/core/Aws.h>
#include <mutex>
#include "catalog/glue_catalog.hpp"
#include "catalog/glue_statement_prefetch.hpp"
#include "catalog/glue_transaction_manager.hpp"

namespace duckdb {

static unique_ptr<TransactionManager> CreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                               AttachedDatabase &db, Catalog &catalog) {
	auto &glue_catalog = catalog.Cast<GlueCatalog>();
	return make_uniq<GlueTransactionManager>(db, glue_catalog);
}

class GlueStorageExtension : public StorageExtension {
public:
	GlueStorageExtension() {
		attach = GlueAttach::Attach;
		create_transaction_manager = CreateTransactionManager;
	}
};

static void SetHiveFooterStatisticsMaxFiles(ClientContext &context, SetScope scope, Value &parameter) {
	if (!parameter.IsNull() && UBigIntValue::Get(parameter) > HIVE_FOOTER_STATISTICS_MAX_FILES_LIMIT) {
		throw InvalidInputException("hive_footer_statistics_max_files is at most %d, not %d",
		                            HIVE_FOOTER_STATISTICS_MAX_FILES_LIMIT, UBigIntValue::Get(parameter));
	}
}

static void InitAWSAPI() {
	// Should only be called once, and databases can load the extension concurrently
	static std::once_flag initialized;
	std::call_once(initialized, [] {
		Aws::SDKOptions options;
		Aws::InitAPI(options);
	});
}

static void LoadInternal(ExtensionLoader &loader) {
	auto &instance = loader.GetDatabaseInstance();
	auto &config = DBConfig::GetConfig(instance);

	config.AddExtensionOption("glue_partition_filter_pushdown",
	                          "Give the filters a query has on the partition columns of a Hive table to Glue, so that "
	                          "GetPartitions returns only the partitions they match instead of all of them. Each scan "
	                          "then loads its own table's partitions when it first needs them, which turns off the "
	                          "prefetch of every scanned table's partitions (glue_partition_load_parallelism). "
	                          "Default false.",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    "glue_network_calls_via_duckdb",
	    "Route the Glue API calls of the AWS SDK through DuckDB's HTTP layer (httpfs) instead "
	    "of the AWS SDK's own HTTP client, so they use DuckDB's proxy / certificate settings "
	    "and show up in the HTTP log. Default true, and always on under WebAssembly, where the SDK "
	    "has no HTTP client of its own.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(true));

	config.AddExtensionOption(
	    GlueWrittenFiles::SETTING,
	    "Add the data files each INSERT or CREATE TABLE AS into a Hive table wrote to the temporary "
	    "table glue_written_files",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption("glue_get_partitions_segments",
	                          "How many GetPartitions requests to run at the same time when listing the partitions of "
	                          "a table (Glue's Segment API splits them over non overlapping segments). 0, the "
	                          "default, uses 8 against AWS and 1 against a Glue compatible server given with "
	                          "ENDPOINT. At most 10.",
	                          LogicalType::UBIGINT, Value::UBIGINT(0));

	config.AddExtensionOption("glue_list_tables_parallelism",
	                          "How many databases to list at the same time when a statement lists the tables of many "
	                          "(SHOW ALL TABLES, duckdb_tables()). 0 and 1 list one after another. At most 32.",
	                          LogicalType::UBIGINT, Value::UBIGINT(8));

	config.AddExtensionOption("glue_partition_load_parallelism",
	                          "The number of partitioned Glue tables a statement scans whose partitions are loaded "
	                          "concurrently, when the first of its scans needs partitions. 1 loads each table's "
	                          "partitions on its own, when its scan first needs them. Default 8.",
	                          LogicalType::UBIGINT, Value::UBIGINT(8));
	config.AddExtensionOption("glue_partition_load_cooldown",
	                          "After Glue throttles a concurrent partition load (glue_partition_load_parallelism), the "
	                          "number of seconds every connection loads that Glue catalog's tables one at a time. "
	                          "Default 300.",
	                          LogicalType::UBIGINT, Value::UBIGINT(300));
	config.AddExtensionOption("glue_max_retries",
	                          "Set a custom retry limit for AWS SDK Glue API calls: the number of retries after the "
	                          "first attempt fails, 0 meaning no retries (single attempt), at most 10. -1, the "
	                          "default, leaves the SDK's own retry policy in place.",
	                          LogicalType::BIGINT, Value::BIGINT(-1));

	config.AddExtensionOption("glue_create_bucketed_tables",
	                          "Allow CREATE TABLE ... WITH (BucketColumns = [...], NumberOfBuckets = n, SortColumns = "
	                          "[...]) to create a bucketed (clustered) Hive table. DuckDB reads such a table but does "
	                          "not write one: INSERT into it and CREATE TABLE ... AS with these options are refused. "
	                          "Default false.",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	// global only: a view entry is shared by all sessions and reads it without a ClientContext
	ExtensionOption external_catalog_types(
	    "Types of non-Glue catalogs (e.g. ['duckdb', 'iceberg']) whose tables Glue views may store, by type and alias, "
	    "and read; never catalogs in memory, temporary, system or hidden. Global only. Default empty.",
	    LogicalType::LIST(LogicalType::VARCHAR), nullptr, Value::LIST(LogicalType::VARCHAR, vector<Value>()),
	    SetScope::GLOBAL, false, false);
	external_catalog_types.supports_session = false;
	config.AddExtensionOption("experimental_glue_view_external_catalog_types", std::move(external_catalog_types));
	config.AddExtensionOption("glue_metadata_cache_scope",
	                          "How long resolved Glue metadata (tables, partitions) is reused: 'transaction' (default) "
	                          "re-resolves per transaction, so writes from other sessions become visible between "
	                          "statements; 'connection' serves both binds of a prepared statement and later statements "
	                          "from one cache until a write through this connection invalidates it. A change takes "
	                          "effect on the next transaction.",
	                          LogicalType::VARCHAR, Value("transaction"));

	config.AddExtensionOption("glue_batch_table_lookup",
	                          "Look up the Glue tables a statement names at the same time before it is bound "
	                          "(glue_prefetch_tables_parallelism). After the first table of a database is looked up "
	                          "one at a time, fetch one GetTables page of the database into the metadata cache "
	                          "instead of a GetTable per table; larger databases keep per-table lookups for the "
	                          "remainder. Default true.",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
	config.AddExtensionOption("glue_prefetch_tables_parallelism",
	                          "How many of a statement's Glue tables to look up at the same time before it is bound "
	                          "(glue_batch_table_lookup). 0 and 1 look them up one after another. At most 32. "
	                          "Default 8.",
	                          LogicalType::UBIGINT, Value::UBIGINT(8));

	config.AddExtensionOption(
	    "glue_cache_listings",
	    "Keep the S3 listing of a Glue table's directory for later statements of the connection "
	    "(within one statement every scan and the cardinality sample share a listing already). "
	    "Kept like the metadata cache (glue_metadata_cache_scope) and cleared by the same writes; "
	    "files added any other way (another writer, COPY TO the table location) are not seen "
	    "until then. Files removed any other way (compaction, an overwrite, dropping and recreating "
	    "the table at the same location) make scans under the cached listing fail, or read the "
	    "superseded files, until then. Default false.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false));

	config.AddExtensionOption("glue_enable_partition_key_statistics",
	                          "Give the optimizer the bounds and distinct count of a Hive table's partition keys, from "
	                          "the partitions a scan reads. Default false, as for read_parquet with hive partitioning.",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));

	config.AddExtensionOption(HiveLimitBoundScans::SETTING,
	                          "A scan that only a constant LIMIT of at most this many rows (no OFFSET) and projections "
	                          "read is planned without an estimate, so planning it loads no partitions and lists "
	                          "nothing. A LIMIT above late_materialization_max_rows becomes a join of the scan with a "
	                          "copy of it after join ordering, so only EXPLAIN shows a low row estimate for the copy. "
	                          "0 turns it off. Default 50.",
	                          LogicalType::UBIGINT, Value::UBIGINT(HiveLimitBoundScans::DEFAULT_MAX_ROWS));

	config.AddExtensionOption("hive_partition_listing_threshold",
	                          "When set, a scan reading at least this many partitions below the table location lists "
	                          "the location once (recursively) instead of one listing per partition. Unset (default), "
	                          "the location is listed when that takes fewer rounds of requests than listing the "
	                          "partitions read, or as many rounds and a tenth of the requests.",
	                          LogicalType::UBIGINT, Value(LogicalType::UBIGINT));

	config.AddExtensionOption("glue_write_statistics_max_listings",
	                          "A parquet INSERT that creates at most this many partitions lists each of their "
	                          "directories, and records numRows, numFiles and totalSize on those holding only its own "
	                          "files; one that creates more leaves the partitions it creates without them. 0 lists "
	                          "none. Default 100.",
	                          LogicalType::UBIGINT, Value::UBIGINT(100));

	config.AddExtensionOption("hive_footer_statistics_max_files",
	                          "An unpartitioned parquet scan that reads at most this many files gives the optimizer "
	                          "its row count and each column's min, max and NULLs, from the footers of all of them, "
	                          "which it reads at bind; a scan of more files gives a sampled estimate and no column "
	                          "statistics. 0 turns it off. Default 16, at most 25.",
	                          LogicalType::UBIGINT, Value::UBIGINT(HIVE_FOOTER_STATISTICS_DEFAULT_MAX_FILES),
	                          SetHiveFooterStatisticsMaxFiles);

	config.AddExtensionOption("hive_csv_parallel",
	                          "Read each file of an OpenCSVSerde table with several threads when a scan has at most "
	                          "twice `threads` files. False reads one thread per file, which a file that holds a line "
	                          "break inside a quoted field needs: the parallel scanner refuses such a field together "
	                          "with the NULL padding of short rows. Default true.",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));

	config.AddExtensionOption("hive_csv_max_line_size",
	                          "The longest line, in bytes, a scan of a csv table reads; a longer line fails the query. "
	                          "Hive reads a line of any length. Up to 8000000 the reader's buffers and how a file is "
	                          "split between threads are unchanged; a larger limit makes each thread read at least "
	                          "this many bytes. Default 8000000.",
	                          LogicalType::UBIGINT, Value::UBIGINT(HIVE_CSV_DEFAULT_MAX_LINE_SIZE));

	config.AddExtensionOption(
	    "glue_debug_fail_partition_registration",
	    "For tests: '<Glue error code>:<n>' makes the n-th partition a write registers in Glue, "
	    "and every later one, fail with that error code; a transient error (ThrottlingException, "
	    "InternalServiceException, ...) fails the first attempt only. Empty, the default, injects "
	    "nothing.",
	    LogicalType::VARCHAR, Value(""), GlueAPI::CheckDebugFailPartitionRegistration, SetScope::SESSION, true);
	config.AddExtensionOption("glue_debug_fail_partition_loads",
	                          "For tests: an AWS error name (ThrottlingException, InternalServiceException, ...) that "
	                          "every GetPartitions request of a concurrent partition load fails with, before it is "
	                          "sent. A scan loading its own table's partitions is not affected. Empty, the default, "
	                          "injects nothing.",
	                          LogicalType::VARCHAR, Value(""), nullptr, SetScope::SESSION, true);

	// The HTTP client factory has to be in place before the first AWS client is constructed
	InitAWSAPI();
	RegisterGlueHttpClientFactory(instance);
	RegisterGlueLogTypes(instance);
	GlueRequestMetrics::Register(loader);

	// Hive tables are read with read_parquet. A linked parquet is loaded as linked: autoloading would install it first
	if (!instance.ExtensionIsLoaded("parquet")) {
		DuckDB db(instance);
		if (ExtensionHelper::LoadExtension(db, "parquet") != ExtensionLoadResult::LOADED_EXTENSION) {
			ExtensionHelper::AutoLoadExtension(instance, "parquet");
		}
	}
	if (!instance.ExtensionIsLoaded("parquet")) {
		throw MissingExtensionException("The glue extension requires the parquet extension to be loaded!");
	}
	OptimizerExtension::Register(config, HiveLimitBoundScans());
	// ATTACH '<catalog id>' (TYPE GLUE)
	StorageExtension::Register(config, "glue", make_shared_ptr<GlueStorageExtension>());
	PlannerExtension table_prefetch;
	table_prefetch.pre_bind_function = GlueStatementPrefetch::PreBind;
	PlannerExtension::Register(config, std::move(table_prefetch));

	loader.RegisterFunction(GetGlueGetTableResponseFunction());
	loader.RegisterFunction(GetGlueGetDatabaseResponseFunction());
	loader.RegisterFunction(GetGlueGetPartitionResponseFunction());
	loader.RegisterFunction(GetGluePartitionsFunction());
	loader.RegisterFunction(GetGlueAddPartitionFunction());
	loader.RegisterFunction(GetGlueDropPartitionFunction());
	loader.RegisterFunction(GetGlueRenamePartitionFunction());
	loader.RegisterFunction(GetGlueSetPartitionLocationFunction());
	loader.RegisterFunction(GetGlueSetTableLocationFunction());
	loader.RegisterFunction(GetGlueReplaceColumnsFunction());
	loader.RegisterFunction(GetGlueAlterTableFunction());
	loader.RegisterFunction(GetGlueRepairTableFunction());
	loader.RegisterFunction(*GetGlueRequestsMacro());
	// ALTER TABLE ... ADD / DROP PARTITION etc., switched on with SET active_grammar_extensions = ['glue_hive_ddl']
	RegisterGlueGrammarExtension(instance);
	loader.RegisterFunction(GetHiveScanFunction(instance));
}

void GlueExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string GlueExtension::Name() {
	return "glue";
}

std::string GlueExtension::Version() const {
#ifdef EXT_VERSION_GLUE
	return EXT_VERSION_GLUE;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(glue, loader) {
	duckdb::LoadInternal(loader);
}
}
