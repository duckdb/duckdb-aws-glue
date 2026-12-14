#pragma once

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"

#include "core/glue_info.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/enums/set_scope.hpp"

#include <memory>

namespace Aws {
namespace Glue {
class GlueClient;
} // namespace Glue
} // namespace Aws

namespace duckdb {
class ClientContext;
class GlueCatalog;
class Value;

class GlueException : public IOException {
public:
	GlueException(const string &message, bool access_denied, bool throttled = false)
	    : IOException(message), access_denied(access_denied), throttled(throttled) {
	}

	bool access_denied;
	//! Glue refused the request for the request rate (the SDK's throttling errors)
	bool throttled;
};

//! One table of GlueAPI::GetPartitionsOfTables
struct GluePartitionLoad {
	string database_name;
	string table_name;
	//! Null unless every request for the table's partitions succeeded
	shared_ptr<const vector<GluePartitionInfo>> partitions;
	//! The error of the table's first failed request. Unset with no partitions when another table failed first
	ErrorData error;
	//! Whether Glue refused that request for the request rate
	bool throttled = false;
	//! Whether Glue refused the expression itself, rather than the request failing. The partitions are then
	//! fetched without it, since the filters are applied to the partition values anyway
	bool expression_rejected = false;
	//! Glue's partition filter syntax: with one, only the partitions it matches are fetched
	string expression;
};

//! One table of GlueAPI::GetTablesByName
struct GlueTableLookup {
	string database_name;
	string table_name;
	//! Null when Glue has no such table or the request failed
	shared_ptr<const GlueTableInfo> table;
};

//! How a create call ended: the object exists afterwards either way, another client may have created it first
enum class GlueCreateOutcome : uint8_t { CREATED, ALREADY_EXISTED };

//! Thin wrapper around the AWS SDK Glue client
class GlueAPI {
public:
	//! CatalogId from the GetDatabases response
	static string GetReportedCatalogId(ClientContext &context, GlueCatalog &catalog);

	//! List all databases of the catalog
	static vector<GlueDatabaseInfo> GetDatabases(ClientContext &context, GlueCatalog &catalog);
	//! Fetch a single database, returns false if it does not exist. 'raw_json' (optional) receives the Glue Database
	//! object of the response as JSON.
	static bool GetDatabase(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                        GlueDatabaseInfo &result, string *raw_json = nullptr);
	//! List all tables of a database; none when the database no longer exists or its tables may not be listed.
	//! With 'single_page' only Glue's first page is fetched and 'has_more' reports whether the database holds
	//! tables beyond it. With 'single_page' or 'throw_if_denied', a refused permission throws instead of returning
	//! none.
	static vector<GlueTableInfo> GetTables(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                                       bool single_page = false, optional_ptr<bool> has_more = nullptr,
	                                       bool throw_if_denied = false);
	//! GetTables of several databases, 'parallelism' at a time; a database whose listing failed is not 'fetched'
	static vector<GlueDatabaseTables> GetTablesOfDatabases(ClientContext &context, GlueCatalog &catalog,
	                                                       const vector<string> &database_names, idx_t parallelism);
	//! Returns false if the database holds no tables (or views), otherwise true with the name of one of them
	static bool GetAnyTableName(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                            string &table_name);
	//! Fetch a single table, returns false if it does not exist. 'raw_json' (optional) receives the Glue Table
	//! object of the response as JSON.
	static bool GetTable(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                     const string &table_name, GlueTableInfo &result, string *raw_json = nullptr);
	//! GetTable of several tables, 'parallelism' at a time, each sent once (no SDK retries); a missing table or a
	//! failed request leaves its 'table' null. Returns the first throttling error, after which no more are sent.
	static ErrorData GetTablesByName(ClientContext &context, GlueCatalog &catalog, vector<GlueTableLookup> &tables,
	                                 idx_t parallelism);

	//! Create a database
	static GlueCreateOutcome CreateDatabase(ClientContext &context, GlueCatalog &catalog,
	                                        const GlueDatabaseInfo &database);
	//! Replace the description, location and parameters of a database, keeping everything else of its Glue definition
	static void UpdateDatabase(ClientContext &context, GlueCatalog &catalog, const GlueDatabaseInfo &database);
	//! Delete a database (and all of its tables), throws a CatalogException if it does not exist
	static void DeleteDatabase(ClientContext &context, GlueCatalog &catalog, const string &database_name);
	//! Create a standard (Hive style) Glue table storing parquet files at 'table.location', with the columns and
	//! partition keys in 'table'
	static GlueCreateOutcome CreateHiveTable(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &table);
	static GlueCreateOutcome CreateView(ClientContext &context, GlueCatalog &catalog, const GlueViewInfo &view);
	//! Replace the definition of an existing view (CREATE OR REPLACE VIEW). 'bound' is the view as fetched; the
	//! definition is rewritten from the Table it carries, nothing is fetched again.
	static void UpdateView(ClientContext &context, GlueCatalog &catalog, const GlueViewInfo &view,
	                       const GlueTableInfo &bound);
	//! Replace the (data) columns of a table, keeping everything else of its Glue definition as is. Used for
	//! ALTER TABLE on Hive tables; open table formats keep their schema in their own metadata. 'bound' is the table
	//! as fetched; the definition is rewritten from the Table it carries, nothing is fetched again.
	static void UpdateTableColumns(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
	                               const vector<GlueColumn> &columns);
	//! Replace the partition keys of a table, keeping everything else of its Glue definition as is. Only the names,
	//! types and comments of the partition keys are overwritten; the StorageDescriptor and registered partitions are
	//! untouched. Used for COMMENT ON COLUMN on a partition key.
	static void UpdateTablePartitionKeys(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
	                                     const vector<GlueColumn> &partition_keys);
	//! Replace the description of a table (Glue's Table.Description), keeping everything else of its Glue definition
	//! as is. An empty description clears it.
	static void UpdateTableDescription(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
	                                   const string &description);
	//! Move the table (StorageDescriptor.Location); existing partitions keep their own locations
	static void SetTableLocation(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
	                             const string &location);
	//! Add 'statistics' to the numRows, numFiles and totalSize parameters of the table, as Glue has them now. A table
	//! without all three set to a count keeps them as they are. When every attempt loses to another client's update,
	//! the three are removed instead: a count that misses these files must not stay.
	static void AddTableStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                               const string &table_name, const GlueBasicStatistics &statistics);
	//! Remove numRows, numFiles and totalSize from the table (UpdateTable, retried on another client's update)
	static void RemoveTableStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                                  const string &table_name);
	//! Change the table parameters (Hive's TBLPROPERTIES): the 'set' entries are added or overwritten and the 'unset'
	//! keys removed, the other parameters and the rest of the Glue definition stay as they are. The parameters the
	//! table format is derived from (GlueTableFormat::IsParameter) are refused.
	static void UpdateTableParameters(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
	                                  const vector<pair<string, string>> &set, const vector<string> &unset);
	//! Point a partition at another location. 'partition' is the partition as fetched; it is rewritten from the
	//! Partition it carries, nothing is fetched again.
	static void SetPartitionLocation(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                                 const string &table_name, const GluePartitionDetails &partition,
	                                 const string &location);
	//! Fetch a single partition by its values, returns false if it does not exist. 'result.fetched' holds the Partition
	//! itself; 'raw_json' (optional) receives the Glue Partition object of the response as JSON.
	static bool GetPartition(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                         const string &table_name, const vector<string> &values, GluePartitionDetails &result,
	                         string *raw_json = nullptr);
	//! Unregister partitions (BatchDeletePartition, the data files are left in place) and return those that do not
	//! exist; throws for the first partition Glue refuses, after retrying the errors that may pass.
	static set<vector<string>> BatchDeletePartitions(ClientContext &context, GlueCatalog &catalog,
	                                                 const string &database_name, const string &table_name,
	                                                 const vector<vector<string>> &partitions);
	//! Which of 'partitions' exist (BatchGetPartition)
	static set<vector<string>> ExistingPartitions(ClientContext &context, GlueCatalog &catalog,
	                                              const string &database_name, const string &table_name,
	                                              const vector<vector<string>> &partitions);
	//! The locations of those of 'partitions' that exist, by their values (BatchGetPartition)
	static map<vector<string>, string> PartitionLocations(ClientContext &context, GlueCatalog &catalog,
	                                                      const string &database_name, const string &table_name,
	                                                      const vector<vector<string>> &partitions);
	//! Record the statistics of the files written to each of 'partitions' in one BatchGetPartition +
	//! BatchUpdatePartition pass: a created partition gets them, an existing one with all three set to a count gets
	//! them added, an existing one without keeps its parameters. They are removed where they can not be exact: no
	//! statistics given, a sum past 64 bits, or a partition registered at another location than the files.
	static void AddPartitionStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                                   const string &table_name, const vector<GluePartitionStatistics> &partitions);
	//! Remove numRows, numFiles and totalSize from those of 'partitions' that have them (BatchUpdatePartition)
	static void RemovePartitionStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                                      const string &table_name, const vector<vector<string>> &partitions);
	//! Change the values of a partition, keeping its location and everything else (UpdatePartition). 'partition'
	//! is the partition as fetched; the caller has checked that no partition has 'new_values'. Returns the
	//! location, which the rename keeps.
	static string RenamePartition(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                              const string &table_name, const GluePartitionDetails &partition,
	                              const vector<string> &new_values);
	//! List the partitions of a Hive table (GetPartitions, all pages)
	//! With an 'expression' (Glue's partition filter syntax), only the partitions it matches
	//! 'expression_rejected', when given, is set when Glue refused 'expression' instead of the refusal failing the
	//! call; no partitions come back with it set, and the reason is logged where Glue reported it
	static vector<GluePartitionInfo> GetPartitions(ClientContext &context, GlueCatalog &catalog,
	                                               const string &database_name, const string &table_name,
	                                               const string &expression = string(),
	                                               optional_ptr<bool> expression_rejected = nullptr);
	//! GetPartitions of several tables, their requests run as tasks on DuckDB's threads. The first failed request
	//! stops the requests not yet sent and is kept on its table; only an interrupt is thrown
	static void GetPartitionsOfTables(ClientContext &context, GlueCatalog &catalog, vector<GluePartitionLoad> &tables);
	//! Register partitions of a Hive table (BatchCreatePartition); their StorageDescriptor is the one of 'table',
	//! as fetched, with each partition's location, and no parameters. Partitions that already
	//! exist are skipped and returned, wherever they are registered; throws for the first partition Glue refuses, after
	//! retrying the errors that may pass.
	static vector<GluePartitionInput> BatchCreatePartitions(ClientContext &context, GlueCatalog &catalog,
	                                                        const GlueTableInfo &table,
	                                                        const vector<GluePartitionInput> &partitions);
	//! SET callback of glue_debug_fail_partition_registration: rejects a value that is not '<error code>:<index>'
	static void CheckDebugFailPartitionRegistration(ClientContext &context, SetScope scope, Value &parameter);
	//! Delete a table (the data files are left in place), throws a CatalogException if it does not exist
	static void DeleteTable(ClientContext &context, GlueCatalog &catalog, const string &database_name,
	                        const string &table_name);
	//! DeleteTable with a client taken earlier, for a rollback, which runs when the transaction has ended and the
	//! secret can no longer be looked up. Leaves the metadata cache alone (the rollback clears it).
	static void DeleteTable(ClientContext &context, const std::shared_ptr<Aws::Glue::GlueClient> &client,
	                        GlueCatalog &catalog, const string &database_name, const string &table_name);
	//! The CreateTime of a table in milliseconds (whole seconds in Glue), with a client taken earlier: invalid if the
	//! table does not exist, 0 if Glue gave none. Tells a table apart from one created again under its name.
	static optional_idx GetTableCreateTime(const std::shared_ptr<Aws::Glue::GlueClient> &client, GlueCatalog &catalog,
	                                       const string &database_name, const string &table_name);
	//! Get (or create) the Glue client for the catalog, using the credentials of the configured DuckDB secret. Public
	//! for the undo of a CREATE TABLE AS, which takes the client while the secret can still be looked up
	static std::shared_ptr<Aws::Glue::GlueClient> GetClient(ClientContext &context, GlueCatalog &catalog);
};

} // namespace duckdb
