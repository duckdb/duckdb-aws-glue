#include "api/glue_api_util.hpp"
#include "api/glue_http_client.hpp"
#include "api/glue_request_metrics.hpp"
#include "api/glue_retry_strategy.hpp"
#include "catalog/glue_transaction.hpp"

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_executor.hpp"

#include <aws/core/utils/json/JsonSerializer.h>
#include <aws/glue/model/CreateTableRequest.h>
#include <aws/glue/model/DeleteTableRequest.h>
#include <aws/glue/model/GetTableRequest.h>
#include <aws/glue/model/GetTablesRequest.h>
#include <aws/glue/model/Order.h>
#include <aws/glue/model/SerDeInfo.h>
#include <aws/glue/model/UpdateTableRequest.h>

#include <chrono>
#include <functional>
#include <thread>

namespace duckdb {

static vector<GlueTableInfo> FetchTables(Aws::Glue::GlueClient &client, ClientContext &context, GlueCatalog &catalog,
                                         const string &database_name, bool single_page, optional_ptr<bool> has_more,
                                         bool throw_if_denied) {
	vector<GlueTableInfo> result;
	if (has_more) {
		*has_more = false;
	}
	Aws::String next_token;
	do {
		Aws::Glue::Model::GetTablesRequest request;
		SetCatalogId(request, catalog);
		request.SetDatabaseName(database_name);
		if (!next_token.empty()) {
			request.SetNextToken(next_token);
		}
		auto outcome = client.GetTables(request);
		if (!outcome.IsSuccess()) {
			// the database was dropped after it was listed: it has no tables to list
			if (IsEntityNotFound(outcome)) {
				return {};
			}
			// a database whose tables we may not list must not fail listing the ones we may
			if (IsAccessDenied(outcome) && !single_page && !throw_if_denied) {
				DUCKDB_LOG_WARNING(context, "Not listing the tables of Glue database '%s': %s", database_name,
				                   ToStdString(outcome.GetError().GetMessage()));
				return {};
			}
			ThrowGlueError(outcome, StringUtil::Format("GetTables (database '%s')", database_name));
		}
		auto &tables = outcome.GetResult();
		for (auto &table : tables.GetTableList()) {
			result.push_back(ToTableInfo(table, database_name));
		}
		next_token = tables.GetNextToken();
		if (single_page) {
			if (has_more) {
				*has_more = !next_token.empty();
			}
			break;
		}
	} while (!next_token.empty());
	return result;
}

vector<GlueTableInfo> GlueAPI::GetTables(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                         bool single_page, optional_ptr<bool> has_more, bool throw_if_denied) {
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	return FetchTables(*client, context, catalog, database_name, single_page, has_more, throw_if_denied);
}

class FetchDatabaseTablesTask : public BaseExecutorTask {
public:
	FetchDatabaseTablesTask(TaskExecutor &executor, ClientContext &context, Aws::Glue::GlueClient &client,
	                        GlueCatalog &catalog, const vector<string> &database_names, atomic<idx_t> &next,
	                        vector<GlueDatabaseTables> &results)
	    : BaseExecutorTask(executor), context(context), client(client), catalog(catalog),
	      database_names(database_names), next(next), results(results) {
	}

	void ExecuteTask() override {
		GlueCallScope call_scope(context);
		while (!context.IsInterrupted()) {
			auto index = next++;
			if (index >= database_names.size()) {
				return;
			}
			try {
				// a refused listing throws, as in GlueTableSet::LoadEntries, which handles it when the scan gets there
				results[index].tables =
				    FetchTables(client, context, catalog, database_names[index], false, nullptr, true);
				results[index].fetched = true;
			} catch (const GlueException &) {
				// the scan lists it again and reports the error there
			}
		}
	}
	string TaskType() const override {
		return "FetchDatabaseTablesTask";
	}

private:
	ClientContext &context;
	Aws::Glue::GlueClient &client;
	GlueCatalog &catalog;
	const vector<string> &database_names;
	atomic<idx_t> &next;
	vector<GlueDatabaseTables> &results;
};

vector<GlueDatabaseTables> GlueAPI::GetTablesOfDatabases(ClientContext &context, GlueCatalog &catalog,
                                                         const vector<string> &database_names, idx_t parallelism) {
	vector<GlueDatabaseTables> results(database_names.size());
	if (database_names.empty()) {
		return results;
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	atomic<idx_t> next(0);
	TaskExecutor executor(context, TaskSchedulerType::ASYNC);
	auto tasks = MinValue<idx_t>(parallelism, database_names.size());
	for (idx_t i = 0; i < tasks; i++) {
		executor.ScheduleTask(
		    make_uniq<FetchDatabaseTablesTask>(executor, context, *client, catalog, database_names, next, results));
	}
	executor.WorkOnTasks();
	context.BlockingInterruptCheck();
	return results;
}

bool GlueAPI::GetAnyTableName(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                              string &table_name) {
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	Aws::String next_token;
	do {
		Aws::Glue::Model::GetTablesRequest request;
		SetCatalogId(request, catalog);
		request.SetDatabaseName(database_name);
		request.SetMaxResults(1);
		if (!next_token.empty()) {
			request.SetNextToken(next_token);
		}
		auto outcome = client->GetTables(request);
		if (!outcome.IsSuccess()) {
			ThrowGlueError(outcome, StringUtil::Format("GetTables (database '%s')", database_name));
		}
		auto &tables = outcome.GetResult();
		if (!tables.GetTableList().empty()) {
			table_name = ToStdString(tables.GetTableList()[0].GetName());
			return true;
		}
		next_token = tables.GetNextToken();
	} while (!next_token.empty());
	return false;
}

static bool FetchTable(Aws::Glue::GlueClient &client, GlueCatalog &catalog, const string &database_name,
                       const string &table_name, GlueTableInfo &result, string *raw_json) {
	Aws::Glue::Model::GetTableRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(database_name);
	request.SetName(table_name);
	auto outcome = client.GetTable(request);
	if (!outcome.IsSuccess()) {
		if (IsEntityNotFound(outcome)) {
			return false;
		}
		ThrowGlueError(outcome, StringUtil::Format("GetTable '%s.%s'", database_name, table_name));
	}
	auto &table = outcome.GetResult().GetTable();
	result = ToTableInfo(table, database_name);
	if (raw_json) {
		*raw_json = ToStdString(table.Jsonize().View().WriteReadable());
	}
	return true;
}

bool GlueAPI::GetTable(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                       const string &table_name, GlueTableInfo &result, string *raw_json) {
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	return FetchTable(*client, catalog, database_name, table_name, result, raw_json);
}

//! The lookups of one GlueAPI::GetTablesByName, shared by its tasks
struct FetchTablesState {
	FetchTablesState(Aws::Glue::GlueClient &client, GlueCatalog &catalog, vector<GlueTableLookup> &tables)
	    : client(client), catalog(catalog), tables(tables), next(0), throttled(false) {
	}

	Aws::Glue::GlueClient &client;
	GlueCatalog &catalog;
	vector<GlueTableLookup> &tables;
	atomic<idx_t> next;
	//! Set at the first throttled request: the lookups not sent yet are not sent
	atomic<bool> throttled;
	mutex lock;
	ErrorData throttle_error;
};

class FetchTableTask : public BaseExecutorTask {
public:
	FetchTableTask(TaskExecutor &executor, ClientContext &context, FetchTablesState &state)
	    : BaseExecutorTask(executor), context(context), state(state) {
	}

	void ExecuteTask() override {
		GlueCallScope call_scope(context);
		// each request is sent once: binding sends a failed one again, with the SDK's retries
		GlueNoRetryScope no_retries;
		while (!context.IsInterrupted() && !state.throttled) {
			auto index = state.next++;
			if (index >= state.tables.size()) {
				return;
			}
			auto &lookup = state.tables[index];
			try {
				GlueTableInfo table;
				if (FetchTable(state.client, state.catalog, lookup.database_name, lookup.table_name, table, nullptr)) {
					lookup.table = make_shared_ptr<const GlueTableInfo>(std::move(table));
				}
			} catch (const GlueException &ex) {
				// binding looks the table up again and reports the error there
				if (ex.throttled) {
					lock_guard<mutex> guard(state.lock);
					if (!state.throttled) {
						state.throttle_error = ErrorData(ex);
						state.throttled = true;
					}
				}
			}
		}
	}
	string TaskType() const override {
		return "FetchTableTask";
	}

private:
	ClientContext &context;
	FetchTablesState &state;
};

ErrorData GlueAPI::GetTablesByName(ClientContext &context, GlueCatalog &catalog, vector<GlueTableLookup> &tables,
                                   idx_t parallelism) {
	if (tables.empty()) {
		return ErrorData();
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	FetchTablesState state(*client, catalog, tables);
	TaskExecutor executor(context, TaskSchedulerType::ASYNC);
	auto tasks = MinValue<idx_t>(MaxValue<idx_t>(parallelism, 1), tables.size());
	for (idx_t i = 0; i < tasks; i++) {
		executor.ScheduleTask(make_uniq<FetchTableTask>(executor, context, state));
	}
	executor.WorkOnTasks();
	context.BlockingInterruptCheck();
	return std::move(state.throttle_error);
}

GlueCreateOutcome GlueAPI::CreateHiveTable(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &table) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "CreateTable");
	if (table.location.empty()) {
		throw InvalidInputException("Can not create Hive table '%s.%s' without a location", table.schema_name,
		                            table.name);
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);

	// An external table, described the way Hive / Athena / Spark expect it for the file format
	Aws::Glue::Model::SerDeInfo serde_info;
	Aws::Glue::Model::StorageDescriptor storage_descriptor;
	auto parameters = ToAwsMap(table.parameters);
	switch (table.file_format) {
	case HiveFileFormat::PARQUET:
		serde_info.SetSerializationLibrary("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe");
		serde_info.AddParameters("serialization.format", "1");
		storage_descriptor.SetInputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat");
		storage_descriptor.SetOutputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat");
		parameters.emplace("classification", "parquet");
		break;
	case HiveFileFormat::CSV:
		// the SerDe GlueSchemaEntry::BuildTableInfo chose
		serde_info.SetSerializationLibrary(table.serde_library);
		for (auto &parameter : table.serde_parameters) {
			serde_info.AddParameters(parameter.first, parameter.second);
		}
		storage_descriptor.SetInputFormat("org.apache.hadoop.mapred.TextInputFormat");
		storage_descriptor.SetOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
		parameters.emplace("classification", "csv");
		parameters.emplace("delimiter", table.serde_parameters.at(
		                                    table.GetSerDe() == HiveSerDe::OPEN_CSV ? "separatorChar" : "field.delim"));
		break;
	case HiveFileFormat::JSON:
		// one JSON object per line
		serde_info.SetSerializationLibrary("org.apache.hive.hcatalog.data.JsonSerDe");
		storage_descriptor.SetInputFormat("org.apache.hadoop.mapred.TextInputFormat");
		storage_descriptor.SetOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
		parameters.emplace("classification", "json");
		break;
	case HiveFileFormat::AVRO:
		// Avro container files, the schema travels in the files
		serde_info.SetSerializationLibrary("org.apache.hadoop.hive.serde2.avro.AvroSerDe");
		storage_descriptor.SetInputFormat("org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat");
		storage_descriptor.SetOutputFormat("org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat");
		parameters.emplace("classification", "avro");
		break;
	}
	storage_descriptor.SetLocation(table.location);
	storage_descriptor.SetColumns(ToAwsColumns(table.columns));
	storage_descriptor.SetSerdeInfo(serde_info);
	storage_descriptor.SetCompressed(false);
	storage_descriptor.SetNumberOfBuckets(table.number_of_buckets);
	if (!table.bucket_columns.empty()) {
		storage_descriptor.SetBucketColumns(ToAwsValues(table.bucket_columns));
	}
	for (auto &sort_column : table.sort_columns) {
		Aws::Glue::Model::Order order;
		order.SetColumn(sort_column.name);
		// Glue's SortOrder is 1 for ascending, 0 for descending
		order.SetSortOrder(sort_column.sort_order == GlueSortOrder::DESCENDING ? 0 : 1);
		storage_descriptor.AddSortColumns(std::move(order));
	}
	parameters.emplace("EXTERNAL", "TRUE");
	// Mirror the table description in Parameters.comment: the comment lives in both locations so
	// readers of either see the same value.
	if (!table.description.empty()) {
		parameters.emplace("comment", table.description);
	}

	Aws::Glue::Model::TableInput table_input;
	table_input.SetName(table.name);
	table_input.SetTableType("EXTERNAL_TABLE");
	if (!table.description.empty()) {
		table_input.SetDescription(table.description);
	}
	table_input.SetStorageDescriptor(storage_descriptor);
	if (!table.partition_keys.empty()) {
		table_input.SetPartitionKeys(ToAwsColumns(table.partition_keys));
	}
	table_input.SetParameters(parameters);

	Aws::Glue::Model::CreateTableRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(table.schema_name);
	request.SetTableInput(table_input);
	auto outcome = client->CreateTable(request);
	if (!outcome.IsSuccess()) {
		if (IsAlreadyExists(outcome)) {
			return GlueCreateOutcome::ALREADY_EXISTED;
		}
		ThrowGlueError(outcome, StringUtil::Format("CreateTable '%s.%s' (location '%s')", table.schema_name, table.name,
		                                           table.location));
	}
	return GlueCreateOutcome::CREATED;
}

//! The parameters that mark a view as written by DuckDB
static void SetViewParameters(Aws::Map<Aws::String, Aws::String> &parameters, const GlueViewInfo &view) {
	parameters["duckdb_view"] = "true";
	parameters["duckdb_view_version"] = "1";
	// the database the unqualified names in the SQL belong to (the one the view is created in)
	parameters["duckdb_view_default_database"] = view.database_name;
	if (view.secure) {
		parameters["duckdb_view_secure"] = "true";
	} else {
		parameters.erase("duckdb_view_secure");
	}
	if (view.has_column_alias_list) {
		parameters["duckdb_view_column_alias_list"] = "true";
	} else {
		parameters.erase("duckdb_view_column_alias_list");
	}
}

//! Glue's (Hive's) two view fields: the SQL as written (shown) and the SQL with every table as db.t (executed)
static void SetViewDefinition(Aws::Glue::Model::TableInput &table_input, const GlueViewInfo &view) {
	table_input.SetTableType("VIRTUAL_VIEW");
	table_input.SetViewOriginalText(view.sql);
	table_input.SetViewExpandedText(view.expanded_sql);
	Aws::Glue::Model::StorageDescriptor storage_descriptor;
	if (!view.columns.empty()) {
		storage_descriptor.SetColumns(ToAwsColumns(view.columns));
	}
	// Spark's Glue client and Trino fail without a SerdeInfo; an empty Location makes Spark refuse the view
	storage_descriptor.SetSerdeInfo(Aws::Glue::Model::SerDeInfo());
	storage_descriptor.SetLocation("");
	table_input.SetStorageDescriptor(storage_descriptor);
}

static Aws::Glue::Model::TableInput ToViewTableInput(const GlueViewInfo &view) {
	Aws::Glue::Model::TableInput table_input;
	table_input.SetName(view.name);
	SetViewDefinition(table_input, view);
	Aws::Map<Aws::String, Aws::String> parameters;
	SetViewParameters(parameters, view);
	table_input.SetParameters(parameters);
	return table_input;
}

static void UpdateGlueTable(const std::shared_ptr<Aws::Glue::GlueClient> &client, GlueCatalog &catalog,
                            const GlueTableInfo &bound,
                            const std::function<void(Aws::Glue::Model::TableInput &)> &modify,
                            bool skip_archive = false);

GlueCreateOutcome GlueAPI::CreateView(ClientContext &context, GlueCatalog &catalog, const GlueViewInfo &view) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "CreateView");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);

	Aws::Glue::Model::CreateTableRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(view.database_name);
	request.SetTableInput(ToViewTableInput(view));
	auto outcome = client->CreateTable(request);
	if (!outcome.IsSuccess()) {
		if (IsAlreadyExists(outcome)) {
			return GlueCreateOutcome::ALREADY_EXISTED;
		}
		ThrowGlueError(outcome, StringUtil::Format("CreateView '%s.%s'", view.database_name, view.name));
	}
	return GlueCreateOutcome::CREATED;
}

void GlueAPI::UpdateView(ClientContext &context, GlueCatalog &catalog, const GlueViewInfo &view,
                         const GlueTableInfo &bound) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdateView");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	// CREATE OR REPLACE keeps what is not the definition: the description, owner and parameters other engines or
	// users set stay, the SQL, the columns and our own parameters are replaced
	UpdateGlueTable(client, catalog, bound, [&](Aws::Glue::Model::TableInput &table_input) {
		SetViewDefinition(table_input, view);
		auto parameters = table_input.GetParameters();
		SetViewParameters(parameters, view);
		table_input.SetParameters(parameters);
	});
}

//! UpdateTable replaces the whole definition: build the TableInput from the Table 'bound' was fetched as, let
//! 'modify' change it, and send it back. With 'skip_archive' Glue keeps no version of the definition it replaces.
static void UpdateGlueTable(const std::shared_ptr<Aws::Glue::GlueClient> &client, GlueCatalog &catalog,
                            const GlueTableInfo &bound,
                            const std::function<void(Aws::Glue::Model::TableInput &)> &modify, bool skip_archive) {
	auto &table = FetchedTable(bound);

	Aws::Glue::Model::TableInput table_input;
	table_input.SetName(table.GetName());
	if (table.DescriptionHasBeenSet()) {
		table_input.SetDescription(table.GetDescription());
	}
	if (table.OwnerHasBeenSet()) {
		table_input.SetOwner(table.GetOwner());
	}
	if (table.LastAccessTimeHasBeenSet()) {
		table_input.SetLastAccessTime(table.GetLastAccessTime());
	}
	if (table.LastAnalyzedTimeHasBeenSet()) {
		table_input.SetLastAnalyzedTime(table.GetLastAnalyzedTime());
	}
	if (table.RetentionHasBeenSet()) {
		table_input.SetRetention(table.GetRetention());
	}
	if (table.PartitionKeysHasBeenSet()) {
		table_input.SetPartitionKeys(table.GetPartitionKeys());
	}
	if (table.ViewOriginalTextHasBeenSet()) {
		table_input.SetViewOriginalText(table.GetViewOriginalText());
	}
	if (table.ViewExpandedTextHasBeenSet()) {
		table_input.SetViewExpandedText(table.GetViewExpandedText());
	}
	if (table.TableTypeHasBeenSet()) {
		table_input.SetTableType(table.GetTableType());
	}
	if (table.ParametersHasBeenSet()) {
		table_input.SetParameters(table.GetParameters());
	}
	if (table.TargetTableHasBeenSet()) {
		table_input.SetTargetTable(table.GetTargetTable());
	}
	table_input.SetStorageDescriptor(table.GetStorageDescriptor());
	modify(table_input);

	Aws::Glue::Model::UpdateTableRequest update_request;
	SetCatalogId(update_request, catalog);
	update_request.SetDatabaseName(bound.schema_name);
	update_request.SetTableInput(table_input);
	// Glue refuses the update if the table changed since it was fetched, instead of overwriting that change
	if (table.VersionIdHasBeenSet()) {
		update_request.SetVersionId(table.GetVersionId());
	}
	if (skip_archive) {
		update_request.SetSkipArchive(true);
	}
	auto update_outcome = client->UpdateTable(update_request);
	if (!update_outcome.IsSuccess()) {
		if (update_outcome.GetError().GetErrorType() == Aws::Glue::GlueErrors::CONCURRENT_MODIFICATION) {
			throw TransactionException("Glue table \"%s.%s\" was changed by another client since it was read, run "
			                           "the statement again",
			                           bound.schema_name, bound.name);
		}
		ThrowGlueError(update_outcome, StringUtil::Format("UpdateTable '%s.%s'", bound.schema_name, bound.name));
	}
}

void GlueAPI::UpdateTableColumns(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
                                 const vector<GlueColumn> &columns) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdateTable");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	UpdateGlueTable(client, catalog, bound, [&](Aws::Glue::Model::TableInput &table_input) {
		auto storage_descriptor = table_input.GetStorageDescriptor();
		storage_descriptor.SetColumns(ToAwsColumns(columns));
		table_input.SetStorageDescriptor(storage_descriptor);
	});
}

void GlueAPI::UpdateTablePartitionKeys(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
                                       const vector<GlueColumn> &partition_keys) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdateTable");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	UpdateGlueTable(client, catalog, bound, [&](Aws::Glue::Model::TableInput &table_input) {
		table_input.SetPartitionKeys(ToAwsColumns(partition_keys));
	});
}

void GlueAPI::UpdateTableDescription(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
                                     const string &description) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdateTable");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	UpdateGlueTable(client, catalog, bound, [&](Aws::Glue::Model::TableInput &table_input) {
		// Glue has no explicit "unset Description"; set it to the given value (empty clears it on the next GetTable)
		table_input.SetDescription(description);
		// Mirror the description in Parameters.comment: the comment lives in both locations
		auto parameters = table_input.GetParameters();
		if (description.empty()) {
			parameters.erase("comment");
		} else {
			parameters["comment"] = description;
		}
		table_input.SetParameters(parameters);
	});
}

void GlueAPI::SetTableLocation(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
                               const string &location) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdateTable");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	UpdateGlueTable(client, catalog, bound, [&](Aws::Glue::Model::TableInput &table_input) {
		auto storage_descriptor = table_input.GetStorageDescriptor();
		storage_descriptor.SetLocation(location);
		table_input.SetStorageDescriptor(storage_descriptor);
		// the statistics count the files at the old location
		auto parameters = ToStdMap(table_input.GetParameters());
		GlueBasicStatistics::RemoveFrom(parameters);
		table_input.SetParameters(ToAwsMap(parameters));
	});
}

//! Fetch the table and send it back with the parameters 'modify' changes (nothing is sent when it returns false);
//! fetched again when another client changed the table in between. False when every attempt lost to such a change.
//! Keeps no table version: Glue allows 100,000 per table, and one per INSERT would use them up, after which every
//! UpdateTable of the table fails, the DDL of other engines included.
static bool UpdateTableParametersWithRetry(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                           const string &table_name,
                                           const std::function<bool(unordered_map<string, string> &)> &modify) {
	constexpr idx_t MAX_ATTEMPTS = 4;
	for (idx_t attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
		if (attempt > 0) {
			std::this_thread::sleep_for(std::chrono::milliseconds(100 << (2 * (attempt - 1))));
		}
		GlueTableInfo current;
		if (!GlueAPI::GetTable(context, catalog, database_name, table_name, current)) {
			return true;
		}
		auto parameters = ToStdMap(FetchedTable(current).GetParameters());
		if (!modify(parameters)) {
			return true;
		}
		GlueCallScope call_scope(context);
		auto client = GlueAPI::GetClient(context, catalog);
		try {
			UpdateGlueTable(
			    client, catalog, current,
			    [&](Aws::Glue::Model::TableInput &table_input) { table_input.SetParameters(ToAwsMap(parameters)); },
			    true);
			return true;
		} catch (TransactionException &) {
			// another client changed the table since it was fetched
		}
	}
	return false;
}

void GlueAPI::AddTableStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                 const string &table_name, const GlueBasicStatistics &statistics) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdateTable");
	auto added = UpdateTableParametersWithRetry(context, catalog, database_name, table_name,
	                                            [&](unordered_map<string, string> &parameters) {
		                                            GlueBasicStatistics total;
		                                            if (!GlueBasicStatistics::TryRead(parameters, total)) {
			                                            // unknown statistics stay unknown
			                                            return false;
		                                            }
		                                            if (total.TryAdd(statistics)) {
			                                            total.WriteTo(parameters);
		                                            } else {
			                                            // a count past 64 bits is not one
			                                            GlueBasicStatistics::RemoveFrom(parameters);
		                                            }
		                                            return true;
	                                            });
	if (!added) {
		RemoveTableStatistics(context, catalog, database_name, table_name);
	}
}

void GlueAPI::RemoveTableStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                    const string &table_name) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdateTable");
	auto removed = UpdateTableParametersWithRetry(
	    context, catalog, database_name, table_name,
	    [&](unordered_map<string, string> &parameters) { return GlueBasicStatistics::RemoveFrom(parameters); });
	if (!removed) {
		throw TransactionException("Glue table \"%s.%s\" kept being changed by another client, so its numRows, "
		                           "numFiles and totalSize could not be removed",
		                           database_name, table_name);
	}
}

void GlueAPI::UpdateTableParameters(ClientContext &context, GlueCatalog &catalog, const GlueTableInfo &bound,
                                    const vector<pair<string, string>> &set, const vector<string> &unset) {
	// Reached only through ALTER TABLE, which the binder refuses on a read-only attach before it gets here.
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	UpdateGlueTable(client, catalog, bound, [&](Aws::Glue::Model::TableInput &table_input) {
		auto parameters = table_input.GetParameters();
		for (auto &key : unset) {
			parameters.erase(key);
		}
		for (auto &entry : set) {
			parameters[entry.first] = entry.second;
		}
		table_input.SetParameters(parameters);
	});
}

static Aws::Glue::Model::DeleteTableOutcome RequestDeleteTable(Aws::Glue::GlueClient &client, GlueCatalog &catalog,
                                                               const string &database_name, const string &table_name) {
	Aws::Glue::Model::DeleteTableRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(database_name);
	request.SetName(table_name);
	return client.DeleteTable(request);
}

void GlueAPI::DeleteTable(ClientContext &context, const std::shared_ptr<Aws::Glue::GlueClient> &client,
                          GlueCatalog &catalog, const string &database_name, const string &table_name) {
	// no GlueHttpClientContextScope: the connection's HTTP parameters need its transaction, the database's do not
	auto outcome = RequestDeleteTable(*client, catalog, database_name, table_name);
	if (!outcome.IsSuccess() && !IsEntityNotFound(outcome)) {
		ThrowGlueError(outcome, StringUtil::Format("DeleteTable '%s.%s'", database_name, table_name));
	}
}

optional_idx GlueAPI::GetTableCreateTime(const std::shared_ptr<Aws::Glue::GlueClient> &client, GlueCatalog &catalog,
                                         const string &database_name, const string &table_name) {
	Aws::Glue::Model::GetTableRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(database_name);
	request.SetName(table_name);
	auto outcome = client->GetTable(request);
	if (!outcome.IsSuccess()) {
		if (IsEntityNotFound(outcome)) {
			return optional_idx();
		}
		ThrowGlueError(outcome, StringUtil::Format("GetTable '%s.%s'", database_name, table_name));
	}
	auto create_time_ms = ToTableInfo(outcome.GetResult().GetTable(), database_name).create_time_ms;
	return optional_idx(create_time_ms > 0 ? static_cast<idx_t>(create_time_ms) : idx_t(0));
}

void GlueAPI::DeleteTable(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                          const string &table_name) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "DeleteTable");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	auto outcome = RequestDeleteTable(*client, catalog, database_name, table_name);
	if (!outcome.IsSuccess()) {
		if (IsEntityNotFound(outcome)) {
			throw CatalogException("Table with name \"%s\" does not exist in Glue database \"%s\"", table_name,
			                       database_name);
		}
		ThrowGlueError(outcome, StringUtil::Format("DeleteTable '%s.%s'", database_name, table_name));
	}
}

} // namespace duckdb
