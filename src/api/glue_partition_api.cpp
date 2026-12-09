#include "api/glue_api_util.hpp"
#include "api/glue_http_client.hpp"
#include "api/glue_request_metrics.hpp"
#include "catalog/glue_transaction.hpp"
#include "core/hive_location.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_executor.hpp"

#include <chrono>
#include <functional>
#include <thread>

#include <aws/glue/model/BatchCreatePartitionRequest.h>
#include <aws/glue/model/BatchDeletePartitionRequest.h>
#include <aws/glue/model/BatchGetPartitionRequest.h>
#include <aws/glue/model/BatchUpdatePartitionRequest.h>
#include <aws/glue/model/GetPartitionRequest.h>
#include <aws/glue/model/GetPartitionsRequest.h>
#include <aws/glue/model/Segment.h>
#include <aws/glue/model/UpdatePartitionRequest.h>

namespace duckdb {

void GlueAPI::SetPartitionLocation(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                   const string &table_name, const GluePartitionDetails &partition,
                                   const string &location) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdatePartition");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	auto &fetched = FetchedPartition(partition, database_name, table_name);
	auto storage_descriptor = fetched.GetStorageDescriptor();
	storage_descriptor.SetLocation(location);
	Aws::Glue::Model::PartitionInput input;
	input.SetValues(fetched.GetValues());
	input.SetStorageDescriptor(storage_descriptor);
	// the statistics count the files at the old location
	auto parameters = ToStdMap(fetched.GetParameters());
	GlueBasicStatistics::RemoveFrom(parameters);
	input.SetParameters(ToAwsMap(parameters));
	Aws::Glue::Model::UpdatePartitionRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(database_name);
	request.SetTableName(table_name);
	request.SetPartitionValueList(ToAwsValues(partition.values));
	request.SetPartitionInput(input);
	auto outcome = client->UpdatePartition(request);
	if (!outcome.IsSuccess()) {
		ThrowGlueError(outcome, StringUtil::Format("UpdatePartition '%s.%s' [%s]", database_name, table_name,
		                                           PartitionValuesToString(partition.values)));
	}
}

bool GlueAPI::GetPartition(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                           const string &table_name, const vector<string> &values, GluePartitionDetails &result,
                           string *raw_json) {
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	Aws::Glue::Model::GetPartitionRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(database_name);
	request.SetTableName(table_name);
	request.SetPartitionValues(ToAwsValues(values));
	auto outcome = client->GetPartition(request);
	if (!outcome.IsSuccess()) {
		if (IsEntityNotFound(outcome)) {
			return false;
		}
		ThrowGlueError(outcome, StringUtil::Format("GetPartition '%s.%s' [%s]", database_name, table_name,
		                                           PartitionValuesToString(values)));
	}
	auto &partition = outcome.GetResult().GetPartition();
	result.values.clear();
	for (auto &value : partition.GetValues()) {
		result.values.push_back(ToStdString(value));
	}
	auto &storage_descriptor = partition.GetStorageDescriptor();
	result.location = ToStdString(storage_descriptor.GetLocation());
	result.input_format = ToStdString(storage_descriptor.GetInputFormat());
	result.serde_library = ToStdString(storage_descriptor.GetSerdeInfo().GetSerializationLibrary());
	result.serde_parameters = ToStdMap(storage_descriptor.GetSerdeInfo().GetParameters());
	result.partition_columns = ToColumns(storage_descriptor.GetColumns());
	result.parameters = ToStdMap(partition.GetParameters());
	result.fetched = make_shared_ptr<const GlueFetchedPartition>(partition);
	if (raw_json) {
		*raw_json = ToStdString(partition.Jsonize().View().WriteReadable());
	}
	return true;
}

//! Errors of single partitions in a BatchCreatePartition or BatchDeletePartition response that may pass when the
//! partition is sent again
static bool IsTransientPartitionError(const string &code) {
	return code == "ThrottlingException" || code == "InternalServiceException" || code == "OperationTimeoutException" ||
	       code == "ConcurrentModificationException";
}

static Aws::Vector<Aws::Glue::Model::PartitionValueList> ToPartitionValueLists(const vector<vector<string>> &partitions,
                                                                               idx_t offset, idx_t count) {
	Aws::Vector<Aws::Glue::Model::PartitionValueList> lists;
	for (idx_t i = offset; i < offset + count; i++) {
		Aws::Glue::Model::PartitionValueList list;
		list.SetValues(ToAwsValues(partitions[i]));
		lists.push_back(std::move(list));
	}
	return lists;
}

static vector<string> ToStdValues(const Aws::Vector<Aws::String> &values) {
	vector<string> result;
	for (auto &value : values) {
		result.push_back(ToStdString(value));
	}
	return result;
}

//! The partitions among 'partitions' that exist (BatchGetPartition)
static vector<Aws::Glue::Model::Partition> BatchGetPartitions(Aws::Glue::GlueClient &client, GlueCatalog &catalog,
                                                              const string &database_name, const string &table_name,
                                                              const vector<vector<string>> &partitions) {
	vector<Aws::Glue::Model::Partition> existing;
	// BatchGetPartition takes at most 1000 partitions per call, and may leave some unprocessed when throttled. Only
	// calls that process none count as failed attempts.
	constexpr idx_t BATCH_SIZE = 1000;
	constexpr idx_t MAX_ATTEMPTS = 4;
	for (idx_t offset = 0; offset < partitions.size(); offset += BATCH_SIZE) {
		auto keys = ToPartitionValueLists(partitions, offset, MinValue<idx_t>(BATCH_SIZE, partitions.size() - offset));
		for (idx_t attempt = 0; !keys.empty();) {
			if (attempt == MAX_ATTEMPTS) {
				throw IOException("Glue BatchGetPartition '%s.%s' left %llu partitions unprocessed after %llu attempts",
				                  database_name, table_name, keys.size(), MAX_ATTEMPTS);
			}
			if (attempt > 0) {
				std::this_thread::sleep_for(std::chrono::milliseconds(100 << (2 * (attempt - 1))));
			}
			Aws::Glue::Model::BatchGetPartitionRequest request;
			SetCatalogId(request, catalog);
			request.SetDatabaseName(database_name);
			request.SetTableName(table_name);
			request.SetPartitionsToGet(keys);
			auto outcome = client.BatchGetPartition(request);
			if (!outcome.IsSuccess()) {
				ThrowGlueError(outcome, StringUtil::Format("BatchGetPartition '%s.%s'", database_name, table_name));
			}
			for (auto &partition : outcome.GetResult().GetPartitions()) {
				existing.push_back(partition);
			}
			auto unprocessed = outcome.GetResult().GetUnprocessedKeys();
			attempt = unprocessed.size() < keys.size() ? 0 : attempt + 1;
			keys = std::move(unprocessed);
		}
	}
	return existing;
}

map<vector<string>, string> GlueAPI::PartitionLocations(ClientContext &context, GlueCatalog &catalog,
                                                        const string &database_name, const string &table_name,
                                                        const vector<vector<string>> &partitions) {
	map<vector<string>, string> existing;
	if (partitions.empty()) {
		return existing;
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	for (auto &partition : BatchGetPartitions(*client, catalog, database_name, table_name, partitions)) {
		existing.emplace(ToStdValues(partition.GetValues()),
		                 ToStdString(partition.GetStorageDescriptor().GetLocation()));
	}
	return existing;
}

//! Rewrite the parameters of those of 'partitions' that exist and that 'modify' changes (BatchUpdatePartition, which
//! replaces the whole partition: everything else is sent back as fetched)
static void UpdatePartitionParameters(
    Aws::Glue::GlueClient &client, GlueCatalog &catalog, const string &database_name, const string &table_name,
    const vector<vector<string>> &partitions,
    const std::function<bool(const Aws::Glue::Model::Partition &, unordered_map<string, string> &)> &modify) {
	Aws::Vector<Aws::Glue::Model::BatchUpdatePartitionRequestEntry> updates;
	for (auto &partition : BatchGetPartitions(client, catalog, database_name, table_name, partitions)) {
		auto parameters = ToStdMap(partition.GetParameters());
		if (!modify(partition, parameters)) {
			continue;
		}
		Aws::Glue::Model::PartitionInput update;
		update.SetValues(partition.GetValues());
		update.SetStorageDescriptor(partition.GetStorageDescriptor());
		update.SetParameters(ToAwsMap(parameters));
		if (partition.LastAccessTimeHasBeenSet()) {
			update.SetLastAccessTime(partition.GetLastAccessTime());
		}
		if (partition.LastAnalyzedTimeHasBeenSet()) {
			update.SetLastAnalyzedTime(partition.GetLastAnalyzedTime());
		}
		Aws::Glue::Model::BatchUpdatePartitionRequestEntry entry;
		entry.SetPartitionValueList(partition.GetValues());
		entry.SetPartitionInput(std::move(update));
		updates.push_back(std::move(entry));
	}

	// BatchUpdatePartition accepts at most 100 partitions per call
	constexpr idx_t BATCH_SIZE = 100;
	for (idx_t offset = 0; offset < updates.size(); offset += BATCH_SIZE) {
		auto end = MinValue<idx_t>(offset + BATCH_SIZE, updates.size());
		Aws::Glue::Model::BatchUpdatePartitionRequest request;
		SetCatalogId(request, catalog);
		request.SetDatabaseName(database_name);
		request.SetTableName(table_name);
		request.SetEntries(Aws::Vector<Aws::Glue::Model::BatchUpdatePartitionRequestEntry>(
		    updates.begin() + NumericCast<int64_t>(offset), updates.begin() + NumericCast<int64_t>(end)));
		auto outcome = client.BatchUpdatePartition(request);
		if (!outcome.IsSuccess()) {
			ThrowGlueError(outcome, StringUtil::Format("BatchUpdatePartition '%s.%s'", database_name, table_name));
		}
		for (auto &error : outcome.GetResult().GetErrors()) {
			throw IOException("Glue BatchUpdatePartition '%s.%s' failed for partition [%s]: %s: %s", database_name,
			                  table_name, PartitionValuesToString(ToStdValues(error.GetPartitionValueList())),
			                  ToStdString(error.GetErrorDetail().GetErrorCode()),
			                  ToStdString(error.GetErrorDetail().GetErrorMessage()));
		}
	}
}

void GlueAPI::AddPartitionStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                     const string &table_name, const vector<GluePartitionStatistics> &partitions) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "BatchUpdatePartition");
	map<vector<string>, reference<const GluePartitionStatistics>> written;
	vector<vector<string>> values;
	for (auto &partition : partitions) {
		if (written.emplace(partition.values, partition).second) {
			values.push_back(partition.values);
		}
	}
	if (values.empty()) {
		return;
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	UpdatePartitionParameters(
	    *client, catalog, database_name, table_name, values,
	    [&](const Aws::Glue::Model::Partition &partition, unordered_map<string, string> &parameters) {
		    auto entry = written.find(ToStdValues(partition.GetValues()));
		    if (entry == written.end()) {
			    return false;
		    }
		    auto &input = entry->second.get();
		    // files written to another directory than the partition's are not its files
		    auto location = ToStdString(partition.GetStorageDescriptor().GetLocation());
		    if (!input.statistics || ComparableLocation(location) != ComparableLocation(input.location)) {
			    return GlueBasicStatistics::RemoveFrom(parameters);
		    }
		    GlueBasicStatistics statistics;
		    if (!input.created && !GlueBasicStatistics::TryRead(parameters, statistics)) {
			    // unknown statistics stay unknown
			    return false;
		    }
		    if (!statistics.TryAdd(*input.statistics)) {
			    // a count past 64 bits is not one
			    return GlueBasicStatistics::RemoveFrom(parameters);
		    }
		    statistics.WriteTo(parameters);
		    return true;
	    });
}

void GlueAPI::RemovePartitionStatistics(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                        const string &table_name, const vector<vector<string>> &partitions) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "BatchUpdatePartition");
	if (partitions.empty()) {
		return;
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	UpdatePartitionParameters(*client, catalog, database_name, table_name, partitions,
	                          [&](const Aws::Glue::Model::Partition &, unordered_map<string, string> &parameters) {
		                          return GlueBasicStatistics::RemoveFrom(parameters);
	                          });
}

set<vector<string>> GlueAPI::ExistingPartitions(ClientContext &context, GlueCatalog &catalog,
                                                const string &database_name, const string &table_name,
                                                const vector<vector<string>> &partitions) {
	set<vector<string>> existing;
	for (auto &entry : PartitionLocations(context, catalog, database_name, table_name, partitions)) {
		existing.insert(entry.first);
	}
	return existing;
}

set<vector<string>> GlueAPI::BatchDeletePartitions(ClientContext &context, GlueCatalog &catalog,
                                                   const string &database_name, const string &table_name,
                                                   const vector<vector<string>> &partitions) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "BatchDeletePartition");
	set<vector<string>> not_found;
	if (partitions.empty()) {
		return not_found;
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	// BatchDeletePartition accepts at most 25 partitions per call. As for BatchCreatePartition, the SDK retries a
	// failed request, not the single partitions a successful response refuses, so those are sent again here when the
	// error may pass.
	constexpr idx_t BATCH_SIZE = 25;
	constexpr idx_t MAX_ATTEMPTS = 4;
	for (idx_t offset = 0; offset < partitions.size(); offset += BATCH_SIZE) {
		vector<vector<string>> pending(
		    partitions.begin() + NumericCast<int64_t>(offset),
		    partitions.begin() + NumericCast<int64_t>(MinValue<idx_t>(offset + BATCH_SIZE, partitions.size())));
		for (idx_t attempt = 0; !pending.empty(); attempt++) {
			if (attempt > 0) {
				std::this_thread::sleep_for(std::chrono::milliseconds(100 << (2 * (attempt - 1))));
			}
			Aws::Glue::Model::BatchDeletePartitionRequest request;
			SetCatalogId(request, catalog);
			request.SetDatabaseName(database_name);
			request.SetTableName(table_name);
			request.SetPartitionsToDelete(ToPartitionValueLists(pending, 0, pending.size()));
			auto outcome = client->BatchDeletePartition(request);
			if (!outcome.IsSuccess()) {
				ThrowGlueError(outcome, StringUtil::Format("BatchDeletePartition '%s.%s'", database_name, table_name));
			}
			pending.clear();
			for (auto &error : outcome.GetResult().GetErrors()) {
				auto values = ToStdValues(error.GetPartitionValues());
				auto code = ToStdString(error.GetErrorDetail().GetErrorCode());
				if (code == "EntityNotFoundException") {
					not_found.insert(std::move(values));
					continue;
				}
				if (!IsTransientPartitionError(code) || attempt + 1 == MAX_ATTEMPTS) {
					throw IOException("Glue BatchDeletePartition '%s.%s' failed for partition [%s]: %s: %s",
					                  database_name, table_name, PartitionValuesToString(values), code,
					                  ToStdString(error.GetErrorDetail().GetErrorMessage()));
				}
				pending.push_back(std::move(values));
			}
		}
	}
	return not_found;
}

string GlueAPI::RenamePartition(ClientContext &context, GlueCatalog &catalog, const string &database_name,
                                const string &table_name, const GluePartitionDetails &partition,
                                const vector<string> &new_values) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "UpdatePartition");
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	auto &fetched = FetchedPartition(partition, database_name, table_name);

	Aws::Glue::Model::PartitionInput input;
	input.SetValues(ToAwsValues(new_values));
	input.SetStorageDescriptor(fetched.GetStorageDescriptor());
	input.SetParameters(fetched.GetParameters());
	Aws::Glue::Model::UpdatePartitionRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(database_name);
	request.SetTableName(table_name);
	request.SetPartitionValueList(ToAwsValues(partition.values));
	request.SetPartitionInput(input);
	auto outcome = client->UpdatePartition(request);
	if (!outcome.IsSuccess()) {
		ThrowGlueError(outcome, StringUtil::Format("UpdatePartition '%s.%s' [%s] -> [%s]", database_name, table_name,
		                                           PartitionValuesToString(partition.values),
		                                           PartitionValuesToString(new_values)));
	}
	return partition.location;
}

//! The partitions Glue returns per request. 1000 is the maximum the API allows.
static constexpr int GLUE_PARTITIONS_PAGE_SIZE = 1000;
//! The requests to run at the same time when the catalog is AWS and the setting leaves the choice open
static constexpr idx_t GLUE_DEFAULT_PARTITION_SEGMENTS = 8;
//! The maximum Glue accepts for Segment::TotalSegments
static constexpr idx_t GLUE_MAX_PARTITION_SEGMENTS = 10;

//! One GetPartitions request for segment 'segment_number' of a table (the whole table when 'total_segments' is 1):
//! appends the page at 'next_token' to 'result' and returns the token of the next page, empty after the last one
static Aws::String FetchPartitionPage(Aws::Glue::GlueClient &client, const GlueCatalog &catalog,
                                      const string &database_name, const string &table_name, const string &expression,
                                      int segment_number, int total_segments, const Aws::String &next_token,
                                      string &rejected_reason, vector<GluePartitionInfo> &result) {
	Aws::Glue::Model::GetPartitionsRequest request;
	SetCatalogId(request, catalog);
	request.SetDatabaseName(database_name);
	request.SetTableName(table_name);
	request.SetMaxResults(GLUE_PARTITIONS_PAGE_SIZE);
	if (total_segments > 1) {
		Aws::Glue::Model::Segment segment;
		segment.SetSegmentNumber(segment_number);
		segment.SetTotalSegments(total_segments);
		request.SetSegment(segment);
	}
	if (!expression.empty()) {
		request.SetExpression(expression);
	}
	if (!next_token.empty()) {
		request.SetNextToken(next_token);
	}
	auto outcome = client.GetPartitions(request);
	if (!outcome.IsSuccess()) {
		auto error_type = outcome.GetError().GetErrorType();
		// InvalidInput: Glue cannot parse the expression. InvalidState: a partition holds a value that does not match
		// the key's type, such as 'abc' on an int key, so Glue cannot compare it. Neither one is a failed request:
		// the caller fetches the table again without the expression
		if (!expression.empty() && (error_type == Aws::Glue::GlueErrors::INVALID_INPUT ||
		                            error_type == Aws::Glue::GlueErrors::INVALID_STATE)) {
			rejected_reason = StringUtil::Format("%s (%s)", ToStdString(outcome.GetError().GetMessage()),
			                                     ToStdString(outcome.GetError().GetExceptionName()));
			return Aws::String();
		}
		ThrowGlueError(outcome, StringUtil::Format("GetPartitions '%s.%s'%s", database_name, table_name,
		                                           expression.empty() ? "" : " (" + expression + ")"));
	}
	auto &partitions = outcome.GetResult();
	for (auto &partition : partitions.GetPartitions()) {
		GluePartitionInfo info;
		for (auto &value : partition.GetValues()) {
			info.values.push_back(ToStdString(value));
		}
		auto &storage_descriptor = partition.GetStorageDescriptor();
		info.location = ToStdString(storage_descriptor.GetLocation());
		info.input_format = ToStdString(storage_descriptor.GetInputFormat());
		info.serde_library = ToStdString(storage_descriptor.GetSerdeInfo().GetSerializationLibrary());
		info.serde_parameters = ToStdMap(storage_descriptor.GetSerdeInfo().GetParameters());
		info.partition_columns = ToColumns(storage_descriptor.GetColumns());
		result.push_back(std::move(info));
	}
	return partitions.GetNextToken();
}

namespace {

//! The partitions of one segment of a table
struct PartitionSegment {
	PartitionSegment(GluePartitionLoad &table, int number) : table(table), number(number) {
	}

	GluePartitionLoad &table;
	int number;
	vector<GluePartitionInfo> partitions;
	//! Set once the last page was fetched
	bool complete = false;
};

//! What the tasks of one TaskExecutor share
struct PartitionFetchState {
	PartitionFetchState(Aws::Glue::GlueClient &client, const GlueCatalog &catalog, int total_segments,
	                    string injected_error)
	    : client(client), catalog(catalog), total_segments(total_segments), injected_error(std::move(injected_error)) {
	}

	Aws::Glue::GlueClient &client;
	const GlueCatalog &catalog;
	int total_segments;
	//! glue_debug_fail_partition_loads: the AWS error each request fails with before it is sent, or empty
	string injected_error;
	//! Guards the error and throttled fields of the tables
	mutex lock;
};

//! Pages through one segment. A failed request throws, which makes the executor drop the tasks that have not started;
//! a task already paging stops before its next request, leaving its segment incomplete.
class FetchPartitionSegmentTask : public BaseExecutorTask {
public:
	FetchPartitionSegmentTask(TaskExecutor &executor, ClientContext &context, PartitionFetchState &state,
	                          PartitionSegment &segment)
	    : BaseExecutorTask(executor), context(context), state(state), segment(segment) {
	}

	void ExecuteTask() override {
		// thread local: without it a worker's requests use the database level HTTP settings and stay out of this
		// connection's HTTP log
		GlueHttpClientContextScope http_scope(context);
		Aws::String next_token;
		do {
			if (executor.HasError()) {
				return;
			}
			if (context.IsInterrupted()) {
				throw InterruptException();
			}
			string rejected_reason;
			try {
				next_token = FetchPage(next_token, rejected_reason);
			} catch (GlueException &ex) {
				lock_guard<mutex> guard(state.lock);
				if (!segment.table.error.HasError()) {
					segment.table.error = ErrorData(ex);
					segment.table.throttled = ex.throttled;
				}
				throw;
			}
			if (!rejected_reason.empty()) {
				// not a failed request: the table is fetched again without the expression. Only the reason is
				// logged, by the first segment to be refused, so the table carries the plain fact
				lock_guard<mutex> guard(state.lock);
				if (!segment.table.expression_rejected) {
					segment.table.expression_rejected = true;
					DUCKDB_LOG_WARNING(context, "Glue refused the partition filter '%s' of '%s.%s': %s",
					                   segment.table.expression, segment.table.database_name, segment.table.table_name,
					                   rejected_reason);
				}
				return;
			}
		} while (!next_token.empty());
		segment.complete = true;
	}
	string TaskType() const override {
		return "FetchPartitionSegmentTask";
	}

private:
	Aws::String FetchPage(const Aws::String &next_token, string &rejected_reason) {
		if (!state.injected_error.empty()) {
			throw GlueException(StringUtil::Format("Glue GetPartitions '%s.%s' failed: injected by "
			                                       "glue_debug_fail_partition_loads (%s)",
			                                       segment.table.database_name, segment.table.table_name,
			                                       state.injected_error),
			                    false, state.injected_error == "ThrottlingException");
		}
		return FetchPartitionPage(state.client, state.catalog, segment.table.database_name, segment.table.table_name,
		                          segment.table.expression, segment.number, state.total_segments, next_token,
		                          rejected_reason, segment.partitions);
	}

private:
	ClientContext &context;
	PartitionFetchState &state;
	PartitionSegment &segment;
};

} // namespace

//! Runs the segments as tasks on DuckDB's async threads, a single one on this thread; the first error is returned
static ErrorData FetchPartitionSegments(ClientContext &context, PartitionFetchState &state,
                                        vector<unique_ptr<PartitionSegment>> &segments) {
	TaskExecutor executor(context, TaskSchedulerType::ASYNC);
	if (segments.size() == 1) {
		// one request chain: paged on this thread, as no other request could run meanwhile
		FetchPartitionSegmentTask task(executor, context, state, *segments[0]);
		try {
			task.ExecuteTask();
		} catch (std::exception &ex) {
			return ErrorData(ex);
		}
		return ErrorData();
	}
	vector<unique_ptr<BaseExecutorTask>> tasks;
	for (auto &segment : segments) {
		tasks.push_back(make_uniq<FetchPartitionSegmentTask>(executor, context, state, *segment));
	}
	try {
		executor.ScheduleTasks(std::move(tasks));
		executor.WorkOnTasks();
	} catch (std::exception &ex) {
		return ErrorData(ex);
	}
	return ErrorData();
}

//! The partitions of a table's segments, in segment order. A Glue compatible server that ignores Segment answers every
//! segment with the whole table: the values identify a partition, so one seen already is dropped
static vector<GluePartitionInfo> MergeSegments(vector<reference<PartitionSegment>> &segments) {
	vector<GluePartitionInfo> result;
	unordered_set<string> seen;
	for (auto &segment : segments) {
		for (auto &partition : segment.get().partitions) {
			if (segments.size() > 1 && !seen.insert(StringUtil::Join(partition.values, "\x1f")).second) {
				continue;
			}
			result.push_back(std::move(partition));
		}
	}
	return result;
}

//! The number of GetPartitions requests to run at the same time: the setting when it is given, otherwise one request
//! against a server given with ENDPOINT (moto ignores Segment and answers every segment with the whole table) and
//! GLUE_DEFAULT_PARTITION_SEGMENTS against AWS.
static int GetPartitionSegmentCount(ClientContext &context, const GlueCatalog &catalog) {
	idx_t segments = 0;
	Value setting;
	if (context.TryGetCurrentSetting("glue_get_partitions_segments", setting) && !setting.IsNull()) {
		segments = setting.GetValue<idx_t>();
	}
	if (segments == 0) {
		segments = catalog.options.endpoint.empty() ? GLUE_DEFAULT_PARTITION_SEGMENTS : 1;
	}
	if (segments > GLUE_MAX_PARTITION_SEGMENTS) {
		segments = GLUE_MAX_PARTITION_SEGMENTS;
	}
	return static_cast<int>(segments);
}

//! glue_debug_fail_partition_loads
static string DebugFailPartitionLoads(ClientContext &context) {
	Value setting;
	if (context.TryGetCurrentSetting("glue_debug_fail_partition_loads", setting) && !setting.IsNull()) {
		return setting.ToString();
	}
	return string();
}

//! Fills in the partitions of the tables whose requests all succeeded; returns the first error, an interrupt is thrown
static ErrorData FetchPartitionsOfTables(ClientContext &context, GlueCatalog &catalog,
                                         vector<GluePartitionLoad> &tables, string injected_error) {
	if (tables.empty()) {
		return ErrorData();
	}
	GlueCallScope call_scope(context);
	auto client = GlueAPI::GetClient(context, catalog);
	auto total_segments = GetPartitionSegmentCount(context, catalog);
	PartitionFetchState state(*client, catalog, total_segments, std::move(injected_error));
	vector<unique_ptr<PartitionSegment>> segments;
	for (auto &table : tables) {
		for (int segment = 0; segment < total_segments; segment++) {
			segments.push_back(make_uniq<PartitionSegment>(table, segment));
		}
	}
	// a failed request is kept on its table; the executor's error is the same one
	auto error = FetchPartitionSegments(context, state, segments);
	if (error.HasError() && error.Type() == ExceptionType::INTERRUPT) {
		error.Throw();
	}
	auto segments_per_table = NumericCast<idx_t>(total_segments);
	for (idx_t table_index = 0; table_index < tables.size(); table_index++) {
		vector<reference<PartitionSegment>> table_segments;
		bool complete = true;
		for (idx_t segment = 0; segment < segments_per_table; segment++) {
			auto &table_segment = *segments[table_index * segments_per_table + segment];
			complete = complete && table_segment.complete;
			table_segments.push_back(table_segment);
		}
		if (complete) {
			tables[table_index].partitions =
			    make_shared_ptr<const vector<GluePartitionInfo>>(MergeSegments(table_segments));
		}
	}
	return error;
}

void GlueAPI::GetPartitionsOfTables(ClientContext &context, GlueCatalog &catalog, vector<GluePartitionLoad> &tables) {
	FetchPartitionsOfTables(context, catalog, tables, DebugFailPartitionLoads(context));
}

vector<GluePartitionInfo> GlueAPI::GetPartitions(ClientContext &context, GlueCatalog &catalog,
                                                 const string &database_name, const string &table_name,
                                                 const string &expression, optional_ptr<bool> expression_rejected) {
	vector<GluePartitionLoad> tables(1);
	auto &table = tables[0];
	table.database_name = database_name;
	table.table_name = table_name;
	table.expression = expression;
	auto error = FetchPartitionsOfTables(context, catalog, tables, string());
	if (!table.partitions) {
		// before the errors: a refusal is not one of them, and another request of the table may have failed too
		if (table.expression_rejected && expression_rejected) {
			*expression_rejected = true;
			return vector<GluePartitionInfo>();
		}
		if (table.expression_rejected) {
			throw InvalidInputException("Glue GetPartitions '%s.%s' refused the expression '%s'", database_name,
			                            table_name, expression);
		}
		if (table.error.HasError()) {
			table.error.Throw();
		}
		error.Throw();
	}
	return *table.partitions;
}

//! glue_debug_fail_partition_registration, '<error code>:<index>': the partition at 'index' of a registration and
//! every one after it fail with the error code; a transient one fails the first attempt only
struct InjectedPartitionFailure {
	string code;
	idx_t from = 0;
	bool enabled = false;

	static InjectedPartitionFailure Parse(const string &text) {
		InjectedPartitionFailure result;
		if (text.empty()) {
			return result;
		}
		auto separator = text.find(':');
		if (separator == string::npos || separator == 0 ||
		    !Value(text.substr(separator + 1)).DefaultTryCastAs(LogicalType::UBIGINT)) {
			throw InvalidInputException("glue_debug_fail_partition_registration '%s' is not '<error code>:<index>'",
			                            text);
		}
		result.code = text.substr(0, separator);
		result.from = Value(text.substr(separator + 1)).DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
		result.enabled = true;
		return result;
	}
	static InjectedPartitionFailure FromSettings(ClientContext &context) {
		Value setting;
		if (!context.TryGetCurrentSetting("glue_debug_fail_partition_registration", setting) || setting.IsNull()) {
			return InjectedPartitionFailure();
		}
		return Parse(setting.ToString());
	}
	bool Fails(idx_t index, idx_t attempt) const {
		return enabled && index >= from && (attempt == 0 || !IsTransientPartitionError(code));
	}
};

void GlueAPI::CheckDebugFailPartitionRegistration(ClientContext &, SetScope, Value &parameter) {
	if (!parameter.IsNull()) {
		InjectedPartitionFailure::Parse(parameter.ToString());
	}
}

vector<GluePartitionInput> GlueAPI::BatchCreatePartitions(ClientContext &context, GlueCatalog &catalog,
                                                          const GlueTableInfo &table,
                                                          const vector<GluePartitionInput> &partitions) {
	GlueTransactionCache::InvalidateOnExit invalidate(context, catalog);
	CheckWritable(catalog, "BatchCreatePartition");
	vector<GluePartitionInput> already_existing;
	if (partitions.empty()) {
		return already_existing;
	}
	GlueCallScope call_scope(context);
	auto client = GetClient(context, catalog);
	auto injected = InjectedPartitionFailure::FromSettings(context);
	auto &database_name = table.schema_name;
	auto &table_name = table.name;

	// A partition carries its own StorageDescriptor: the table's, with the partition's location
	auto table_descriptor = FetchedTable(table).GetStorageDescriptor();

	// BatchCreatePartition accepts at most 100 partitions per call. The SDK retries a failed request, not the single
	// partitions a successful response refuses, so those are sent again here when the error may pass.
	constexpr idx_t BATCH_SIZE = 100;
	constexpr idx_t MAX_ATTEMPTS = 4;
	struct PartitionError {
		idx_t index;
		string code;
		string message;
	};
	for (idx_t offset = 0; offset < partitions.size(); offset += BATCH_SIZE) {
		vector<idx_t> pending;
		for (idx_t i = offset; i < MinValue<idx_t>(offset + BATCH_SIZE, partitions.size()); i++) {
			pending.push_back(i);
		}
		for (idx_t attempt = 0; !pending.empty(); attempt++) {
			if (attempt > 0) {
				std::this_thread::sleep_for(std::chrono::milliseconds(100 << (2 * (attempt - 1))));
			}
			// the partition values of each partition sent, to match the errors of the response to them
			map<vector<string>, idx_t> sent;
			vector<PartitionError> errors;
			Aws::Vector<Aws::Glue::Model::PartitionInput> inputs;
			for (auto index : pending) {
				auto &partition = partitions[index];
				if (injected.Fails(index, attempt)) {
					errors.push_back({index, injected.code, "injected by glue_debug_fail_partition_registration"});
					continue;
				}
				Aws::Glue::Model::PartitionInput input;
				input.SetValues(ToAwsValues(partition.values));
				auto descriptor = table_descriptor;
				descriptor.SetLocation(partition.location);
				input.SetStorageDescriptor(descriptor);
				inputs.push_back(std::move(input));
				sent.emplace(partition.values, index);
			}
			if (!inputs.empty()) {
				Aws::Glue::Model::BatchCreatePartitionRequest request;
				SetCatalogId(request, catalog);
				request.SetDatabaseName(database_name);
				request.SetTableName(table_name);
				request.SetPartitionInputList(inputs);
				auto outcome = client->BatchCreatePartition(request);
				if (!outcome.IsSuccess()) {
					ThrowGlueError(outcome,
					               StringUtil::Format("BatchCreatePartition '%s.%s'", database_name, table_name));
				}
				for (auto &error : outcome.GetResult().GetErrors()) {
					vector<string> values;
					for (auto &value : error.GetPartitionValues()) {
						values.push_back(ToStdString(value));
					}
					auto code = ToStdString(error.GetErrorDetail().GetErrorCode());
					auto message = ToStdString(error.GetErrorDetail().GetErrorMessage());
					auto entry = sent.find(values);
					if (entry == sent.end()) {
						throw IOException("Glue BatchCreatePartition '%s.%s' failed for partition [%s], which is not "
						                  "among the partitions sent: %s (%s)",
						                  database_name, table_name, PartitionValuesToString(values), message, code);
					}
					if (code == "AlreadyExistsException") {
						// appending to an existing partition, or to one registered elsewhere: the caller tells
						already_existing.push_back(partitions[entry->second]);
						continue;
					}
					errors.push_back({entry->second, code, message});
				}
			}
			pending.clear();
			for (auto &error : errors) {
				if (!IsTransientPartitionError(error.code) || attempt + 1 == MAX_ATTEMPTS) {
					throw IOException(
					    "Glue BatchCreatePartition '%s.%s' failed for partition [%s]: %s: %s", database_name,
					    table_name, PartitionValuesToString(partitions[error.index].values), error.code, error.message);
				}
				pending.push_back(error.index);
			}
		}
	}
	return already_existing;
}

} // namespace duckdb
