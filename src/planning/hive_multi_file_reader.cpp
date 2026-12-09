#include "planning/hive_multi_file_reader.hpp"
#include "planning/hive_partition_pruning.hpp"
#include "core/hive_location.hpp"
#include "planning/hive_query_cache.hpp"
#include "planning/stats/hive_stats.hpp"
#include "core/glue_log_types.hpp"
#include "catalog/glue_transaction.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/sql_export_helpers.hpp"
#include "catalog/glue_table.hpp"
#include "core/glue_types.hpp"
#include "functions/hive_reader_call.hpp"

namespace duckdb {

//! The scan info of the hive scan being bound on this thread. The reader is created by the bound function's own bind
//! (read_parquet, read_csv, read_json) through get_multi_file_reader, which only sees the TableFunction, and the
//! function_info slot of the JSON reader is taken by its multi-file wrapper: so the scan info is handed over here.
static thread_local shared_ptr<HiveScanInfo> *current_scan_info = nullptr;

struct HiveScanInfoScope {
	explicit HiveScanInfoScope(shared_ptr<HiveScanInfo> &info) {
		current_scan_info = &info;
	}
	~HiveScanInfoScope() {
		current_scan_info = nullptr;
	}
};

//===--------------------------------------------------------------------===//
// HiveScanInfo
//===--------------------------------------------------------------------===//
idx_t HiveScanInfo::GetPartitionKeyIndex(const string &name) const {
	for (idx_t i = 0; i < partition_keys.size(); i++) {
		if (StringUtil::CIEquals(partition_keys[i], name)) {
			return i;
		}
	}
	return DConstants::INVALID_INDEX;
}

bool HiveScanInfo::UsesGluePartitions() const {
	return !projection && !catalog_name.empty() && !partition_keys.empty();
}

shared_ptr<const vector<GluePartitionInfo>> HiveScanInfo::Partitions(ClientContext &context) const {
	if (projection) {
		DerivePartitions(context, vector<optional_ptr<const PartitionProjection::KeyFilter>>(partition_keys.size()));
	}
	annotated_lock_guard<annotated_mutex> guard(partitions_lock);
	if (!partitions) {
		if (UsesGluePartitions()) {
			GlueScanEvent event(Describe(), scan_id, "partitions");
			partitions = HiveQueryCache::Get(context)->Partitions().Get(context, *this);
			event.partitions = partitions->size();
			event.Finish();
			DUCKDB_LOG(context, GlueScanLogType, event);
		} else {
			// unpartitioned, or a hive_scan that was given none
			partitions = make_shared_ptr<const vector<GluePartitionInfo>>();
		}
	}
	return partitions;
}

vector<bool>
HiveScanInfo::DerivePartitions(ClientContext &context,
                               const vector<optional_ptr<const PartitionProjection::KeyFilter>> &filters) const {
	annotated_lock_guard<annotated_mutex> guard(partitions_lock);
	if (partitions) {
		return {};
	}
	// Athena ignores the registered partitions of such a table; the cap bounds what is derived
	Value max_partitions;
	idx_t cap = 100000;
	if (context.TryGetCurrentSetting("glue_projection_max_partitions", max_partitions) && !max_partitions.IsNull()) {
		cap = max_partitions.GetValue<idx_t>();
	}
	auto derived = projection->Derive(context, filters, cap);
	unfiltered_partitions = derived.unfiltered;
	partitions = make_shared_ptr<const vector<GluePartitionInfo>>(std::move(derived.partitions));
	return derived.narrowed;
}

idx_t HiveScanInfo::UnfilteredPartitions() const {
	annotated_lock_guard<annotated_mutex> guard(partitions_lock);
	return unfiltered_partitions;
}

//! The partitions a projected table's parameters describe, for EXPLAIN and the GlueScan log: nothing when their product
//! does not fit 64 bits, the saturated value is no count
static optional_idx ProjectedPartitionCount(const HiveScanInfo &info) {
	auto count = info.UnfilteredPartitions();
	if (count == NumericLimits<idx_t>::Maximum()) {
		return optional_idx();
	}
	return optional_idx(count);
}

bool HiveScanInfo::PartitionsLoaded() const {
	annotated_lock_guard<annotated_mutex> guard(partitions_lock);
	return partitions != nullptr;
}

void HiveScanInfo::SetPartitions(vector<GluePartitionInfo> partitions_p) {
	SetPartitions(make_shared_ptr<const vector<GluePartitionInfo>>(std::move(partitions_p)));
}

void HiveScanInfo::SetPartitions(shared_ptr<const vector<GluePartitionInfo>> partitions_p) {
	annotated_lock_guard<annotated_mutex> guard(partitions_lock);
	D_ASSERT(!partitions);
	partitions = std::move(partitions_p);
}

idx_t HiveScanInfo::GetPartitionIndexOfFile(const string &path) const {
	auto partition_index = FindPartitionIndexOfFile(path);
	if (!partition_index.IsValid()) {
		throw InternalException("Hive scan of '%s.%s': data file '%s' does not belong to any Glue partition",
		                        database_name, table_name, path);
	}
	return partition_index.GetIndex();
}

optional_idx HiveScanInfo::FindPartitionIndexOfFile(const string &path) const {
	lock_guard<mutex> guard(file_partitions_lock);
	auto entry = file_partitions.find(path);
	if (entry == file_partitions.end()) {
		return optional_idx();
	}
	return entry->second;
}

const GluePartitionInfo &HiveScanInfo::GetPartitionOfFile(const string &path) const {
	auto partition_index = GetPartitionIndexOfFile(path);
	annotated_lock_guard<annotated_mutex> guard(partitions_lock);
	// a file is attributed to a partition only after the partitions are loaded, and they are never replaced
	D_ASSERT(partitions);
	return (*partitions)[partition_index];
}

ErrorData HiveScanInfo::PartitionStorageMismatch(const GluePartitionInfo &partition) const {
	if (!this->table) {
		return ErrorData();
	}
	auto &table = this->table->Cast<GlueTable>().table_info;
	auto &input_format = partition.input_format.empty() ? table.input_format : partition.input_format;
	auto &serde_library = partition.serde_library.empty() ? table.serde_library : partition.serde_library;
	if (StringUtil::CIEquals(input_format, table.input_format) &&
	    StringUtil::CIEquals(serde_library, table.serde_library) &&
	    (partition.serde_library.empty() || partition.serde_parameters == table.serde_parameters)) {
		return ErrorData();
	}
	auto partition_storage = table;
	partition_storage.input_format = input_format;
	partition_storage.serde_library = serde_library;
	if (!partition.serde_library.empty()) {
		partition_storage.serde_parameters = partition.serde_parameters;
	}
	string stored_as;
	auto format = GlueTableFormat::Detect(partition_storage);
	if (!format.IsHive()) {
		stored_as = format.Describe(partition_storage);
	} else {
		try {
			auto partition_format = partition_storage.GetFileFormat();
			if (IsTextFileFormat(partition_format)) {
				partition_storage.CheckTextSerdeSupported(partition_format);
			}
			if (partition_format != file_format) {
				stored_as = HiveFileFormatToString(partition_format);
			} else if (partition_format == HiveFileFormat::CSV && partition_storage.GetCSVOptions() != csv_options) {
				stored_as = "csv with another dialect";
			} else if (partition_format == HiveFileFormat::JSON &&
			           partition_storage.GetJSONOptions().ignore_errors != json_options.ignore_errors) {
				stored_as = "json with other SerDe properties";
			}
		} catch (NotImplementedException &) {
			stored_as = "an unsupported format";
		}
	}
	// the names differ but read alike, e.g. the older parquet.hive.* classes of a Parquet table
	if (stored_as.empty()) {
		return ErrorData();
	}
	vector<string> spec;
	for (idx_t i = 0; i < partition_keys.size() && i < partition.values.size(); i++) {
		spec.push_back(partition_keys[i] + "=" + partition.values[i]);
	}
	return ErrorData(
	    ExceptionType::NOT_IMPLEMENTED,
	    StringUtil::Format("Partition [%s] of Hive table '%s' is stored as %s (InputFormat '%s', SerDe '%s'), but "
	                       "the table as %s (SerDe '%s'): partitions stored in a format other than the table's can "
	                       "not be read yet",
	                       StringUtil::Join(spec, ", "), Describe(), stored_as, input_format, serde_library,
	                       HiveFileFormatToString(file_format), table.serde_library));
}

void HiveScanInfo::VerifyConsistentPartitionSerDe(const GluePartitionInfo &partition) const {
	auto mismatch = PartitionStorageMismatch(partition);
	if (mismatch.HasError()) {
		mismatch.Throw();
	}
}

void HiveScanInfo::CheckPartitionColumns(ClientContext &context, const GluePartitionInfo &partition,
                                         const vector<idx_t> &column_indexes) const {
	if (partition.partition_columns.empty() || !this->table) {
		return;
	}
	auto &table_columns = this->table->Cast<GlueTable>().table_info.columns;
	for (auto column_index : column_indexes) {
		auto &name = names[column_index].GetIdentifierName();
		optional_ptr<const GlueColumn> partition_column;
		if (file_format == HiveFileFormat::CSV) {
			if (column_index < partition.partition_columns.size()) {
				partition_column = &partition.partition_columns[column_index];
			}
		} else {
			for (auto &column : partition.partition_columns) {
				if (StringUtil::CIEquals(column.name, name)) {
					partition_column = &column;
					break;
				}
			}
		}
		if (!partition_column) {
			continue;
		}
		LogicalType partition_type;
		try {
			partition_type = GlueTypes::ToLogicalType(StringUtil::Lower(partition_column->type));
		} catch (std::exception &) {
			// a type the extension can not map is left to the reader
			continue;
		}
		if (GlueTypes::CanReadPartitionTypeAs(context, partition_type, types[column_index])) {
			continue;
		}
		auto table_type =
		    column_index < table_columns.size() ? table_columns[column_index].type : types[column_index].ToString();
		vector<string> spec;
		for (idx_t i = 0; i < partition_keys.size() && i < partition.values.size(); i++) {
			spec.push_back(partition_keys[i] + "=" + partition.values[i]);
		}
		throw InvalidInputException("Partition [%s] of Hive table '%s' declares column '%s' as '%s', which can not be "
		                            "read as the table's column '%s' of type '%s': the table's columns changed after "
		                            "the partition was created",
		                            StringUtil::Join(spec, ", "), Describe(), partition_column->name,
		                            partition_column->type, name, table_type);
	}
}

string HiveScanInfo::Describe() const {
	if (database_name.empty()) {
		return table_name;
	}
	return database_name + "." + table_name;
}

bool HiveScanInfo::ReadsFooterStatistics() const {
	return file_format == HiveFileFormat::PARQUET && partition_keys.empty();
}

//! Glue tables only: a hive_scan root has no catalog, and no write through the extension clears its listing
static bool CacheListings(ClientContext &context, const HiveScanInfo &scan_info) {
	// a listing kept beyond the transaction may not have been made with the secret the file secret names
	if (scan_info.catalog_name.empty() || !scan_info.file_secret.empty()) {
		return false;
	}
	Value enabled;
	return context.TryGetCurrentSetting("glue_cache_listings", enabled) && !enabled.IsNull() &&
	       BooleanValue::Get(enabled);
}

//! Makes the open of 'file' read with the secret named 'file_secret', if any
static void CarryFileSecret(OpenFileInfo &file, const string &file_secret) {
	if (file_secret.empty()) {
		return;
	}
	// a copy: the listing the file comes from shares its extended info
	file.extended_info = file.extended_info ? make_shared_ptr<ExtendedOpenFileInfo>(*file.extended_info)
	                                        : make_shared_ptr<ExtendedOpenFileInfo>();
	file.extended_info->options[ExtendedOpenFileInfo::SECRET_OPTION] = Value(file_secret);
}

//! The data files below 'location', at any depth (like read_parquet on a directory)
static void ListDataFiles(ClientContext &context, bool cached, const string &location, const string &file_secret,
                          vector<OpenFileInfo> &files) {
	auto directory = location;
	StringUtil::RTrim(directory, "/");
	if (directory.empty()) {
		return;
	}
	auto prefix = directory + "/";
	vector<OpenFileInfo> listed;
	HiveQueryCache::Get(context)->ReadDirectoryListing(context, directory, cached,
	                                                   [&](MultiFileList &listing) { listed = listing.GetAllFiles(); });
	for (auto &file : listed) {
		if (!IsDataFile(file, prefix)) {
			continue;
		}
		CarryFileSecret(file, file_secret);
		files.push_back(std::move(file));
	}
}

//! Lists the data files of one partition location
class ListPartitionTask : public BaseExecutorTask {
public:
	ListPartitionTask(TaskExecutor &executor, ClientContext &context, bool cached, const string &location,
	                  vector<OpenFileInfo> &files)
	    : BaseExecutorTask(executor), context(context), cached(cached), location(location), files(files) {
	}

	//! without the file secret: AddFile carries it
	void ExecuteTask() override {
		ListDataFiles(context, cached, location, string(), files);
	}
	string TaskType() const override {
		return "ListPartitionTask";
	}

private:
	ClientContext &context;
	bool cached;
	const string &location;
	vector<OpenFileInfo> &files;
};

//===--------------------------------------------------------------------===//
// HiveMultiFileList
//===--------------------------------------------------------------------===//
HiveMultiFileList::HiveMultiFileList(ClientContext &context, shared_ptr<HiveScanInfo> scan_info_p,
                                     vector<idx_t> partition_indexes_p)
    : LazyMultiFileList(&context.GetContext()), client_context(context), scan_info(std::move(scan_info_p)),
      partition_indexes(make_shared_ptr<const vector<idx_t>>(std::move(partition_indexes_p))) {
}

HiveMultiFileList::HiveMultiFileList(ClientContext &context, shared_ptr<HiveScanInfo> scan_info_p)
    : LazyMultiFileList(&context.GetContext()), client_context(context), scan_info(std::move(scan_info_p)) {
}

HiveMultiFileList::~HiveMultiFileList() {
	if (next_job >= listing_jobs.size() || !listing_jobs[next_job].started) {
		return;
	}
	try {
		LogListing(true);
	} catch (std::exception &) {
		// the event is only a log entry, and a destructor must not throw
	}
}

void HiveMultiFileList::SetPathFilters(vector<shared_ptr<ExpressionFilter>> filters) {
	path_filters = std::move(filters);
}

class PathFilterEvaluator {
public:
	PathFilterEvaluator(ClientContext &context, const vector<shared_ptr<ExpressionFilter>> &filters_p)
	    : filters(filters_p) {
		for (auto &filter : filters) {
			executors.push_back(make_uniq<ExpressionExecutor>(context, *filter->expr));
		}
	}

	bool Matches(const string &path) {
		Value value(path);
		for (idx_t i = 0; i < filters.size(); i++) {
			if (!filters[i]->EvaluateWithConstant(*executors[i], value)) {
				return false;
			}
		}
		return true;
	}

private:
	const vector<shared_ptr<ExpressionFilter>> &filters;
	vector<unique_ptr<ExpressionExecutor>> executors;
};

shared_ptr<const vector<idx_t>> HiveMultiFileList::PartitionIndexes() const {
	annotated_lock_guard<annotated_mutex> guard(indexes_lock);
	if (!partition_indexes) {
		auto partitions = scan_info->Partitions(client_context);
		vector<idx_t> all;
		for (idx_t i = 0; i < partitions->size(); i++) {
			all.push_back(i);
		}
		partition_indexes = make_shared_ptr<const vector<idx_t>>(std::move(all));
	}
	return partition_indexes;
}

//! hive_partition_listing_threshold: the partitions read from which the table location is listed, when set
static optional_idx ListingThreshold(ClientContext &context) {
	Value setting;
	if (context.TryGetCurrentSetting("hive_partition_listing_threshold", setting) && !setting.IsNull()) {
		return setting.GetValue<idx_t>();
	}
	return optional_idx();
}

//! How many partition directories are listed at the same time when each partition gets its own listing
static idx_t PartitionsListedTogether(ClientContext &context) {
	return MaxValue<idx_t>(1, NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads()));
}

//! The keys S3 returns per ListObjectsV2 page
static constexpr idx_t S3_KEYS_PER_LIST_PAGE = 1000;
//! When the root and the partitions take as many rounds, how many times its requests the partitions must make for the
//! root to be listed
static constexpr idx_t ROOT_REQUESTS_SAVED = 10;

void HiveMultiFileList::PlanListings() const {
	if (planned) {
		return;
	}
	if (scan_info->partition_keys.empty()) {
		planned = true;
		listing_jobs.push_back(ListingJob {true, {}});
		return;
	}
	auto partitions = scan_info->Partitions(client_context);
	auto indexes = PartitionIndexes();
	planned = true;
	// the partitions below the table root can be listed together
	auto root = ComparableLocation(scan_info->root_location);
	vector<idx_t> below_root;
	vector<idx_t> elsewhere;
	for (auto partition_index : *indexes) {
		auto location = ComparableLocation((*partitions)[partition_index].location);
		// a location with an empty segment below the root ('t//p=x') holds files the root listing leaves out
		bool empty_segment = location.find("//", root.size() + 1) != string::npos;
		if (!root.empty() && location.size() > root.size() + 1 && StringUtil::StartsWith(location, root + "/") &&
		    !empty_segment) {
			below_root.push_back(partition_index);
		} else {
			elsewhere.push_back(partition_index);
		}
	}
	// The root's listing pages through every partition below it one page after another, while the partitions read are
	// listed together: list the root when that takes fewer rounds of requests, or as many rounds and a tenth of the
	// requests (on a one page root: ten partitions read). Each partition holds at least one file, so the partitions
	// below the root bound its pages from below. hive_partition_listing_threshold replaces this with a fixed count of
	// partitions read
	auto listed_together = PartitionsListedTogether(client_context);
	idx_t partitions_below_root = 0;
	for (auto &partition : *partitions) {
		auto location = partition.location;
		StringUtil::RTrim(location, "/");
		if (!root.empty() && location.size() > root.size() + 1 && StringUtil::StartsWith(location, root + "/")) {
			partitions_below_root++;
		}
	}
	if (scan_info->projection && partitions_below_root > 0) {
		// the derived partitions are only the ones the filters kept; the root holds every projected one, and with an
		// injected key whatever values were ever written, which no parameter bounds
		partitions_below_root = scan_info->projection->HasInjectedKey()
		                            ? NumericLimits<idx_t>::Maximum()
		                            : MaxValue<idx_t>(partitions_below_root, scan_info->UnfilteredPartitions());
	}
	// a ceiling that does not overflow: the unfiltered product saturates at the largest idx_t
	auto root_pages =
	    partitions_below_root / S3_KEYS_PER_LIST_PAGE + (partitions_below_root % S3_KEYS_PER_LIST_PAGE != 0 ? 1 : 0);
	auto partition_rounds = (below_root.size() + listed_together - 1) / listed_together;
	auto partition_requests = below_root.size();
	bool list_root;
	auto threshold = ListingThreshold(client_context);
	if (threshold.IsValid()) {
		list_root = below_root.size() >= threshold.GetIndex();
	} else {
		list_root = root_pages < partition_rounds ||
		            (root_pages == partition_rounds && partition_requests >= ROOT_REQUESTS_SAVED * root_pages);
	}
	vector<idx_t> separately;
	if (!below_root.empty() && list_root) {
		listing_jobs.push_back(ListingJob {true, std::move(below_root)});
	} else {
		separately = std::move(below_root);
	}
	separately.insert(separately.end(), elsewhere.begin(), elsewhere.end());
	// partitions that need their own listing go in batches, and each batch is listed in parallel
	for (idx_t start = 0; start < separately.size(); start += listed_together) {
		auto end = MinValue<idx_t>(start + listed_together, separately.size());
		listing_jobs.push_back(ListingJob {false, vector<idx_t>(separately.begin() + start, separately.begin() + end)});
	}
	GlueScanEvent event(scan_info->Describe(), scan_info->scan_id, "plan");
	event.partitions = scan_info->projection ? ProjectedPartitionCount(*scan_info) : optional_idx(partitions->size());
	event.partitions_read = indexes->size();
	event.listings = listing_jobs.size();
	event.detail = listing_jobs.empty() || !listing_jobs[0].root ? "partitions" : "root";
	DUCKDB_LOG(client_context, GlueScanLogType, event);
}

void HiveMultiFileList::BuildPartitionLocations() const {
	if (partition_locations_built) {
		return;
	}
	partition_locations_built = true;
	auto partitions = scan_info->Partitions(client_context);
	unordered_map<string, vector<idx_t>> partitions_by_location;
	for (idx_t i = 0; i < partitions->size(); i++) {
		auto location = ComparableLocation((*partitions)[i].location);
		if (location.empty()) {
			continue;
		}
		partition_by_location.emplace(location, i);
		partitions_by_location[location].push_back(i);
	}
	for (auto &entry : partitions_by_location) {
		if (entry.second.size() > 1) {
			auto first = entry.second[0];
			shared_locations.emplace(first, std::move(entry.second));
		}
	}
}

void HiveMultiFileList::ThrowIfLocationShared(idx_t owner, const unordered_set<idx_t> &reading) const {
	auto shared = shared_locations.find(owner);
	if (shared == shared_locations.end()) {
		return;
	}
	auto &sharing = shared->second;
	bool read = false;
	for (auto index : sharing) {
		read = read || reading.count(index) > 0;
	}
	if (!read) {
		return;
	}
	auto partitions = scan_info->Partitions(client_context);
	// Glue returns partitions in no fixed order (GetPartitions segments): name them in the order of their values
	vector<idx_t> named = sharing;
	std::sort(named.begin(), named.end(),
	          [&](idx_t a, idx_t b) { return (*partitions)[a].values < (*partitions)[b].values; });
	// a file would belong to one of the partitions here, while Hive engines read it once for each of them
	throw NotImplementedException("Partitions [%s] and [%s] of Hive table '%s' are registered at the same location "
	                              "'%s', which holds data files DuckDB can not read: register each partition at its "
	                              "own location",
	                              StringUtil::Join((*partitions)[named[0]].values, ", "),
	                              StringUtil::Join((*partitions)[named[1]].values, ", "), scan_info->Describe(),
	                              (*partitions)[owner].location);
}

optional_idx HiveMultiFileList::OwningPartition(const string &file_path, idx_t min_directory_size) const {
	auto path = ComparableLocation(file_path);
	auto separator = path.find_last_of('/');
	if (separator == string::npos) {
		return optional_idx();
	}
	auto directory = path.substr(0, separator);
	while (directory.size() >= min_directory_size) {
		auto entry = partition_by_location.find(directory);
		if (entry != partition_by_location.end()) {
			return optional_idx(entry->second);
		}
		auto parent = directory.find_last_of('/');
		if (parent == string::npos) {
			break;
		}
		directory = directory.substr(0, parent);
	}
	return optional_idx();
}

bool HiveMultiFileList::IsRootListedDataFile(const OpenFileInfo &file, const string &root_prefix,
                                             idx_t comparable_root_size,
                                             const vector<GluePartitionInfo> &partitions) const {
	auto owner = OwningPartition(file.path, comparable_root_size);
	return IsDataFile(file, owner.IsValid() ? partitions[owner.GetIndex()].location : root_prefix);
}

void HiveMultiFileList::ListPartitions(const vector<idx_t> &partition_indexes) const {
	auto partitions = scan_info->Partitions(client_context);
	vector<string> locations;
	for (auto partition_index : partition_indexes) {
		auto &partition = (*partitions)[partition_index];
		if (partition.values.size() != scan_info->partition_keys.size()) {
			throw InvalidInputException("Partition [%s] of Hive table '%s' has %d values but the table has %d "
			                            "partition keys",
			                            StringUtil::Join(partition.values, ", "), scan_info->Describe(),
			                            partition.values.size(), scan_info->partition_keys.size());
		}
		auto location = partition.location;
		StringUtil::RTrim(location, "/");
		locations.push_back(std::move(location));
	}
	// each listing costs at least one S3 round trip, so they run at the same time rather than one after another; the
	// first error stops the listings not yet started and is thrown
	vector<vector<OpenFileInfo>> listed(locations.size());
	auto cached = CacheListings(client_context, *scan_info);
	// as tasks on DuckDB's threads
	TaskExecutor executor(client_context);
	vector<unique_ptr<BaseExecutorTask>> tasks;
	for (idx_t i = 0; i < locations.size(); i++) {
		tasks.push_back(make_uniq<ListPartitionTask>(executor, client_context, cached, locations[i], listed[i]));
	}
	executor.ScheduleTasks(std::move(tasks));
	executor.WorkOnTasks();
	PathFilterEvaluator path_evaluator(client_context, path_filters);
	BuildPartitionLocations();
	unordered_set<idx_t> reading(partition_indexes.begin(), partition_indexes.end());
	lock_guard<mutex> guard(scan_info->file_partitions_lock);
	for (idx_t i = 0; i < locations.size(); i++) {
		auto comparable_size = ComparableLocation(locations[i]).size();
		for (auto &file : listed[i]) {
			if (!path_evaluator.Matches(file.path)) {
				continue;
			}
			// skip files of another partition registered at a location nested inside this one
			auto owner = OwningPartition(file.path, comparable_size);
			if (owner.IsValid() && owner.GetIndex() != partition_indexes[i]) {
				ThrowIfLocationShared(owner.GetIndex(), reading);
				continue;
			}
			ThrowIfLocationShared(partition_indexes[i], reading);
			AddFile(std::move(file), optional_idx(partition_indexes[i]));
		}
	}
}

void HiveMultiFileList::AddFile(OpenFileInfo file, optional_idx partition_index) const {
	if (!own_write_prefix.empty() &&
	    StringUtil::StartsWith(file.path.substr(file.path.find_last_of('/') + 1), own_write_prefix)) {
		return;
	}
	// Deduplicated per list: the scan info is shared with the copies of this list (the late materialization
	// optimizer copies the bind data) and with the list before partition pruning, which all list the same files
	if (!listed_files.insert(file.path).second) {
		return;
	}
	if (partition_index.IsValid()) {
		scan_info->file_partitions[file.path] = partition_index.GetIndex();
	}
	CarryFileSecret(file, scan_info->file_secret);
	expanded_files.push_back(std::move(file));
}

bool HiveMultiFileList::ListRootUntilFile(ListingJob &job) const {
	auto root = scan_info->root_location;
	StringUtil::RTrim(root, "/");
	if (root.empty()) {
		throw InvalidInputException("Hive table '%s' has no location", scan_info->Describe());
	}
	bool partitioned = !scan_info->partition_keys.empty();
	shared_ptr<const vector<GluePartitionInfo>> all;
	if (partitioned) {
		all = scan_info->Partitions(client_context);
		if (job.root_scan.current_file_idx == DConstants::INVALID_INDEX) {
			job.reading.clear();
			for (auto partition_index : job.partitions) {
				auto &partition = (*all)[partition_index];
				if (partition.values.size() != scan_info->partition_keys.size()) {
					throw InvalidInputException("Partition [%s] of Hive table '%s' has %d values but the table has "
					                            "%d partition keys",
					                            StringUtil::Join(partition.values, ", "), scan_info->Describe(),
					                            partition.values.size(), scan_info->partition_keys.size());
				}
				job.reading.insert(partition_index);
			}
		}
		BuildPartitionLocations();
	}
	auto root_prefix = root + "/";
	auto comparable_size = ComparableLocation(root).size() + 1;
	PathFilterEvaluator path_evaluator(client_context, path_filters);
	auto add_listed_file = [&](OpenFileInfo &file) {
		if (!partitioned) {
			if (IsDataFile(file, root_prefix) && path_evaluator.Matches(file.path)) {
				AddFile(std::move(file), optional_idx());
			}
			return;
		}
		if (!IsRootListedDataFile(file, root_prefix, comparable_size, *all) || !path_evaluator.Matches(file.path)) {
			return;
		}
		auto partition_index = OwningPartition(file.path, comparable_size);
		if (!partition_index.IsValid()) {
			return;
		}
		ThrowIfLocationShared(partition_index.GetIndex(), job.reading);
		if (!job.reading.count(partition_index.GetIndex())) {
			return;
		}
		lock_guard<mutex> guard(scan_info->file_partitions_lock);
		AddFile(std::move(file), partition_index);
	};
	// One recursive listing of the root: on S3 a flat ListObjectsV2 over the prefix, 1000 keys per request, each
	// request starting where the last one ended. It is read a page at a time rather than to the end, so the scan
	// reads the first file once its page is listed, and a scan that stops early does not list the rest of the table.
	// The listing is the query's (shared with the sample and other scans), and continues the pages they fetched.
	bool listing_done = false;
	auto files_before = expanded_files.size();
	HiveQueryCache::Get(client_context)
	    ->ReadDirectoryListing(client_context, root, CacheListings(client_context, *scan_info),
	                           [&](MultiFileList &listing) {
		                           auto &root_scan = job.root_scan;
		                           if (root_scan.current_file_idx == DConstants::INVALID_INDEX) {
			                           listing.InitializeScan(root_scan);
		                           }
		                           OpenFileInfo file;
		                           root_scan.scan_type = MultiFileListScanType::ALWAYS_FETCH;
		                           while (expanded_files.size() == files_before) {
			                           if (!listing.Scan(root_scan, file)) {
				                           listing_done = true;
				                           return;
			                           }
			                           add_listed_file(file);
		                           }
		                           // the rest of the page that held the file
		                           root_scan.scan_type = MultiFileListScanType::FETCH_IF_AVAILABLE;
		                           while (listing.Scan(root_scan, file)) {
			                           add_listed_file(file);
		                           }
	                           });
	return !listing_done;
}

//! The file name prefix ('<write id>_') of the current statement's write into this table, or empty if none
static string RunningWritePrefix(ClientContext &context, const HiveScanInfo &scan_info) {
	if (scan_info.catalog_name.empty()) {
		return string();
	}
	auto catalog = Catalog::GetCatalogEntry(context, Identifier(scan_info.catalog_name));
	if (!catalog || catalog->GetCatalogType() != "glue") {
		return string();
	}
	auto write_id =
	    GlueTransaction::Get(context, *catalog).RunningHiveWriteId(scan_info.database_name, scan_info.table_name);
	return write_id.empty() ? string() : write_id + "_";
}

bool HiveMultiFileList::ExpandNextPath() const {
	// called with the list's lock held; runs one listing per call
	PlanListings();
	if (next_job >= listing_jobs.size()) {
		return false;
	}
	// a listing that fails is not done: the next expansion tries it again
	auto &job = listing_jobs[next_job];
	if (!job.started) {
		if (!scan_info->partition_keys.empty()) {
			auto partitions = scan_info->Partitions(client_context);
			for (auto partition_index : job.partitions) {
				scan_info->VerifyConsistentPartitionSerDe((*partitions)[partition_index]);
			}
		}
		job.started = true;
		job.files_before = expanded_files.size();
	}
	own_write_prefix = RunningWritePrefix(client_context, *scan_info);
	Profiler timer;
	timer.Start();
	bool done = true;
	if (job.root) {
		// the root is listed a page at a time: the job is done once its listing is
		done = !ListRootUntilFile(job);
	} else {
		ListPartitions(job.partitions);
	}
	timer.End();
	job.seconds += timer.Elapsed();
	if (!done) {
		return true;
	}
	LogListing(false);
	next_job++;
	return true;
}

void HiveMultiFileList::LogListing(bool stopped_early) const {
	auto &job = listing_jobs[next_job];
	bool partitioned = !scan_info->partition_keys.empty();
	GlueScanEvent event(scan_info->Describe(), scan_info->scan_id, "listing");
	if (partitioned) {
		event.partitions_read = job.partitions.size();
	}
	event.files = expanded_files.size() - job.files_before;
	event.duration_ms = job.seconds * 1000;
	event.detail = job.root ? (partitioned ? "root" : "table") : "partition";
	if (stopped_early) {
		// the files and time up to where the scan stopped, not the whole listing
		event.detail += " (stopped early)";
	}
	DUCKDB_LOG(client_context, GlueScanLogType, event);
}

FileExpandResult HiveMultiFileList::GetExpandResult() const {
	// Until everything is listed the answer is a guess, and listing now would defeat the point of listing lazily:
	// the schema comes from the table, so nothing at bind time needs a file
	lock_guard<mutex> lck(lock);
	if (!all_files_expanded) {
		return FileExpandResult::MULTIPLE_FILES;
	}
	if (expanded_files.size() > 1) {
		return FileExpandResult::MULTIPLE_FILES;
	}
	return expanded_files.size() == 1 ? FileExpandResult::SINGLE_FILE : FileExpandResult::NO_FILES;
}

MultiFileCount HiveMultiFileList::GetFileCount(idx_t min_exact_count) const {
	// The optimizer asks for a rough file count to estimate the cardinality. Listing the partitions for that would
	// make planning (and EXPLAIN) pay for the listing; answer with what is known and at least one file per partition
	// still to list.
	lock_guard<mutex> lck(lock);
	// An exact count is answered exactly: the progress calculation keeps asking for one more file until everything
	// is expanded, and never terminates on an estimate. Planning asks with no minimum (see HiveScanCardinality).
	while (!all_files_expanded && expanded_files.size() < min_exact_count) {
		if (client_context.IsInterrupted()) {
			throw InterruptException();
		}
		if (!ExpandNextPath()) {
			all_files_expanded = true;
		}
	}
	if (all_files_expanded) {
		return MultiFileCount(expanded_files.size(), FileExpansionType::ALL_FILES_EXPANDED);
	}
	PlanListings();
	idx_t remaining = 0;
	for (idx_t i = next_job; i < listing_jobs.size(); i++) {
		remaining += MaxValue<idx_t>(listing_jobs[i].partitions.size(), 1);
	}
	return MultiFileCount(expanded_files.size() + remaining, FileExpansionType::NOT_ALL_FILES_KNOWN);
}

vector<OpenFileInfo> HiveMultiFileList::ListSampleDirectory() const {
	lock_guard<mutex> lck(lock);
	PlanListings();
	vector<OpenFileInfo> files;
	if (scan_info->partition_keys.empty()) {
		vector<OpenFileInfo> listed;
		ListDataFiles(client_context, CacheListings(client_context, *scan_info), scan_info->root_location,
		              scan_info->file_secret, listed);
		PathFilterEvaluator path_evaluator(client_context, path_filters);
		for (auto &file : listed) {
			if (path_evaluator.Matches(file.path)) {
				files.push_back(std::move(file));
			}
		}
		return files;
	}
	if (listing_jobs.empty()) {
		return files;
	}
	if (listing_jobs[0].root) {
		return SampleRootPartitions(listing_jobs[0].partitions);
	}
	auto partition_index = listing_jobs[0].partitions[0];
	auto location = (*scan_info->Partitions(client_context))[partition_index].location;
	StringUtil::RTrim(location, "/");
	vector<OpenFileInfo> listed;
	ListDataFiles(client_context, CacheListings(client_context, *scan_info), location, scan_info->file_secret, listed);
	// as ListPartitions keeps them: not the files of a partition registered at a location nested inside this one
	BuildPartitionLocations();
	auto comparable_size = ComparableLocation(location).size();
	PathFilterEvaluator path_evaluator(client_context, path_filters);
	lock_guard<mutex> guard(scan_info->file_partitions_lock);
	for (auto &file : listed) {
		if (!path_evaluator.Matches(file.path)) {
			continue;
		}
		auto owner = OwningPartition(file.path, comparable_size);
		if (owner.IsValid() && owner.GetIndex() != partition_index) {
			continue;
		}
		scan_info->file_partitions[file.path] = partition_index;
		files.push_back(std::move(file));
	}
	return files;
}

vector<OpenFileInfo> HiveMultiFileList::SampleRootPartitions(const vector<idx_t> &partitions) const {
	auto root = scan_info->root_location;
	StringUtil::RTrim(root, "/");
	auto root_prefix = root + "/";
	auto comparable_root_size = ComparableLocation(root).size() + 1;
	unordered_set<idx_t> reading(partitions.begin(), partitions.end());
	BuildPartitionLocations();
	auto all = scan_info->Partitions(client_context);
	optional_idx sampled;
	string sampled_prefix;
	bool in_sampled = false;
	bool listed_all = false;
	optional_idx last_partition;
	idx_t last_partition_start = 0;
	vector<OpenFileInfo> files;
	vector<idx_t> file_partitions;
	PathFilterEvaluator path_evaluator(client_context, path_filters);
	HiveQueryCache::Get(client_context)
	    ->ReadDirectoryListing(
	        client_context, root, CacheListings(client_context, *scan_info), [&](MultiFileList &listing) {
		        MultiFileListScanData scan;
		        listing.InitializeScan(scan);
		        // the pages fetched so far, and more only to find a partition the scan reads or while it may continue
		        scan.scan_type = MultiFileListScanType::FETCH_IF_AVAILABLE;
		        OpenFileInfo file;
		        while (true) {
			        if (!listing.Scan(scan, file)) {
				        if (scan.scan_type == MultiFileListScanType::ALWAYS_FETCH) {
					        listed_all = true;
					        break;
				        }
				        if (sampled.IsValid() && !in_sampled) {
					        break;
				        }
				        scan.scan_type = MultiFileListScanType::ALWAYS_FETCH;
				        continue;
			        }
			        if (!IsRootListedDataFile(file, root_prefix, comparable_root_size, *all) ||
			            !path_evaluator.Matches(file.path)) {
				        continue;
			        }
			        in_sampled =
			            sampled.IsValid() && StringUtil::StartsWith(ComparableLocation(file.path), sampled_prefix);
			        if (scan.scan_type == MultiFileListScanType::ALWAYS_FETCH && sampled.IsValid() && !in_sampled) {
				        // pages come in key order, so the sampled partition's files are all seen
				        break;
			        }
			        auto owner = OwningPartition(file.path, comparable_root_size);
			        if (!owner.IsValid()) {
				        continue;
			        }
			        if (owner != last_partition) {
				        last_partition = owner;
				        last_partition_start = files.size();
			        }
			        if (!sampled.IsValid() && reading.count(owner.GetIndex())) {
				        sampled = owner;
				        sampled_prefix =
				            ComparableLocation((*scan_info->Partitions(client_context))[owner.GetIndex()].location) +
				            "/";
				        in_sampled = true;
			        }
			        CarryFileSecret(file, scan_info->file_secret);
			        files.push_back(file);
			        file_partitions.push_back(owner.GetIndex());
		        }
	        });
	if (!listed_all && last_partition.IsValid() && last_partition != sampled) {
		// the pages fetched may end inside the last partition
		files.resize(last_partition_start);
	}
	lock_guard<mutex> guard(scan_info->file_partitions_lock);
	for (idx_t i = 0; i < files.size(); i++) {
		scan_info->file_partitions[files[i].path] = file_partitions[i];
	}
	return files;
}

vector<OpenFileInfo> HiveMultiFileList::GetDisplayFileList(optional_idx max_files) const {
	bool expanded;
	{
		lock_guard<mutex> lck(lock);
		expanded = all_files_expanded;
	}
	if (expanded) {
		// the base lists the files, which takes the lock: it must not be held here
		return LazyMultiFileList::GetDisplayFileList(max_files);
	}
	// Not listed yet (bind, EXPLAIN): show what is known without loading the partitions or listing
	vector<OpenFileInfo> result;
	if (scan_info->partition_keys.empty() || !scan_info->PartitionsLoaded()) {
		result.emplace_back(scan_info->root_location);
		return result;
	}
	auto partitions = scan_info->Partitions(client_context);
	auto indexes = PartitionIndexes();
	for (auto partition_index : *indexes) {
		if (max_files.IsValid() && result.size() >= max_files.GetIndex()) {
			break;
		}
		result.emplace_back((*partitions)[partition_index].location);
	}
	return result;
}

unique_ptr<MultiFileList> HiveMultiFileList::Copy() const {
	shared_ptr<const vector<idx_t>> indexes;
	{
		annotated_lock_guard<annotated_mutex> guard(indexes_lock);
		indexes = partition_indexes;
	}
	unique_ptr<HiveMultiFileList> result;
	if (!indexes) {
		result = make_uniq<HiveMultiFileList>(client_context, scan_info);
	} else {
		result = make_uniq<HiveMultiFileList>(client_context, scan_info, *indexes);
	}
	result->path_filters = path_filters;
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Binding
//===--------------------------------------------------------------------===//
static const TableFunction &GetListReadFunction(ClientContext &context, const string &function_name,
                                                const HiveScanInfo &scan_info) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	auto &catalog_schema = system_catalog.GetSchema(data, Identifier::DefaultSchema());
	auto catalog_entry = catalog_schema.GetEntry(data, CatalogType::TABLE_FUNCTION_ENTRY, Identifier(function_name));
	if (!catalog_entry) {
		throw MissingExtensionException("Reading Hive table '%s' requires %s, which is not available",
		                                scan_info.Describe(), function_name);
	}
	auto &function_set = catalog_entry->Cast<TableFunctionCatalogEntry>();
	return *function_set.functions.GetFunctionByArguments(context, {LogicalType::LIST(LogicalType::VARCHAR)});
}

//! The description of the scan: CommonSubplanOptimizer compares it to decide whether sub-plans are equal, and a
//! deserialized plan binds the same scan again from it and, for a partitioned table, the query's partition list
static void HiveScanSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data_p,
                              const BoundTableFunction &function) {
	auto &bind_data = bind_data_p->Cast<MultiFileBindData>();
	auto &list = bind_data.file_list->Cast<HiveMultiFileList>();
	auto &info = list.ScanInfo();
	serializer.WriteProperty(103, "location", info.root_location);
	// by value: a copy is built from them or checks the positions below with them. A projected scan not yet derived is
	// written as its projection instead, so a copy made before filter pushdown derives with its own filters; once
	// derived, the kept partitions are what tells two scans of the table apart (CommonSubplanOptimizer)
	bool by_projection = info.projection && !info.PartitionsLoaded();
	vector<vector<string>> partitions;
	vector<string> locations;
	vector<idx_t> partition_indexes;
	if (!by_projection) {
		auto all = info.Partitions(list.Context());
		auto indexes = list.PartitionIndexes();
		for (auto index : *indexes) {
			partitions.push_back((*all)[index].values);
			locations.push_back((*all)[index].location);
		}
		if (info.table) {
			partition_indexes = *indexes;
		}
	}
	serializer.WriteProperty(104, "partitions", partitions);
	serializer.WriteProperty(105, "partition_locations", locations);
	serializer.WriteProperty(106, "types", bind_data.types);
	serializer.WriteProperty(107, "names", bind_data.names);
	serializer.WriteProperty(108, "format", HiveFileFormatToString(info.file_format));
	serializer.WriteProperty(109, "partition_keys", info.partition_keys);
	serializer.WriteProperty(110, "columns", info.names);
	serializer.WriteProperty(111, "column_types", info.types);
	serializer.WriteProperty(112, "csv_options", info.csv_options);
	serializer.WriteProperty(113, "json_options", info.json_options);
	// the Glue table of a table's scan, empty for a hive_scan() call: a copy of the plan reports it again
	serializer.WritePropertyWithDefault<string>(114, "catalog", info.table ? info.catalog_name : string());
	serializer.WritePropertyWithDefault<string>(115, "database", info.table ? info.database_name : string());
	serializer.WritePropertyWithDefault<string>(116, "table", info.table ? info.table_name : string());
	// a name only: outside the transaction that created the secret, the open fails rather than reading by path
	serializer.WritePropertyWithDefault<string>(117, "file_secret", info.file_secret);
	// where the table's partition list holds the partitions written above
	serializer.WritePropertyWithDefault<vector<idx_t>>(118, "partition_indexes", partition_indexes);
	const unique_ptr<PartitionProjection> none;
	serializer.WritePropertyWithDefault<unique_ptr<PartitionProjection>>(119, "projection",
	                                                                     by_projection ? info.projection : none);
}

//! The Glue table a deserialized scan was bound to, while the catalog holds it as the scan read it: the same location
//! and the same columns. A copy of a plan (CTE inlining copies a CTE's definition into each of its references) then
//! reports its table through get_table_entry as the scan it copies does, and optimizers that match scans by their
//! table see it. Anything else leaves it a scan of its location, which HiveScanDeserialize refuses when partitioned.
static void RestoreScanTable(ClientContext &context, HiveScanInfo &info, const string &catalog_name,
                             const string &database_name, const string &table_name) {
	if (catalog_name.empty() || database_name.empty() || table_name.empty()) {
		return;
	}
	optional_ptr<CatalogEntry> entry;
	try {
		auto catalog = Catalog::GetCatalogEntry(context, Identifier(catalog_name));
		if (!catalog || catalog->GetCatalogType() != "glue") {
			return;
		}
		EntryLookupInfo lookup(
		    CatalogType::TABLE_ENTRY,
		    QualifiedName(Identifier(catalog_name), Identifier(database_name), Identifier(table_name)));
		entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
		if (!entry || entry->type != CatalogType::TABLE_ENTRY || &entry->ParentCatalog() != catalog.get()) {
			return;
		}
	} catch (std::exception &ex) {
		// the lookup must not fail the plan: within the statement that bound the scan it is served from the
		// transaction's cache, elsewhere it may ask Glue
		ErrorData error(ex);
		DUCKDB_LOG_WARNING(context, "Hive scan of '%s.%s' keeps no table after a copy: %s", database_name, table_name,
		                   error.RawMessage());
		return;
	}
	auto &table = entry->Cast<GlueTable>();
	if (table.table_info.location != info.root_location) {
		return;
	}
	auto &columns = table.GetColumns();
	if (columns.LogicalColumnCount() != info.names.size()) {
		return;
	}
	idx_t i = 0;
	for (auto &column : columns.Logical()) {
		if (column.Name() != info.names[i] || column.Type() != info.types[i]) {
			return;
		}
		i++;
	}
	info.catalog_name = catalog_name;
	info.database_name = database_name;
	info.table_name = table_name;
	info.table = &table;
}

//! The query's partition list for a deserialized scan's table, if the scan's partitions are at the positions it wrote
static shared_ptr<const vector<GluePartitionInfo>> FindScanPartitions(ClientContext &context, const HiveScanInfo &info,
                                                                      const vector<idx_t> &indexes,
                                                                      const vector<vector<string>> &partitions,
                                                                      const vector<string> &locations) {
	if (!info.table || indexes.size() != partitions.size()) {
		return nullptr;
	}
	auto table_partitions = FindTablePartitions(context, info);
	if (!table_partitions) {
		return nullptr;
	}
	for (idx_t i = 0; i < indexes.size(); i++) {
		if (indexes[i] >= table_partitions->size()) {
			return nullptr;
		}
		auto &partition = (*table_partitions)[indexes[i]];
		if (partition.values != partitions[i] || partition.location != locations[i]) {
			return nullptr;
		}
	}
	return table_partitions;
}

//! Bind the scan again from what HiveScanSerialize wrote: it reads the partitions the plan read, not the pruned ones
static unique_ptr<FunctionData> HiveScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	auto &context = deserializer.Get<ClientContext &>();
	auto info = make_shared_ptr<HiveScanInfo>();
	info->scan_id = HiveQueryCache::Get(context)->NextScanId();
	info->root_location = deserializer.ReadProperty<string>(103, "location");
	info->table_name = info->root_location;
	auto partitions = deserializer.ReadProperty<vector<vector<string>>>(104, "partitions");
	auto locations = deserializer.ReadProperty<vector<string>>(105, "partition_locations");
	deserializer.ReadProperty<vector<LogicalType>>(106, "types");
	deserializer.ReadProperty<vector<Identifier>>(107, "names");
	info->file_format = HiveFileFormatFromString(deserializer.ReadProperty<string>(108, "format"));
	info->partition_keys = deserializer.ReadProperty<vector<string>>(109, "partition_keys");
	info->names = deserializer.ReadProperty<vector<Identifier>>(110, "columns");
	info->types = deserializer.ReadProperty<vector<LogicalType>>(111, "column_types");
	info->csv_options = deserializer.ReadProperty<HiveCSVOptions>(112, "csv_options");
	info->json_options = deserializer.ReadProperty<HiveJSONOptions>(113, "json_options");
	auto catalog_name = deserializer.ReadPropertyWithDefault<string>(114, "catalog");
	auto database_name = deserializer.ReadPropertyWithDefault<string>(115, "database");
	auto table_name = deserializer.ReadPropertyWithDefault<string>(116, "table");
	info->file_secret = deserializer.ReadPropertyWithDefault<string>(117, "file_secret");
	auto partition_indexes = deserializer.ReadPropertyWithDefault<vector<idx_t>>(118, "partition_indexes");
	auto projection = deserializer.ReadPropertyWithExplicitDefault<unique_ptr<PartitionProjection>>(
	    119, "projection", unique_ptr<PartitionProjection>());
	if (partitions.size() != locations.size()) {
		throw SerializationException("Hive scan of \"%s\": %d partitions but %d partition locations", info->table_name,
		                             partitions.size(), locations.size());
	}
	RestoreScanTable(context, *info, catalog_name, database_name, table_name);
	shared_ptr<const vector<GluePartitionInfo>> table_partitions;
	if (projection) {
		// derived on first use, with the filters this scan receives
		info->projection = std::move(projection);
	} else {
		table_partitions = FindScanPartitions(context, *info, partition_indexes, partitions, locations);
		if (!table_partitions && !table_name.empty() && !info->partition_keys.empty()) {
			// rebuilt partitions would be read like the table; optimizers that copy plans skip a copy that throws this
			throw NotImplementedException("The scan of partitioned Hive table '%s.%s' can only be copied in the query "
			                              "that planned it, where the storage format and columns of its partitions "
			                              "are known",
			                              database_name, table_name);
		}
		if (table_partitions) {
			info->SetPartitions(table_partitions);
		} else {
			vector<GluePartitionInfo> partition_infos;
			for (idx_t i = 0; i < partitions.size(); i++) {
				GluePartitionInfo partition;
				partition.values = std::move(partitions[i]);
				partition.location = std::move(locations[i]);
				partition_infos.push_back(std::move(partition));
			}
			info->SetPartitions(std::move(partition_infos));
		}
	}
	unique_ptr<FunctionData> bind_data;
	function = BoundTableFunction(BindHiveScan(context, info, bind_data));
	if (table_partitions) {
		// of the table's partitions, the ones the plan reads
		bind_data->Cast<MultiFileBindData>().file_list =
		    make_shared_ptr<HiveMultiFileList>(context, std::move(info), std::move(partition_indexes));
	}
	return bind_data;
}

void SetHiveScanSerialization(TableFunction &function) {
	function.SetSerializeCallback(HiveScanSerialize);
	function.SetDeserializeCallback(HiveScanDeserialize);
}

static optional_ptr<TableCatalogEntry> HiveScanGetTableEntry(optional_ptr<const FunctionData> bind_data) {
	auto &multi_file_data = bind_data->Cast<MultiFileBindData>();
	return multi_file_data.multi_file_reader->Cast<HiveMultiFileReader>().ScanInfo().table;
}

static virtual_column_map_t HiveScanGetVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<MultiFileBindData>();
	auto &info = bind_data.multi_file_reader->Cast<HiveMultiFileReader>().ScanInfo();
	virtual_column_map_t result;
	if (info.format_virtual_columns) {
		result = info.format_virtual_columns(context, bind_data_p);
	}
	HiveMultiFileReader::AddMetadataColumns(result);
	// the column mapper looks the types of the virtual columns up here
	HiveMultiFileReader::AddMetadataColumns(bind_data.virtual_columns);
	return result;
}

//! Whether a column of the table, or a field nested in one, is declared binary (BLOB)
static bool HasBinaryColumn(const HiveScanInfo &scan_info) {
	for (auto &type : scan_info.types) {
		if (TypeVisitor::Contains(type, LogicalTypeId::BLOB)) {
			return true;
		}
	}
	return false;
}

static void HiveTextComplexFilterPushdown(ClientContext &context, LogicalGet &get,
                                          optional_ptr<const FunctionData> bind_data,
                                          vector<unique_ptr<Expression>> &filters) {
	auto &multi_file_data = bind_data->Cast<MultiFileBindData>();
	auto &scan_info = multi_file_data.multi_file_reader->Cast<HiveMultiFileReader>().ScanInfo();
	if (scan_info.format_pushdown_complex_filter) {
		scan_info.format_pushdown_complex_filter(context, get, bind_data, filters);
	}
	// Occupy table_filters with an always-true filter: FilterPushdown then keeps every filter in the plan instead
	// of converting it into table filters the text readers cannot apply (see InitializeReader). The join filters
	// are unaffected: they attach to the scan at run time and prune the file list through the partition values.
	if (!filters.empty() && !get.table_filters.HasFilters() && !get.GetColumnIds().empty()) {
		auto &type = get.GetColumnType(get.GetColumnIds()[0]);
		auto always_true = make_uniq<BoundConjunctionExpression>(
		    ExpressionType::CONJUNCTION_OR,
		    ExpressionFilter::CreateNullCheckExpression(make_uniq<BoundReferenceExpression>(type, 0ULL),
		                                                ExpressionType::OPERATOR_IS_NULL),
		    ExpressionFilter::CreateNullCheckExpression(make_uniq<BoundReferenceExpression>(type, 0ULL),
		                                                ExpressionType::OPERATOR_IS_NOT_NULL));
		get.table_filters.PushFilter(ProjectionIndex(0), make_uniq<ExpressionFilter>(std::move(always_true)));
	}
}

//! The standard reader of a file format, which BindHiveScan wraps and HiveScanGetReaderCall names
static string ReaderFunctionName(HiveFileFormat format) {
	switch (format) {
	case HiveFileFormat::PARQUET:
		return "read_parquet";
	case HiveFileFormat::CSV:
		return "read_csv";
	case HiveFileFormat::JSON:
		return "read_json";
	case HiveFileFormat::AVRO:
		return "read_avro";
	}
	throw InternalException("Unknown Hive file format");
}

static TableFunctionToSQLResult HiveScanToSQL(ClientContext &context, const LogicalGet &get);

TableFunction BindHiveScan(ClientContext &context, shared_ptr<HiveScanInfo> scan_info,
                           unique_ptr<FunctionData> &bind_data) {
	// the reader for the file format; the data columns (everything but the partition keys) are what the files hold
	child_list_t<Value> data_columns;
	for (idx_t i = 0; i < scan_info->names.size(); i++) {
		if (scan_info->GetPartitionKeyIndex(scan_info->names[i].GetIdentifierName()) == DConstants::INVALID_INDEX) {
			// with SerDe fields every column is read as text; InitializeReader converts it to the column's type
			auto type = scan_info->csv_options.serde_fields ? LogicalType::VARCHAR : scan_info->types[i];
			data_columns.emplace_back(scan_info->names[i], Value(type.ToString()));
		}
	}
	named_argument_map_t param_map;
	auto function_name = ReaderFunctionName(scan_info->file_format);
	switch (scan_info->file_format) {
	case HiveFileFormat::PARQUET:
		// the Glue type decides how a BYTE_ARRAY column without a STRING annotation reads, not the session setting.
		// A table without a binary column has the reader read such a column as text (it verifies the UTF-8); with a
		// binary column the reader keeps the bytes, and InitializeReader decodes the ones Glue declares string
		param_map["binary_as_string"] = Value::BOOLEAN(!HasBinaryColumn(*scan_info));
		// writers leave NaN out of a float column's min/max, so without a nan_count the bounds do not cover NaN
		param_map["can_have_nan"] = Value::BOOLEAN(true);
		break;
	case HiveFileFormat::CSV:
		// Hive CSV files carry no schema: the columns are given, by position, and the dialect is the one the table
		// describes - there is nothing left for the sniffer to find, so every file is opened without sniffing
		param_map["columns"] = Value::STRUCT(data_columns);
		param_map["auto_detect"] = Value::BOOLEAN(false);
		param_map["header"] = Value::BOOLEAN(false);
		param_map["skip"] = Value::BIGINT(NumericCast<int64_t>(scan_info->csv_options.skip_lines));
		param_map["delim"] = Value(scan_info->csv_options.delimiter);
		param_map["quote"] = Value(scan_info->csv_options.quote);
		param_map["escape"] = Value(scan_info->csv_options.escape);
		param_map["nullstr"] = Value(scan_info->csv_options.null_string);
		// a quoted empty field is an empty string, not NULL (Hive reads it that way, and DuckDB writes it for one)
		param_map["allow_quoted_nulls"] = Value::BOOLEAN(false);
		{
			// Hive reads a line of any length, read_csv none longer than max_line_size (2 MB by default)
			idx_t max_line_size = HIVE_CSV_DEFAULT_MAX_LINE_SIZE;
			Value setting;
			if (context.TryGetCurrentSetting("hive_csv_max_line_size", setting) && !setting.IsNull()) {
				max_line_size = UBigIntValue::Get(setting);
			}
			param_map["max_line_size"] = Value::BIGINT(NumericCast<int64_t>(max_line_size));
			// a line has to fit in one of the reader's buffers, which hold 32 MB by default
			auto default_buffer_size = CSVReaderOptions().buffer_size_option.GetValue();
			if (max_line_size > default_buffer_size) {
				param_map["buffer_size"] = Value::BIGINT(NumericCast<int64_t>(max_line_size));
			}
		}
		if (scan_info->csv_options.serde_fields) {
			// as the SerDes do: missing trailing fields are NULL and the fields beyond the last column are ignored
			param_map["null_padding"] = Value::BOOLEAN(true);
			param_map["strict_mode"] = Value::BOOLEAN(false);
			if (!scan_info->csv_options.quote.empty()) {
				// the parallel scanner refuses null_padding together with a quoted line break (hive_csv_parallel)
				Value parallel;
				if (context.TryGetCurrentSetting("hive_csv_parallel", parallel) && !parallel.IsNull() &&
				    !BooleanValue::Get(parallel)) {
					param_map["parallel"] = Value::BOOLEAN(false);
				}
			}
		}
		break;
	case HiveFileFormat::JSON:
		// one JSON object per line, keys matched to the columns by name
		ExtensionHelper::AutoLoadExtension(context, "json");
		param_map["columns"] = Value::STRUCT(data_columns);
		param_map["format"] = Value("newline_delimited");
		param_map["case_insensitive_keys"] = Value::BOOLEAN(scan_info->json_options.case_insensitive_keys);
		if (scan_info->json_options.ignore_errors) {
			param_map["ignore_errors"] = Value::BOOLEAN(true);
		}
		break;
	case HiveFileFormat::AVRO:
		// the files carry their schema, columns are matched by name like parquet
		ExtensionHelper::AutoLoadExtension(context, "avro");
		break;
	}
	auto scan_function = GetListReadFunction(context, function_name, *scan_info);
	if (scan_info->csv_options.serde_fields) {
		// read_csv would convert the text itself, strictly: have the column mapping cast it, so InitializeReader can
		// make the casts TRY_CASTs
		auto &info = scan_function.function_info->Cast<TableFunctionMultiFileInfo>();
		auto settings = info.settings;
		settings.supports_cast_map = false;
		scan_function.function_info = make_shared_ptr<TableFunctionMultiFileInfo>(info.function, std::move(settings));
	}
	// with the HiveMultiFileReader: the table's schema and partition values, not the files'
	scan_function.get_multi_file_reader = HiveMultiFileReader::CreateInstance;
	// the format reader serializes its file list, which would expand this lazy list (listing S3) while the
	// common-subplan optimizer computes plan signatures
	SetHiveScanSerialization(scan_function);
	// partition columns are answered from the partition values; the format keeps every other column
	scan_info->format_statistics = scan_function.statistics_extended;
	scan_function.statistics_extended = HivePartitionStatistics;
	// and the row count comes from a sampled file rather than the format's constant
	scan_info->format_cardinality = scan_function.cardinality;
	scan_function.cardinality = HiveScanCardinality;
	scan_function.get_table_entry = HiveScanGetTableEntry;
	// EXPLAIN (SQL) shows the scan as the standard reader calls that read its files
	scan_function.to_sql = HiveScanToSQL;
	scan_info->format_virtual_columns = scan_function.get_virtual_columns;
	scan_function.get_virtual_columns = HiveScanGetVirtualColumns;
	// the files are mapped onto the table's types (Bind), which a cast's type pushed into the reader would not change
	scan_function.projection_expression_pushdown = nullptr;
	if (IsTextFileFormat(scan_info->file_format)) {
		// join filters prune partitions; every other filter stays in the plan (HiveTextComplexFilterPushdown), and
		// the text readers never evaluate table filters (see InitializeReader)
		scan_info->format_pushdown_complex_filter = scan_function.pushdown_complex_filter;
		scan_function.pushdown_complex_filter = HiveTextComplexFilterPushdown;
		scan_function.filter_pushdown = true;
		scan_function.filter_prune = false;
	}

	vector<LogicalType> return_types;
	vector<Identifier> names;
	// the path argument is not used: CreateFileList builds the file list from the partitions
	TableFunctionRef empty_ref;
	vector<Value> inputs = {Value::LIST(LogicalType::VARCHAR, {Value(scan_info->root_location)})};
	scan_info->reader_parameters = param_map;
	// the JSON reader's multi-file wrapper reads its wrapped function from the bind input's info
	scan_function.GetSignature().FillNamedDefaults(context, param_map);
	BoundTableFunction bound_function(scan_function);
	TableFunctionBindInput bind_input(inputs, param_map, return_types, names, scan_function.function_info.get(),
	                                  nullptr, bound_function, empty_ref);
	HiveScanInfoScope scope(scan_info);
	bind_data = scan_function.bind(context, bind_input, return_types, names);
	if (scan_info->UsesGluePartitions()) {
		HiveQueryCache::Get(context)->Partitions().RegisterScan(scan_info);
	}
	scan_function.SetName("hive_scan");
	return scan_function;
}

//===--------------------------------------------------------------------===//
// HiveMultiFileReader
//===--------------------------------------------------------------------===//
constexpr column_t HiveMultiFileReader::COLUMN_IDENTIFIER_PATH;
constexpr column_t HiveMultiFileReader::COLUMN_IDENTIFIER_FILE_SIZE;
constexpr column_t HiveMultiFileReader::COLUMN_IDENTIFIER_FILE_MODIFIED_TIME;

void HiveMultiFileReader::AddMetadataColumns(virtual_column_map_t &result) {
	result.emplace(COLUMN_IDENTIFIER_PATH, TableColumn("$path", LogicalType::VARCHAR));
	result.emplace(COLUMN_IDENTIFIER_FILE_SIZE, TableColumn("$file_size", LogicalType::BIGINT));
	result.emplace(COLUMN_IDENTIFIER_FILE_MODIFIED_TIME, TableColumn("$file_modified_time", LogicalType::TIMESTAMP_TZ));
}

HiveMultiFileReader::HiveMultiFileReader(shared_ptr<HiveScanInfo> scan_info_p) : scan_info(std::move(scan_info_p)) {
}

unique_ptr<MultiFileReader> HiveMultiFileReader::CreateInstance(const BoundTableFunction &table) {
	shared_ptr<HiveScanInfo> info;
	if (current_scan_info) {
		info = *current_scan_info;
	}
	auto result = make_uniq<HiveMultiFileReader>(std::move(info));
	result->function_name = table.GetDefinition()->name;
	return std::move(result);
}

unique_ptr<MultiFileReader> HiveMultiFileReader::Copy() const {
	auto result = make_uniq<HiveMultiFileReader>(scan_info);
	result->function_name = function_name;
	return std::move(result);
}

const HiveScanInfo &HiveMultiFileReader::ScanInfo() const {
	if (!scan_info) {
		throw InternalException("HiveMultiFileReader used without a HiveScanInfo (a hive scan can not be restored "
		                        "from a serialized plan)");
	}
	return *scan_info;
}

shared_ptr<MultiFileList> HiveMultiFileReader::CreateFileList(ClientContext &context, const vector<string> &paths,
                                                              const FileGlobInput &glob_input) {
	// every partition; pruning narrows the list before anything is loaded or listed
	return make_shared_ptr<HiveMultiFileList>(context, scan_info);
}

bool HiveMultiFileReader::Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
                               vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	// The schema is the one Glue defines, not the schema of the first file: files are mapped to it by column name
	auto &info = ScanInfo();
	return_types = info.types;
	names = info.names;
	bind_data.schema.clear();
	for (idx_t i = 0; i < info.names.size(); i++) {
		// columns a file does not have are filled in per file in FinalizeBind
		bind_data.schema.push_back(MultiFileColumnDefinition::CreateFromNameAndType(info.names[i], info.types[i]));
	}
	bind_data.mapping = MultiFileColumnMappingMode::BY_NAME;
	return true;
}

void HiveMultiFileReader::BindOptions(MultiFileOptions &options, MultiFileList &files,
                                      vector<LogicalType> &return_types, vector<Identifier> &names,
                                      MultiFileReaderBindData &bind_data) {
	// partition values come from Glue, never from the directory names
	options.auto_detect_hive_partitioning = false;
	options.hive_partitioning = false;
	options.union_by_name = false;
	MultiFileReader::BindOptions(options, files, return_types, names, bind_data);
}

//===--------------------------------------------------------------------===//
// Partition and file pruning
//===--------------------------------------------------------------------===//
static bool ReplaceFilePathColumnRefs(unique_ptr<Expression> &expr, TableIndex table_index,
                                      const vector<column_t> &column_ids, bool &found) {
	if (expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		auto &colref = expr->Cast<BoundColumnRefExpression>();
		auto &binding = colref.Binding();
		if (colref.Depth() != 0 || binding.table_index != table_index) {
			return false;
		}
		auto column_index = binding.column_index.GetIndex();
		if (column_index >= column_ids.size()) {
			return false;
		}
		auto column_id = column_ids[column_index];
		if (column_id != HiveMultiFileReader::COLUMN_IDENTIFIER_PATH &&
		    column_id != MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
			return false;
		}
		expr = make_uniq<BoundReferenceExpression>(colref.GetReturnType(), 0);
		found = true;
		return true;
	}
	bool path_only = true;
	ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
		path_only = ReplaceFilePathColumnRefs(child, table_index, column_ids, found) && path_only;
	});
	return path_only;
}

static vector<shared_ptr<ExpressionFilter>> PathFilters(MultiFilePushdownInfo &info,
                                                        const vector<unique_ptr<Expression>> &filters) {
	vector<shared_ptr<ExpressionFilter>> result;
	for (auto &filter : filters) {
		auto copy = filter->Copy();
		bool found = false;
		if (!ReplaceFilePathColumnRefs(copy, info.table_index, info.column_ids, found) || !found ||
		    copy->IsVolatile()) {
			continue;
		}
		result.push_back(make_shared_ptr<ExpressionFilter>(std::move(copy)));
	}
	return result;
}

static unique_ptr<MultiFileList> FileListWithPathFilters(const HiveMultiFileList &files,
                                                         vector<shared_ptr<ExpressionFilter>> filters) {
	if (filters.empty()) {
		return nullptr;
	}
	// Statistics may list files before filters arrive; reuse would open every file and make "$path" pruning
	// ineffective.
	auto result = files.Copy();
	result->Cast<HiveMultiFileList>().SetPathFilters(std::move(filters));
	return result;
}

//! The filters that reference one partition key and nothing else, as a filter on that key's values: the filter is
//! evaluated with the value in place of the key column, as HivePartitionPruner evaluates it on one partition
class ExpressionKeyFilter : public PartitionProjection::KeyFilter {
public:
	ExpressionKeyFilter(ClientContext &context, const HiveScanInfo &info, TableIndex table_index,
	                    const vector<PartitionKeyProjection> &projections, idx_t key_index)
	    : context(context), info(info), table_index(table_index), projections(projections), key_index(key_index) {
	}

	void Add(const Expression &filter, idx_t filter_index) {
		filters.push_back(filter.Copy());
		filter_indexes.push_back(filter_index);
		pruned.push_back(false);
	}
	//! The filters that dropped a value, as indexes into the pushed-down list: what EXPLAIN lists as file filters
	vector<idx_t> PruningFilterIndexes() const {
		vector<idx_t> result;
		for (idx_t i = 0; i < filters.size(); i++) {
			if (pruned[i]) {
				result.push_back(filter_indexes[i]);
			}
		}
		return result;
	}

	bool EqualityConstants(vector<Value> &constants) const override {
		for (idx_t i = 0; i < filters.size(); i++) {
			auto shape = ShapeOf(*filters[i]);
			if (shape.kind == Shape::Kind::VALUES) {
				// the predicate drops every other value of the key, though it is never evaluated on one
				constants = std::move(shape.values);
				pruned[i] = true;
				return true;
			}
		}
		return false;
	}

	bool ConstrainsRange() const override {
		for (auto &filter : filters) {
			if (ShapeOf(*filter).kind == Shape::Kind::RANGE) {
				return true;
			}
		}
		return false;
	}

	void NarrowIntegerRange(int64_t &lower, int64_t &upper) const override {
		for (idx_t i = 0; i < filters.size(); i++) {
			auto shape = ShapeOf(*filters[i]);
			if (shape.kind != Shape::Kind::RANGE) {
				continue;
			}
			bool moved = false;
			for (auto &bound : shape.bounds) {
				moved = Tighten(bound.first, bound.second, lower, upper) || moved;
			}
			if (moved) {
				// the comparison drops the values it leaves out, though it is never evaluated on one
				pruned[i] = true;
			}
		}
	}

	bool Keep(const string &value) const override {
		for (idx_t i = 0; i < filters.size(); i++) {
			auto copy = filters[i]->Copy();
			ReplaceKeyRefs(copy, value);
			Value result;
			if (!copy->IsScalar() || !copy->IsFoldable() ||
			    !ExpressionExecutor::TryEvaluateScalar(context, *copy, result)) {
				continue;
			}
			if (result.IsNull() || !result.GetValue<bool>()) {
				pruned[i] = true;
				return false;
			}
		}
		return true;
	}

private:
	//! Replace references to the key's column by 'value', read as the column's type
	void ReplaceKeyRefs(unique_ptr<Expression> &expr, const string &value) const {
		ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(expr, [&](BoundColumnRefExpression &colref,
		                                                                               unique_ptr<Expression> &ref) {
			if (colref.Binding().table_index != table_index) {
				return;
			}
			auto column_index = colref.Binding().column_index.GetIndex();
			for (auto &projection : projections) {
				if (projection.projected_column_index == column_index && projection.partition_key_index == key_index) {
					ref = make_uniq<BoundConstantExpression>(GlueTypes::PartitionValue(
					    context, info.partition_keys[key_index], value, colref.GetReturnType()));
					return;
				}
			}
		});
	}

	//! What one filter says about the key, in the terms Athena's shim reads a column's domain: the set of values it
	//! names, the range it bounds the key to, or nothing a key value can be read from. Every shape the optimizer hands
	//! down is classified here and nowhere else; a shape not listed is NONE, which the callers treat as "evaluate the
	//! filter on each value" (Keep)
	struct Shape {
		enum class Kind : uint8_t { NONE, VALUES, RANGE };
		Kind kind = Kind::NONE;
		//! VALUES: the constants named; none for `key IS NULL`, which names no value
		vector<Value> values;
		//! RANGE: the comparisons that bound the key, each a type and its constant; empty for a range no arithmetic
		//! can use (<>, IS NOT NULL, NOT of a set, a prefix, an OR of ranges)
		vector<pair<ExpressionType, Value>> bounds;
	};

	static Shape Values(vector<Value> values) {
		Shape shape;
		shape.kind = Shape::Kind::VALUES;
		shape.values = std::move(values);
		return shape;
	}
	static Shape Range(vector<pair<ExpressionType, Value>> bounds = {}) {
		Shape shape;
		shape.kind = Shape::Kind::RANGE;
		shape.bounds = std::move(bounds);
		return shape;
	}

	Shape ShapeOf(const Expression &filter) const {
		// a BOOLEAN key on its own is `key = true`, as Trino reads it
		if (IsKey(filter) && filter.GetReturnType().id() == LogicalTypeId::BOOLEAN) {
			return Values({Value::BOOLEAN(true)});
		}
		switch (filter.GetExpressionClass()) {
		case ExpressionClass::BOUND_OPERATOR:
			return ShapeOfOperator(filter.Cast<BoundOperatorExpression>());
		case ExpressionClass::BOUND_CONJUNCTION:
			return ShapeOfConjunction(filter.Cast<BoundConjunctionExpression>());
		case ExpressionClass::BOUND_FUNCTION:
			break;
		default:
			return Shape();
		}
		auto &function = filter.Cast<BoundFunctionExpression>();
		if (filter.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			if (!IsKey(BoundBetweenExpression::Input(function))) {
				return Shape();
			}
			vector<pair<ExpressionType, Value>> bounds;
			Value constant;
			if (ConstantOf(BoundBetweenExpression::LowerBound(function), constant)) {
				bounds.emplace_back(BoundBetweenExpression::LowerComparisonType(function), constant);
			}
			if (ConstantOf(BoundBetweenExpression::UpperBound(function), constant)) {
				bounds.emplace_back(BoundBetweenExpression::UpperComparisonType(function), constant);
			}
			return Range(std::move(bounds));
		}
		if (BoundComparisonExpression::IsComparison(filter)) {
			return ShapeOfComparison(function);
		}
		if (BoundCastExpression::IsCast(filter) || filter.GetReturnType().id() != LogicalTypeId::BOOLEAN) {
			return Shape();
		}
		// a literal prefix bounds the key to a range, as Trino's domain translation reads it; any other function of the
		// key, a LIKE with an ESCAPE clause (the three-argument like_escape) included, names nothing it can use
		auto &children = function.GetChildren();
		if (children.size() != 2 || !IsKey(*children[0])) {
			return Shape();
		}
		auto &name = function.Function().GetName();
		if (name == "prefix" || name == "starts_with" || name == "^@") {
			return Range();
		}
		Value pattern;
		if (name == "~~" && ConstantOf(*children[1], pattern) && !pattern.IsNull()) {
			auto text = StringValue::Get(pattern);
			if (!text.empty() && text[0] != '%' && text[0] != '_') {
				return Range();
			}
		}
		return Shape();
	}

	Shape ShapeOfComparison(const BoundFunctionExpression &comparison) const {
		auto &left = BoundComparisonExpression::Left(comparison);
		auto &right = BoundComparisonExpression::Right(comparison);
		auto type = comparison.GetExpressionType();
		Value constant;
		if (IsKey(left) && ConstantOf(right, constant)) {
			// key <op> constant
		} else if (IsKey(right) && ConstantOf(left, constant)) {
			type = FlipComparisonExpression(type);
		} else {
			// `hour // 2 = 5` names values of an expression, not of the key
			return Shape();
		}
		switch (type) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			return Values({std::move(constant)});
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return Range({{type, std::move(constant)}});
		default:
			// <> and IS DISTINCT FROM leave everything but one value: a range no bound describes
			return Range();
		}
	}

	Shape ShapeOfOperator(const BoundOperatorExpression &op) const {
		auto &children = op.GetChildren();
		if (children.empty()) {
			return Shape();
		}
		auto &first = *children[0];
		switch (op.GetExpressionType()) {
		case ExpressionType::COMPARE_IN: {
			if (!IsKey(first)) {
				return Shape();
			}
			vector<Value> constants;
			for (idx_t i = 1; i < children.size(); i++) {
				Value constant;
				if (!ConstantOf(*children[i], constant)) {
					return Shape();
				}
				constants.push_back(std::move(constant));
			}
			return Values(std::move(constants));
		}
		case ExpressionType::OPERATOR_IS_NULL:
			return IsKey(first) ? Values({}) : Shape();
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			return IsKey(first) ? Range() : Shape();
		case ExpressionType::OPERATOR_NOT: {
			// NOT over the key, over a set (NOT IN arrives as NOT (k IN (...))) or over a bounded range leaves a range,
			// as Athena reads them; NOT over a function of the key (NOT LIKE 'a%' arrives as NOT prefix(k, 'a')) names
			// nothing Athena can read a value from. The rewriter folds NOT over a comparison or a conjunction but not
			// a double negation, so NOT (k NOT IN (...)) arrives as NOT (NOT (k IN (...))) and reads as its inner shape
			if (first.GetExpressionType() == ExpressionType::OPERATOR_NOT) {
				return ShapeOf(*first.Cast<BoundOperatorExpression>().GetChildren()[0]);
			}
			if (IsKey(first)) {
				return Range();
			}
			auto inner = ShapeOf(first);
			if (inner.kind == Shape::Kind::VALUES || (inner.kind == Shape::Kind::RANGE && !inner.bounds.empty())) {
				return Range();
			}
			return Shape();
		}
		default:
			return Shape();
		}
	}

	Shape ShapeOfConjunction(const BoundConjunctionExpression &conjunction) const {
		if (conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
			// a set when every member names values (`key IS NULL` names none); a range as soon as one member is a
			// range; nothing when a member names nothing
			vector<Value> values;
			bool range = false;
			for (auto &child : conjunction.GetChildren()) {
				auto shape = ShapeOf(*child);
				switch (shape.kind) {
				case Shape::Kind::NONE:
					return Shape();
				case Shape::Kind::RANGE:
					range = true;
					break;
				case Shape::Kind::VALUES:
					values.insert(values.end(), shape.values.begin(), shape.values.end());
					break;
				}
			}
			return range ? Range() : Values(std::move(values));
		}
		// AND (only below an OR: a top-level one was split before the pushdown): the values any member names, the
		// other members being checked on each value; else the bounds of its ranges
		vector<pair<ExpressionType, Value>> bounds;
		bool range = false;
		for (auto &child : conjunction.GetChildren()) {
			auto shape = ShapeOf(*child);
			if (shape.kind == Shape::Kind::VALUES) {
				return shape;
			}
			if (shape.kind == Shape::Kind::RANGE) {
				range = true;
				bounds.insert(bounds.end(), shape.bounds.begin(), shape.bounds.end());
			}
		}
		return range ? Range(std::move(bounds)) : Shape();
	}

	//! Whether 'side' folds to a constant, and which
	bool ConstantOf(const Expression &side, Value &result) const {
		return side.IsFoldable() && side.IsScalar() && ExpressionExecutor::TryEvaluateScalar(context, side, result);
	}
	//! Whether 'side' is the key itself, or the key cast to an integer type every value of it survives (the binder
	//! widens the column to meet a wider constant: `hour > 100000000000`); `hour // 2 = 5` names values of an
	//! expression, not of the key
	static bool IsKey(const Expression &side) {
		if (side.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			return true;
		}
		if (!BoundCastExpression::IsCast(side)) {
			return false;
		}
		auto &cast = side.Cast<BoundFunctionExpression>();
		auto &child = BoundCastExpression::Child(cast);
		auto &from = child.GetReturnType();
		auto &to = cast.GetReturnType();
		// both integral: a string column compares text, and a cast to text or a decimal is not an integer comparison
		return child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		       !BoundCastExpression::IsTryCast(cast) && from.IsIntegral() && to.IsIntegral() &&
		       BoundCastExpression::CastIsInvertible(from, to);
	}

	//! Tightens the bounds with `key <type> constant`; whether a bound moved. The constant is read as a HUGEINT, so one
	//! wider than the key's type (`account > 10000000000000000000`) bounds the key too: above every BIGINT it leaves
	//! nothing to a > and everything to a <, below every BIGINT the reverse
	static bool Tighten(ExpressionType type, const Value &constant, int64_t &lower, int64_t &upper) {
		auto wide = constant.DefaultTryCastAs(LogicalType::HUGEINT, nullptr, true);
		if (!wide || wide->IsNull() || lower > upper) {
			// not an integer, or nothing left to drop
			return false;
		}
		auto value = wide->GetValue<hugeint_t>();
		auto max = hugeint_t(NumericLimits<int64_t>::Maximum());
		auto min = hugeint_t(NumericLimits<int64_t>::Minimum());
		auto new_lower = lower;
		auto new_upper = upper;
		switch (type) {
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			if (value < min) {
				return false;
			}
			if (value > max || (type == ExpressionType::COMPARE_GREATERTHAN && value == max)) {
				new_lower = 1;
				new_upper = 0;
			} else {
				auto bound = Hugeint::Cast<int64_t>(value);
				new_lower = MaxValue<int64_t>(lower, type == ExpressionType::COMPARE_GREATERTHAN ? bound + 1 : bound);
			}
			break;
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			if (value > max) {
				return false;
			}
			if (value < min || (type == ExpressionType::COMPARE_LESSTHAN && value == min)) {
				new_lower = 1;
				new_upper = 0;
			} else {
				auto bound = Hugeint::Cast<int64_t>(value);
				new_upper = MinValue<int64_t>(upper, type == ExpressionType::COMPARE_LESSTHAN ? bound - 1 : bound);
			}
			break;
		default:
			// an equality is EqualityConstants', and a <> names no range
			return false;
		}
		bool moved = new_lower != lower || new_upper != upper;
		lower = new_lower;
		upper = new_upper;
		return moved;
	}

	ClientContext &context;
	const HiveScanInfo &info;
	TableIndex table_index;
	const vector<PartitionKeyProjection> &projections;
	idx_t key_index;
	vector<unique_ptr<Expression>> filters;
	vector<idx_t> filter_indexes;
	//! Per filter, whether it dropped a value (set while the key's values are enumerated)
	mutable vector<bool> pruned;
};

//! The partition key the filter references, when it references that key and no other column of the scan
static optional_idx SingleKeyOf(const Expression &filter, TableIndex table_index,
                                const vector<PartitionKeyProjection> &projections) {
	optional_idx key;
	bool single = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(filter, [&](const BoundColumnRefExpression &colref) {
		if (colref.Binding().table_index != table_index) {
			single = false;
			return;
		}
		auto column_index = colref.Binding().column_index.GetIndex();
		for (auto &projection : projections) {
			if (projection.projected_column_index == column_index) {
				if (key.IsValid() && key.GetIndex() != projection.partition_key_index) {
					single = false;
				}
				key = projection.partition_key_index;
				return;
			}
		}
		single = false;
	});
	return single ? key : optional_idx();
}

//! Which projected columns ('column_ids' into 'column_names') are partition keys
static vector<PartitionKeyProjection> PartitionKeyProjections(const HiveScanInfo &info,
                                                              const vector<column_t> &column_ids,
                                                              const vector<Identifier> &column_names) {
	vector<PartitionKeyProjection> projections;
	for (idx_t i = 0; i < column_ids.size(); i++) {
		if (IsVirtualColumn(column_ids[i])) {
			continue;
		}
		auto key_index = info.GetPartitionKeyIndex(column_names[column_ids[i]].GetIdentifierName());
		if (key_index != DConstants::INVALID_INDEX) {
			projections.push_back({i, key_index});
		}
	}
	return projections;
}

static void AddPruningFiltersToExtraInfo(ExtraOperatorInfo &extra_info, const vector<unique_ptr<Expression>> &filters,
                                         const unordered_set<idx_t> &pruning_filters) {
	for (idx_t filter_index = 0; filter_index < filters.size(); filter_index++) {
		if (pruning_filters.find(filter_index) == pruning_filters.end()) {
			continue;
		}
		if (!extra_info.file_filters.empty()) {
			extra_info.file_filters += " AND ";
		}
		extra_info.file_filters += filters[filter_index]->ToString();
	}
}

//! Keep a filter the pruning took out of the plan for a SQL export of the scan, over the scan's columns
//! (ExtraOperatorInfo::FILE_FILTER_TABLE_INDEX), as DuckDB's own hive partitioning does
static void RetainFileFilter(MultiFilePushdownInfo &pushdown_info, unique_ptr<Expression> filter) {
	auto &retained = pushdown_info.extra_info.file_filter_expressions;
	if (!retained) {
		return;
	}
	bool representable = true;
	filter = ExpressionIterator::PreorderReplace<BoundColumnRefExpression>(
	    std::move(filter), [&](const BoundColumnRefExpression &column) -> unique_ptr<Expression> {
		    auto binding = column.Binding();
		    if (column.Depth() != 0 || binding.table_index != pushdown_info.table_index ||
		        binding.column_index.GetIndex() >= pushdown_info.column_indexes.size()) {
			    representable = false;
			    return nullptr;
		    }
		    auto &index = pushdown_info.column_indexes[binding.column_index.GetIndex()];
		    if (index.IsVirtualColumn() || index.IsPushdownExtract() || index.HasType()) {
			    representable = false;
			    return nullptr;
		    }
		    return column.WithBinding(ColumnBinding(TableIndex(ExtraOperatorInfo::FILE_FILTER_TABLE_INDEX),
		                                            ProjectionIndex(index.GetPrimaryIndex())));
	    });
	if (!representable) {
		retained.reset();
		return;
	}
	retained->push_back(std::move(filter));
}

unique_ptr<MultiFileList> HiveMultiFileReader::ComplexFilterPushdown(ClientContext &context, MultiFileList &files,
                                                                     const MultiFileOptions &options,
                                                                     MultiFilePushdownInfo &pushdown_info,
                                                                     vector<unique_ptr<Expression>> &filters) {
	auto &info = ScanInfo();
	if (filters.empty()) {
		return nullptr;
	}
	auto &hive_list = files.Cast<HiveMultiFileList>();
	auto path_filters = PathFilters(pushdown_info, filters);
	if (info.partition_keys.empty()) {
		return FileListWithPathFilters(hive_list, std::move(path_filters));
	}
	auto projections = PartitionKeyProjections(info, pushdown_info.column_ids, pushdown_info.column_names);
	if (projections.empty()) {
		return FileListWithPathFilters(hive_list, std::move(path_filters));
	}
	// A filter that can be evaluated with the partition values alone decides whether the partition is read at all,
	// before its directory is listed. Such a filter is then true of every row read and is removed, as DuckDB's own
	// hive partitioning does: kept, the optimizer would cost it a second time (a range filter keeps a fifth of the
	// rows the pruning already narrowed down).
	// first use of the partitions: loaded here, with the filters known. A projected table derives its partitions with
	// the filters on one key applied to that key's values, before the cross product
	unordered_set<idx_t> pruning_filters;
	if (info.projection && !info.PartitionsLoaded()) {
		vector<unique_ptr<ExpressionKeyFilter>> key_filters(info.partition_keys.size());
		for (idx_t filter_index = 0; filter_index < filters.size(); filter_index++) {
			auto key = SingleKeyOf(*filters[filter_index], pushdown_info.table_index, projections);
			if (!key.IsValid()) {
				continue;
			}
			auto &key_filter = key_filters[key.GetIndex()];
			if (!key_filter) {
				key_filter = make_uniq<ExpressionKeyFilter>(context, info, pushdown_info.table_index, projections,
				                                            key.GetIndex());
			}
			key_filter->Add(*filters[filter_index], filter_index);
		}
		vector<optional_ptr<const PartitionProjection::KeyFilter>> pointers;
		for (auto &key_filter : key_filters) {
			pointers.emplace_back(key_filter.get());
		}
		// a filter that narrowed its key pruned partitions, as EXPLAIN reports it
		auto narrowed = info.DerivePartitions(context, pointers);
		for (idx_t key = 0; key < narrowed.size(); key++) {
			if (narrowed[key] && key_filters[key]) {
				auto indexes = key_filters[key]->PruningFilterIndexes();
				pruning_filters.insert(indexes.begin(), indexes.end());
			}
		}
	}
	auto candidates = hive_list.PartitionIndexes();
	auto partitions = info.Partitions(context);
	unordered_set<idx_t> decided_filters;
	HivePartitionPruner pruner(context, info, *partitions, pushdown_info.table_index, projections);
	auto partitions_to_read = pruner.PartitionsToRead(*candidates, filters, pruning_filters, decided_filters);
	AddPruningFiltersToExtraInfo(pushdown_info.extra_info, filters, pruning_filters);
	// the first pushdown of this scan starts the retained filters; a later one (a predicate pushed into a materialized
	// CTE) adds to them. filtered_files is set below on every pushdown; total_files is not for a product over 2^64
	if (!pushdown_info.extra_info.filtered_files.IsValid()) {
		pushdown_info.extra_info.file_filter_expressions = vector<unique_ptr<Expression>>();
	}
	vector<unique_ptr<Expression>> remaining_filters;
	for (idx_t filter_index = 0; filter_index < filters.size(); filter_index++) {
		if (decided_filters.find(filter_index) == decided_filters.end()) {
			remaining_filters.push_back(std::move(filters[filter_index]));
		} else {
			RetainFileFilter(pushdown_info, std::move(filters[filter_index]));
		}
	}
	filters = std::move(remaining_filters);
	// reported as files in EXPLAIN, but these are partitions: nothing has been listed yet; a projected table reports
	// every partition its parameters describe, pruned ones included
	pushdown_info.extra_info.total_files =
	    info.projection ? ProjectedPartitionCount(info) : optional_idx(candidates->size());
	pushdown_info.extra_info.filtered_files = partitions_to_read.size();
	if (partitions_to_read.size() == candidates->size()) {
		return FileListWithPathFilters(hive_list, std::move(path_filters));
	}
	auto result = make_uniq<HiveMultiFileList>(context, scan_info, std::move(partitions_to_read));
	result->SetPathFilters(std::move(path_filters));
	return std::move(result);
}

unique_ptr<MultiFileList> HiveMultiFileList::DynamicFilterPushdown(MultiFileDynamicPushdownInfo &info) const {
	auto &scan = *scan_info;
	if (scan.partition_keys.empty() || !info.filters.HasFilters()) {
		return nullptr;
	}
	struct PartitionKeyFilter {
		const ExpressionFilter &filter;
		idx_t partition_key_index;
		const LogicalType &type;
	};
	vector<PartitionKeyFilter> key_filters;
	for (auto &entry : info.filters) {
		auto primary_index = info.column_indexes[entry.GetIndex()].GetPrimaryIndex();
		if (IsVirtualColumn(primary_index)) {
			continue;
		}
		auto key_index = scan.GetPartitionKeyIndex(info.column_names[primary_index].GetIdentifierName());
		if (key_index == DConstants::INVALID_INDEX) {
			continue;
		}
		auto &filter =
		    ExpressionFilter::GetExpressionFilter(entry.Filter(), "HiveMultiFileList::DynamicFilterPushdown");
		key_filters.push_back({filter, key_index, info.column_types[primary_index]});
	}
	if (key_filters.empty()) {
		return nullptr;
	}
	// join filters are optional filters, which fold to true as expressions: evaluate the filter they wrap instead
	auto candidates = PartitionIndexes();
	auto partitions = scan.Partitions(info.context);
	vector<idx_t> kept;
	for (auto partition_index : *candidates) {
		auto &partition = (*partitions)[partition_index];
		bool keep = true;
		for (auto &key_filter : key_filters) {
			auto &key = scan.partition_keys[key_filter.partition_key_index];
			auto value = GlueTypes::PartitionValue(info.context, key, partition.values[key_filter.partition_key_index],
			                                       key_filter.type);
			if (!key_filter.filter.EvaluateWithConstant(info.context, value)) {
				keep = false;
				break;
			}
		}
		if (keep) {
			kept.push_back(partition_index);
		}
	}
	if (kept.size() == candidates->size()) {
		return nullptr;
	}
	auto result = make_uniq<HiveMultiFileList>(info.context, scan_info, std::move(kept));
	result->path_filters = path_filters;
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Per file
//===--------------------------------------------------------------------===//
//! The size and modification time the listing reported for the file, asked of the file system when it did not
static FileMetadata DataFileMetadata(ClientContext &context, const OpenFileInfo &file) {
	FileMetadata result;
	if (file.extended_info) {
		auto &options = file.extended_info->options;
		auto size = options.find("file_size");
		if (size != options.end() && !size->second.IsNull()) {
			result.file_size = size->second.GetValue<int64_t>();
		}
		auto last_modified = options.find("last_modified");
		if (last_modified != options.end() && !last_modified->second.IsNull()) {
			result.last_modification_time = last_modified->second.GetValue<timestamp_t>();
		}
	}
	if (result.file_size < 0 || !result.last_modification_time.IsFinite()) {
		auto &fs = FileSystem::GetFileSystem(context);
		auto handle = fs.OpenFile(file, FileFlags::FILE_FLAGS_READ);
		auto stats = handle->Stats();
		if (result.file_size < 0) {
			result.file_size = stats.file_size;
		}
		if (!result.last_modification_time.IsFinite()) {
			result.last_modification_time = stats.last_modification_time;
		}
	}
	return result;
}

void HiveMultiFileReader::FinalizeBind(MultiFileReaderData &reader_data, const MultiFileOptions &file_options,
                                       const MultiFileReaderBindData &options,
                                       const vector<MultiFileColumnDefinition> &global_columns,
                                       const vector<ColumnIndex> &global_column_ids, ClientContext &context,
                                       optional_ptr<MultiFileReaderGlobalState> global_state) {
	// The first constant registered for a column wins, so the partition values go in before the base runs: with a
	// union schema (the JSON reader's default) the base would otherwise fill every column a file lacks, partition
	// columns included, with NULL.
	auto &info = ScanInfo();
	case_insensitive_set_t local_names;
	for (auto &local_column : reader_data.reader->GetColumns()) {
		local_names.insert(local_column.name.GetIdentifierName());
	}
	optional_ptr<const GluePartitionInfo> partition;
	if (!info.partition_keys.empty()) {
		partition = &info.GetPartitionOfFile(reader_data.reader->GetFileName());
		vector<idx_t> data_columns;
		for (auto &column_id : global_column_ids) {
			if (column_id.IsVirtualColumn()) {
				continue;
			}
			auto column_index = column_id.GetPrimaryIndex();
			if (info.GetPartitionKeyIndex(global_columns[column_index].name.GetIdentifierName()) ==
			    DConstants::INVALID_INDEX) {
				data_columns.push_back(column_index);
			}
		}
		info.CheckPartitionColumns(context, *partition, data_columns);
	}
	auto &reader = *reader_data.reader;
	bool file_metadata_read = false;
	FileMetadata file_metadata;
	for (idx_t i = 0; i < global_column_ids.size(); i++) {
		auto &column_id = global_column_ids[i];
		if (column_id.IsVirtualColumn()) {
			auto virtual_id = column_id.GetPrimaryIndex();
			if (virtual_id == COLUMN_IDENTIFIER_PATH) {
				reader_data.constant_map.Add(MultiFileGlobalIndex(i), Value(reader.GetFileName()));
			} else if (virtual_id == COLUMN_IDENTIFIER_FILE_SIZE ||
			           virtual_id == COLUMN_IDENTIFIER_FILE_MODIFIED_TIME) {
				if (!file_metadata_read) {
					file_metadata = DataFileMetadata(context, reader.file);
					file_metadata_read = true;
				}
				Value value;
				if (virtual_id == COLUMN_IDENTIFIER_FILE_SIZE) {
					value = file_metadata.file_size < 0 ? Value(LogicalType::BIGINT)
					                                    : Value::BIGINT(file_metadata.file_size);
				} else {
					auto &last_modified = file_metadata.last_modification_time;
					value = last_modified.IsFinite() ? Value::TIMESTAMPTZ(timestamp_tz_t(last_modified))
					                                 : Value(LogicalType::TIMESTAMP_TZ);
				}
				reader_data.constant_map.Add(MultiFileGlobalIndex(i), std::move(value));
			}
			continue;
		}
		auto &global_column = global_columns[column_id.GetPrimaryIndex()];
		auto &name = global_column.name.GetIdentifierName();
		auto key_index = info.GetPartitionKeyIndex(name);
		if (key_index != DConstants::INVALID_INDEX) {
			// a partition column is a constant: the value Glue stores for the file's partition
			auto &key = info.partition_keys[key_index];
			auto value = GlueTypes::PartitionValue(context, key, partition->values[key_index], global_column.type);
			reader_data.constant_map.Add(MultiFileGlobalIndex(i), std::move(value));
			continue;
		}
		if (local_names.find(name) == local_names.end()) {
			// a data column the file does not have (added to the table after the file was written) reads as NULL
			auto &type = column_id.HasType() ? column_id.GetScanType() : global_column.type;
			reader_data.constant_map.Add(MultiFileGlobalIndex(i), Value(type));
		}
	}
	// the filename / file_index virtual columns
	MultiFileReader::FinalizeBind(reader_data, file_options, options, global_columns, global_column_ids, context,
	                              global_state);
}

//! A parquet BYTE_ARRAY column without a STRING annotation (Impala, older Hive and parquet-mr writers) reads as a
//! BLOB when the table has a binary column (binary_as_string = false, BindHiveScan), while Glue declares this column
//! 'string'. The reader's cast of that BLOB to VARCHAR would escape every non-ASCII byte (\xC3\xBC for ü); the bytes
//! are the text, so decode() them as UTF-8 instead, as Hive and Trino do, which fails when they are not UTF-8. Only a
//! column's own cast is replaced: the same bytes inside a LIST, STRUCT or MAP are converted by the reader's nested
//! cast and keep the escaped form.
static void DecodeBlobAsText(ClientContext &context, unique_ptr<Expression> &expr) {
	if (!expr || !BoundCastExpression::IsCast(*expr)) {
		return;
	}
	// the whole type, not the id: a cast to an alias of VARCHAR such as JSON must keep its own conversion
	auto &cast = expr->Cast<BoundFunctionExpression>();
	if (cast.GetReturnType() != LogicalType::VARCHAR ||
	    BoundCastExpression::Child(cast).GetReturnType() != LogicalType::BLOB) {
		return;
	}
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(BoundCastExpression::ChildMutable(cast)));
	FunctionBinder function_binder(context);
	expr = function_binder.BindScalarFunction(DEFAULT_SCHEMA, "decode", std::move(children));
}

ReaderInitializeType HiveMultiFileReader::InitializeReader(MultiFileReaderData &reader_data,
                                                           const MultiFileBindData &bind_data,
                                                           const vector<MultiFileColumnDefinition> &global_columns,
                                                           const vector<ColumnIndex> &global_column_ids,
                                                           optional_ptr<TableFilterSet> table_filters,
                                                           ClientContext &context, MultiFileGlobalState &gstate) {
	if (IsTextFileFormat(ScanInfo().file_format)) {
		// partition-column filters were applied by pruning the file list; nothing reaches read_csv/read_json
		table_filters = nullptr;
	}
	auto result = MultiFileReader::InitializeReader(reader_data, bind_data, global_columns, global_column_ids,
	                                                table_filters, context, gstate);
	if (ScanInfo().file_format == HiveFileFormat::PARQUET) {
		// without a binary column the reader reads unannotated BYTE_ARRAY columns as text itself (binary_as_string)
		if (HasBinaryColumn(ScanInfo())) {
			for (auto &expr : reader_data.expressions) {
				DecodeBlobAsText(context, expr);
			}
			// a filter pushed into the reader evaluates the column's conversion there, on a copy of the expression
			for (auto &entry : reader_data.reader->expression_map) {
				DecodeBlobAsText(context, entry.second.expression);
			}
		}
		return result;
	}
	if (!ScanInfo().csv_options.serde_fields) {
		return result;
	}
	if (!reader_data.reader->expression_map.empty()) {
		throw InternalException("Hive text table '%s': a filter was pushed into read_csv", ScanInfo().Describe());
	}
	auto &csv_options = ScanInfo().csv_options;
	for (auto &expr : reader_data.expressions) {
		if (!expr) {
			continue;
		}
		csv_options.ConvertField(context, expr);
	}
	return result;
}

//===--------------------------------------------------------------------===//
// The scan as a standard reader call (functions/hive_reader_call.hpp)
//===--------------------------------------------------------------------===//
//! The scan info of a Hive scan this build of the extension bound: its multi-file reader is this build's
static optional_ptr<const HiveScanInfo> BoundHiveScanInfo(const LogicalGet &get) {
	if (get.function.GetName() != "hive_scan" || !get.bind_data) {
		return nullptr;
	}
	auto bind_data = dynamic_cast<const MultiFileBindData *>(get.bind_data.get());
	if (!bind_data || !bind_data->multi_file_reader) {
		return nullptr;
	}
	auto reader = dynamic_cast<const HiveMultiFileReader *>(bind_data->multi_file_reader.get());
	if (!reader) {
		return nullptr;
	}
	return &reader->ScanInfo();
}

//! The `schema` option over the data columns, keyed by name: every file is mapped onto them by name, a column a file
//! lacks reads as NULL and one of another type is cast, as HiveMultiFileReader maps a file onto the table's columns
static Value DataColumnsSchema(const HiveScanInfo &info, const MultiFileBindData &bind_data) {
	child_list_t<LogicalType> entry_fields;
	entry_fields.emplace_back("name", LogicalType::VARCHAR);
	entry_fields.emplace_back("type", LogicalType::VARCHAR);
	entry_fields.emplace_back("default_value", LogicalType::VARCHAR);
	vector<Value> keys;
	vector<Value> entries;
	for (idx_t i = 0; i < bind_data.names.size() && i < bind_data.types.size(); i++) {
		auto &name = bind_data.names[i].GetIdentifierName();
		if (info.GetPartitionKeyIndex(name) != DConstants::INVALID_INDEX) {
			continue;
		}
		child_list_t<Value> entry;
		entry.emplace_back("name", Value(name));
		entry.emplace_back("type", Value(bind_data.types[i].ToString()));
		entry.emplace_back("default_value", Value(LogicalType::VARCHAR));
		keys.emplace_back(name);
		entries.push_back(Value::STRUCT(std::move(entry)));
	}
	return Value::MAP(LogicalType::VARCHAR, LogicalType::STRUCT(std::move(entry_fields)), std::move(keys),
	                  std::move(entries));
}

//! Whether the scan reads its column 'index' as the table declares it. The optimizer can push the type of a cast over a
//! column into a csv scan (type_pushdown) and take the cast out of the plan, which no reader call can say
static bool ScanTypeIsTableType(const HiveScanInfo &info, const MultiFileBindData &bind_data, idx_t index) {
	for (idx_t i = 0; i < info.names.size() && i < info.types.size(); i++) {
		if (StringUtil::CIEquals(info.names[i].GetIdentifierName(), bind_data.names[index].GetIdentifierName())) {
			return info.types[i] == bind_data.types[index];
		}
	}
	return false;
}

//! A data column of the scan, of the table's type, as an expression over the reader's column: the conversion of a field
//! read as text that InitializeReader gives the scan (HiveCSVOptions::FieldConversion)
static unique_ptr<ParsedExpression> ReaderColumn(const HiveScanInfo &info, const Identifier &name,
                                                 const LogicalType &type) {
	if (info.file_format != HiveFileFormat::CSV || !info.csv_options.serde_fields) {
		return make_uniq<ColumnRefExpression>(name);
	}
	return info.csv_options.GetFieldReaderExpression(name, type);
}

optional<HiveReaderCall> HiveScanGetReaderCall(const LogicalGet &get) {
	auto info = BoundHiveScanInfo(get);
	if (!info || (info->file_format == HiveFileFormat::PARQUET && HasBinaryColumn(*info))) {
		return nullopt;
	}
	// a reader given the files by path would not read them with the scan's credentials
	if (!info->file_secret.empty()) {
		return nullopt;
	}
	auto &bind_data = get.bind_data->Cast<MultiFileBindData>();
	HiveReaderCall call;
	call.function = ReaderFunctionName(info->file_format);
	for (auto &parameter : info->reader_parameters) {
		call.parameters[parameter.first] = parameter.second;
	}
	if (info->file_format == HiveFileFormat::PARQUET || info->file_format == HiveFileFormat::AVRO) {
		call.parameters["schema"] = DataColumnsSchema(*info, bind_data);
	}
	call.parameters["hive_partitioning"] = Value::BOOLEAN(false);
	for (idx_t i = 0; i < bind_data.names.size() && i < bind_data.types.size(); i++) {
		if (!ScanTypeIsTableType(*info, bind_data, i)) {
			return nullopt;
		}
		if (info->GetPartitionKeyIndex(bind_data.names[i].GetIdentifierName()) != DConstants::INVALID_INDEX) {
			continue;
		}
		call.columns.push_back(ReaderColumn(*info, bind_data.names[i], bind_data.types[i]));
	}
	return std::move(call);
}

optional<vector<unique_ptr<ParsedExpression>>> HiveScanGetFilePartitionValues(const LogicalGet &get,
                                                                              const string &path) {
	auto info = BoundHiveScanInfo(get);
	if (!info || info->partition_keys.empty()) {
		return nullopt;
	}
	// the listing spells a path as the file system does; the caller may spell it another way (s3://b//x for s3://b/x)
	auto listed_path = path;
	if (!info->FindPartitionIndexOfFile(listed_path).IsValid()) {
		listed_path = Path::Normalize(path);
		if (!info->FindPartitionIndexOfFile(listed_path).IsValid()) {
			return nullopt;
		}
	}
	auto &partition = info->GetPartitionOfFile(listed_path);
	auto &bind_data = get.bind_data->Cast<MultiFileBindData>();
	vector<unique_ptr<ParsedExpression>> values;
	for (idx_t key = 0; key < info->partition_keys.size() && key < partition.values.size(); key++) {
		for (idx_t i = 0; i < bind_data.names.size() && i < bind_data.types.size(); i++) {
			if (!StringUtil::CIEquals(bind_data.names[i].GetIdentifierName(), info->partition_keys[key])) {
				continue;
			}
			if (!ScanTypeIsTableType(*info, bind_data, i)) {
				return nullopt;
			}
			auto &text = partition.values[key];
			auto &type = bind_data.types[i];
			// GlueTypes::PartitionValue, the cast done by the caller
			unique_ptr<ParsedExpression> value;
			if (GlueTypes::PartitionValueIsNull(text, type)) {
				value = make_uniq<CastExpression>(type, ConstantExpression::FromValue(Value()));
			} else if (type.id() == LogicalTypeId::VARCHAR) {
				value = ConstantExpression::FromValue(Value(text));
			} else {
				value = make_uniq<CastExpression>(type, ConstantExpression::FromValue(Value(text)));
			}
			value->SetAlias(bind_data.names[i]);
			values.push_back(std::move(value));
			break;
		}
	}
	if (values.size() != info->partition_keys.size()) {
		return nullopt;
	}
	return std::move(values);
}

//! A constant spelled as the SQL export spells one, with its type
static unique_ptr<ParsedExpression> ExportedConstant(const Value &value) {
	auto exported = BoundExpressionSQLExporter::Export(BoundConstantExpression(value), {});
	if (exported.HasError()) {
		return nullptr;
	}
	return std::move(exported.GetValue());
}

//! The reader call over 'files', its named parameters in name order
static unique_ptr<TableRef> ReaderCallRef(const HiveReaderCall &call, const vector<string> &files) {
	vector<Value> file_values;
	for (auto &file : files) {
		file_values.emplace_back(file);
	}
	vector<unique_ptr<ParsedExpression>> arguments;
	auto file_list = ExportedConstant(Value::LIST(LogicalType::VARCHAR, std::move(file_values)));
	if (!file_list) {
		return nullptr;
	}
	arguments.push_back(std::move(file_list));
	vector<Identifier> names;
	for (auto &parameter : call.parameters) {
		names.push_back(parameter.first);
	}
	std::sort(names.begin(), names.end(), [](const Identifier &left, const Identifier &right) {
		return left.GetIdentifierName() < right.GetIdentifierName();
	});
	for (auto &name : names) {
		auto value = ExportedConstant(call.parameters.find(name)->second);
		if (!value) {
			return nullptr;
		}
		arguments.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
		                                                    make_uniq<ColumnRefExpression>(name), std::move(value)));
	}
	auto function = make_uniq<TableFunctionRef>();
	function->function = SQLExportHelpers::SystemFunction(Identifier(call.function), std::move(arguments));
	return std::move(function);
}

//! A scan without reader calls: a Glue table is read by name, as an export without to_sql reads it
static TableFunctionToSQLResult ReadTableByName(const LogicalGet &get, string reason) {
	auto table = get.GetTable();
	if (!table) {
		return {nullptr, std::move(reason)};
	}
	auto reference = make_uniq<BaseTableRef>();
	reference->SetQualifiedName(table->schema.GetQualifiedName(table->name));
	return {std::move(reference), {}};
}

//! The scan as the reader calls that read its files, one per partition, UNION ALLed, each selecting every column of the
//! scan in order (a partition key as the partition's value). Without files, a relation of the columns with no rows.
static TableFunctionToSQLResult HiveScanToSQL(ClientContext &, const LogicalGet &get) {
	auto info = BoundHiveScanInfo(get);
	if (!info) {
		return {nullptr, "hive_scan"};
	}
	for (auto &index : get.GetColumnIds()) {
		if (index.IsVirtualColumn() && !index.IsEmptyColumn()) {
			return ReadTableByName(get, "virtual_column");
		}
	}
	auto call = HiveScanGetReaderCall(get);
	if (!call) {
		return ReadTableByName(get, "reader_call");
	}
	auto &bind_data = get.bind_data->Cast<MultiFileBindData>();
	// the files of each partition, the partitions in the order the scan lists them
	vector<vector<string>> partition_files;
	unordered_map<idx_t, idx_t> read_of_partition;
	for (auto &file : bind_data.file_list->GetAllFiles()) {
		idx_t read = 0;
		if (!info->partition_keys.empty()) {
			auto partition_index = info->FindPartitionIndexOfFile(file.path);
			if (!partition_index.IsValid()) {
				return ReadTableByName(get, "partition_values");
			}
			read = read_of_partition.emplace(partition_index.GetIndex(), partition_files.size()).first->second;
		}
		if (read == partition_files.size()) {
			partition_files.emplace_back();
		}
		partition_files[read].push_back(file.path);
	}
	vector<unique_ptr<QueryNode>> reads;
	for (auto &files : partition_files) {
		optional<vector<unique_ptr<ParsedExpression>>> partition_values;
		if (!info->partition_keys.empty()) {
			partition_values = HiveScanGetFilePartitionValues(get, files[0]);
			if (!partition_values) {
				return ReadTableByName(get, "partition_values");
			}
		}
		auto read = make_uniq<SelectNode>();
		idx_t data_column = 0;
		for (auto &name : bind_data.names) {
			auto key_index = info->GetPartitionKeyIndex(name.GetIdentifierName());
			if (key_index == DConstants::INVALID_INDEX) {
				D_ASSERT(data_column < call->columns.size());
				read->select_list.push_back(call->columns[data_column++]->Copy());
			} else {
				read->select_list.push_back(std::move((*partition_values)[key_index]));
			}
		}
		read->from_table = ReaderCallRef(*call, files);
		if (!read->from_table) {
			return ReadTableByName(get, "reader_parameter");
		}
		reads.push_back(std::move(read));
	}
	if (reads.empty()) {
		auto empty = make_uniq<SelectNode>();
		for (idx_t i = 0; i < bind_data.names.size() && i < bind_data.types.size(); i++) {
			auto column = ExportedConstant(Value(bind_data.types[i]));
			if (!column) {
				return ReadTableByName(get, "column_type");
			}
			column->SetAlias(bind_data.names[i]);
			empty->select_list.push_back(std::move(column));
		}
		empty->from_table = make_uniq<EmptyTableRef>();
		empty->where_clause = ConstantExpression::FromValue(Value::BOOLEAN(false));
		reads.push_back(std::move(empty));
	}
	auto statement = make_uniq<SelectStatement>();
	if (reads.size() == 1) {
		statement->node = std::move(reads[0]);
	} else {
		auto union_all = make_uniq<SetOperationNode>();
		union_all->setop_type = SetOperationType::UNION;
		union_all->setop_all = true;
		union_all->children = std::move(reads);
		statement->node = std::move(union_all);
	}
	return {make_uniq<SubqueryRef>(std::move(statement)), {}};
}

} // namespace duckdb
