#include "planning/glue_hive_insert.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/logging/logger.hpp"

#include "api/glue_api.hpp"
#include "catalog/glue_catalog.hpp"
#include "core/helpers.hpp"
#include "core/hive_location.hpp"
#include "planning/hive_query_cache.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Statistics of the files an INSERT or CREATE TABLE AS writes
//===--------------------------------------------------------------------===//
void GlueHiveInsert::AddTableStatistics(ClientContext &context, const vector<GlueBasicStatistics> &files) const {
	GlueBasicStatistics written;
	for (auto &file : files) {
		if (!written.TryAdd(file)) {
			// a count past 64 bits is not one
			RemoveStatistics(context, {});
			return;
		}
	}
	GlueBasicStatistics bound;
	// a table bound without statistics has none to add to
	if (!is_ctas && !GlueBasicStatistics::TryRead(table_info.parameters, bound)) {
		return;
	}
	try {
		GlueAPI::AddTableStatistics(context, catalog, table_info.schema_name, table_info.name, written);
	} catch (std::exception &ex) {
		DUCKDB_LOG_WARNING(context, "Could not add the statistics of the files written to Hive table '%s.%s': %s",
		                   table_info.schema_name, table_info.name, ErrorData(ex).RawMessage());
		RemoveStatistics(context, {});
	}
}

void GlueHiveInsert::CheckNewPartitionDirectories(ClientContext &context, vector<GluePartitionStatistics> &partitions,
                                                  const unordered_map<string, vector<string>> &written) const {
	// a directory CREATE TABLE AS writes to held no data files
	if (is_ctas) {
		return;
	}
	vector<reference<GluePartitionStatistics>> created;
	for (auto &partition : partitions) {
		if (partition.created && partition.statistics) {
			created.push_back(partition);
		}
	}
	if (created.size() > max_partition_listings) {
		for (auto &partition : created) {
			partition.get().statistics.reset();
		}
		return;
	}
	// the statement's listing, not one kept for the connection (glue_cache_listings), which may miss files added since;
	// one listed earlier in this statement can only miss the files this write added, which do not count
	auto cache = HiveQueryCache::Get(context);
	RunInParallel(context, created.size(), [&](idx_t i) {
		auto &partition = created[i].get();
		bool other_files = true;
		try {
			if (!LocationHasGlob(partition.location)) {
				vector<OpenFileInfo> listed;
				cache->ReadDirectoryListing(context, partition.location, false,
				                            [&](MultiFileList &listing) { listed = listing.GetAllFiles(); });
				other_files = HiveLocation::HasFilesNotWritten(
				    HiveLocation::DataFiles(std::move(listed), partition.location), written.at(partition.location));
			}
		} catch (std::exception &) {
			// not known, so neither are the statistics
		}
		if (other_files) {
			partition.statistics.reset();
		}
	});
}

void GlueHiveInsert::AddPartitionStatistics(ClientContext &context, const vector<string> &written_files,
                                            const vector<GlueBasicStatistics> &file_statistics,
                                            const vector<GluePartitionInput> &registered,
                                            const vector<GluePartitionInput> &already_existing) const {
	unordered_map<string, vector<string>> directory_files;
	unordered_map<string, optional<GlueBasicStatistics>> directory_statistics;
	for (idx_t i = 0; i < file_statistics.size(); i++) {
		auto &file = written_files[i];
		auto directory = file.substr(0, file.find_last_of('/'));
		directory_files[directory].push_back(file);
		auto entry = directory_statistics.emplace(directory, GlueBasicStatistics()).first;
		if (entry->second && !entry->second->TryAdd(file_statistics[i])) {
			// a count past 64 bits is not one
			entry->second.reset();
		}
	}
	set<vector<string>> existed;
	for (auto &partition : already_existing) {
		existed.insert(partition.values);
	}
	vector<GluePartitionStatistics> partitions;
	vector<vector<string>> touched;
	for (auto &partition : registered) {
		GluePartitionStatistics entry;
		entry.values = partition.values;
		entry.location = partition.location;
		entry.created = existed.find(partition.values) == existed.end();
		auto statistics = directory_statistics.find(partition.location);
		if (statistics != directory_statistics.end()) {
			entry.statistics = statistics->second;
		}
		partitions.push_back(std::move(entry));
		touched.push_back(partition.values);
	}
	try {
		CheckNewPartitionDirectories(context, partitions, directory_files);
		GlueAPI::AddPartitionStatistics(context, catalog, table_info.schema_name, table_info.name, partitions);
	} catch (std::exception &ex) {
		DUCKDB_LOG_WARNING(context, "Could not add the statistics of the files written to Hive table '%s.%s': %s",
		                   table_info.schema_name, table_info.name, ErrorData(ex).RawMessage());
		RemoveStatistics(context, touched);
	}
}

void GlueHiveInsert::RemoveStatistics(ClientContext &context, const vector<vector<string>> &partitions) const {
	auto &database_name = table_info.schema_name;
	auto &table_name = table_info.name;
	try {
		if (table_info.partition_keys.empty()) {
			GlueAPI::RemoveTableStatistics(context, catalog, database_name, table_name);
		} else {
			GlueAPI::RemovePartitionStatistics(context, catalog, database_name, table_name, partitions);
		}
	} catch (std::exception &ex) {
		DUCKDB_LOG_WARNING(context,
		                   "Could not remove the statistics of Hive table '%s.%s', which miss the files written: %s",
		                   database_name, table_name, ErrorData(ex).RawMessage());
	}
}

} // namespace duckdb
