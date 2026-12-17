#include "planning/stats/hive_stats.hpp"
#include "core/hive_location.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "api/glue_api.hpp"
#include "catalog/glue_catalog.hpp"
#include "core/glue_log_types.hpp"
#include "core/glue_types.hpp"
#include "planning/hive_multi_file_reader.hpp"
#include "planning/hive_query_cache.hpp"

#include <cmath>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Table sample
//===--------------------------------------------------------------------===//
struct HivePartitionSize {
	idx_t files = 0;
	idx_t bytes = 0;
};

//! The measurement of the files listed for a table: one directory, or the partitions of a root listing's first page
struct HiveTableSample {
	//! The directory was listed; false when the format is not measured or the listing failed
	bool listed = false;
	//! The data files listed, their total size, and the smallest and largest of them
	idx_t files = 0;
	optional_idx bytes;
	idx_t min_file_size = 0;
	idx_t max_file_size = 0;
	//! The rows and size of the file measured, the largest
	optional_idx file_rows;
	optional_idx file_bytes;
	//! The files and bytes of each partition listed (of a partitioned table): the totals above are over these
	unordered_map<idx_t, HivePartitionSize> partition_sizes;
};

//===--------------------------------------------------------------------===//
// Cardinality sample
//===--------------------------------------------------------------------===//
//! The uncompressed size a gzip file records in its last four bytes (modulo 4 GiB, and of its last member only)
static optional_idx GzipUncompressedSize(FileSystem &fs, const OpenFileInfo &file) {
	auto handle = fs.OpenFile(file, FileFlags::FILE_FLAGS_READ);
	if (!handle) {
		return optional_idx();
	}
	auto compressed_size = static_cast<idx_t>(handle->GetFileSize());
	if (compressed_size < 4) {
		return optional_idx();
	}
	uint8_t trailer[4];
	handle->Read(trailer, sizeof(trailer), compressed_size - sizeof(trailer));
	auto size = idx_t(trailer[0]) | idx_t(trailer[1]) << 8 | idx_t(trailer[2]) << 16 | idx_t(trailer[3]) << 24;
	// text compresses, so a recorded size below the compressed one has wrapped past 4 GiB
	if (size < compressed_size) {
		return optional_idx();
	}
	return size;
}

//! List ONE directory of a table and open ONE of its files, once per query, so every scan's cost reflects the data.
//!
//! This is the trick read_parquet already plays -- it globs and binds on the first file. We skip that path because
//! Glue gives us the schema, so we take the row count from a file.
//! Files in line-oriented formats such as csv and json read a bounded prefix, count its lines,
//! and scale the average line length over the file. csv and newline-delimited json are one row per line. There is no
//! footer to ask.
static optional_idx SampleLineOrientedRowsPerFile(ClientContext &context, const OpenFileInfo &file,
                                                  idx_t header_lines) {
	static constexpr idx_t SAMPLE_BYTES = 65536;
	// zstd records its uncompressed size only optionally, and the scan cannot decompress the others at all
	for (auto extension : {".zst", ".snappy", ".lz4", ".bz2", ".deflate"}) {
		if (StringUtil::EndsWith(file.path, extension)) {
			return optional_idx();
		}
	}
	auto &fs = FileSystem::GetFileSystem(context);
	auto gzip = IsFileCompressed(file.path, FileCompressionType::GZIP);
	optional_idx gzip_size;
	if (gzip) {
		gzip_size = GzipUncompressedSize(fs, file);
		if (!gzip_size.IsValid()) {
			return optional_idx();
		}
	}
	auto compression = gzip ? FileCompressionType::GZIP : FileCompressionType::UNCOMPRESSED;
	auto handle = fs.OpenFile(file, FileFlags::FILE_FLAGS_READ | compression);
	if (!handle) {
		return optional_idx();
	}
	// sizes and lines are counted uncompressed
	auto file_size = gzip ? gzip_size.GetIndex() : static_cast<idx_t>(handle->GetFileSize());
	if (file_size == 0) {
		return optional_idx();
	}
	string buffer(MinValue<idx_t>(file_size, SAMPLE_BYTES), '\0');
	// sequentially, since a compressed stream cannot be read at an offset
	auto sample_size = static_cast<idx_t>(handle->Read(reinterpret_cast<void *>(&buffer[0]), buffer.size()));
	idx_t lines = 0;
	for (idx_t i = 0; i < sample_size; i++) {
		if (buffer[i] == '\n') {
			lines++;
		}
	}
	if (lines == 0) {
		return optional_idx();
	}
	// rounded, not truncated: a file the sample reads whole has exactly its lines, which the division can miss by one
	auto rows = static_cast<idx_t>(
	    std::llround(static_cast<double>(file_size) * static_cast<double>(lines) / static_cast<double>(sample_size)));
	rows = rows > header_lines ? rows - header_lines : 0;
	return MaxValue<idx_t>(rows, 1);
}

//! The rows of one data file: from the footer for parquet, from the lines of a bounded prefix for csv and json
static optional_idx RowsInFile(ClientContext &context, const MultiFileBindData &bind_data, const HiveScanInfo &info,
                               const OpenFileInfo &file) {
	switch (info.file_format) {
	case HiveFileFormat::PARQUET: {
		// the row count is in the footer, and the format's own reader is the only thing that can read it. Parquet is
		// bound with no named parameters, so a reader built from default options reads the file as the scan will
		auto options = bind_data.interface->InitializeOptions(context, nullptr);
		// a throwaway copy of the bind data: Initialize and FinalizeBindData write the opened file's numbers into it,
		// and the real bind data must not be rewritten behind the running scan
		auto probe = bind_data.Copy();
		auto &probe_data = probe->Cast<MultiFileBindData>();
		auto reader = bind_data.multi_file_reader->CreateReader(context, file, *options, bind_data.file_options,
		                                                        *probe_data.interface);
		if (!reader) {
			return optional_idx();
		}
		probe_data.Initialize(std::move(reader));
		probe_data.interface->FinalizeBindData(probe_data);
		// file_count 1 makes the format report that one file's rows rather than an extrapolation over the list
		auto rows = probe_data.interface->GetCardinality(context, probe_data, 1);
		if (rows && rows->has_estimated_cardinality) {
			return rows->estimated_cardinality;
		}
		return optional_idx();
	}
	case HiveFileFormat::CSV:
	case HiveFileFormat::JSON:
		// no reader is built for these: they are bound with a dialect and an explicit column list that fresh options
		// would not reproduce. Counting lines needs none of it
		return SampleLineOrientedRowsPerFile(context, file, info.csv_options.skip_lines);
	case HiveFileFormat::AVRO:
		return optional_idx();
	}
	return optional_idx();
}

//! Empty when the listing gave no size, modification time or etag, which tell a rewritten file from the one counted
static string FileRowsKey(const HiveScanInfo &info, const OpenFileInfo &file) {
	if (!file.extended_info) {
		return string();
	}
	auto key = file.path;
	for (auto &name : {"file_size", "last_modified", "etag"}) {
		auto entry = file.extended_info->options.find(name);
		if (entry == file.extended_info->options.end() || entry->second.IsNull()) {
			return string();
		}
		key += "\x1f" + entry->second.ToString();
	}
	return key + "\x1f" + HiveFileFormatToString(info.file_format) + "\x1f" + to_string(info.csv_options.skip_lines);
}

//! A csv or json file's count is kept with the connection's listings (glue_cache_listings)
static optional_idx MeasuredFileRows(ClientContext &context, const MultiFileBindData &bind_data,
                                     const HiveMultiFileList &files, const OpenFileInfo &file) {
	auto &info = files.ScanInfo();
	string key;
	if ((info.file_format == HiveFileFormat::CSV || info.file_format == HiveFileFormat::JSON) &&
	    files.CachesListings()) {
		key = FileRowsKey(info, file);
		if (!key.empty()) {
			auto rows = FindCachedFileRows(context, key);
			if (rows.IsValid()) {
				return rows;
			}
		}
	}
	auto rows = RowsInFile(context, bind_data, info, file);
	if (!key.empty() && rows.IsValid()) {
		CacheFileRows(context, key, rows.GetIndex());
	}
	return rows;
}

//! Measure the table a scan reads, the first time a scan of it asks in this query. It measures files, which a
//! predicate does not change: the predicate only decides how many partitions a scan reads.
static HiveTableSample MeasureTable(ClientContext &context, const MultiFileBindData &bind_data,
                                    const HiveMultiFileList &files) {
	HiveTableSample sample;
	auto &info = files.ScanInfo();
	if (info.file_format == HiveFileFormat::AVRO) {
		// no bounded way to count avro rows without an avro reader, so there is nothing to list for
		return sample;
	}
	try {
		auto listed = files.ListSampleDirectory();
		sample.listed = true;
		sample.files = listed.size();
		// The file measured is the largest of the partitions the scan reads: the largest carries the least per-file
		// format overhead, so it is the least misleading one, and a file of a partition the scan does not read is
		// not opened. The others listed only count with their sizes.
		unordered_set<idx_t> reading;
		// nor one of a partition stored differently than the table: the scan's reader can not open it
		unordered_set<idx_t> unreadable;
		if (!info.partition_keys.empty()) {
			auto partition_indexes = files.PartitionIndexes();
			reading.insert(partition_indexes->begin(), partition_indexes->end());
			auto partitions = info.Partitions(context);
			for (idx_t i = 0; i < partitions->size(); i++) {
				if (info.PartitionStorageMismatch((*partitions)[i]).HasError()) {
					unreadable.insert(i);
				}
			}
		}
		auto readable = [&](const OpenFileInfo &file) {
			return info.partition_keys.empty() || unreadable.count(info.GetPartitionIndexOfFile(file.path)) == 0;
		};
		auto measurable = [&](const OpenFileInfo &file) {
			return info.partition_keys.empty() ||
			       (readable(file) && reading.count(info.GetPartitionIndexOfFile(file.path)) > 0);
		};
		optional_idx measured;
		idx_t measured_size = 0;
		idx_t bytes = 0;
		idx_t sized = 0;
		for (idx_t i = 0; i < listed.size(); i++) {
			auto size = ListedFileSize(listed[i]);
			if (!size.IsValid()) {
				continue;
			}
			if (sized == 0 || size.GetIndex() < sample.min_file_size) {
				sample.min_file_size = size.GetIndex();
			}
			sample.max_file_size = MaxValue(sample.max_file_size, size.GetIndex());
			if (measurable(listed[i]) && (!measured.IsValid() || size.GetIndex() > measured_size)) {
				measured_size = size.GetIndex();
				measured = i;
			}
			bytes += size.GetIndex();
			sized++;
		}
		// a file the listing gave no size for counts as an average one
		auto average_file_size = sized > 0 ? bytes / sized : 0;
		if (sized > 0) {
			sample.bytes = bytes + average_file_size * (listed.size() - sized);
		}
		if (!info.partition_keys.empty()) {
			for (auto &file : listed) {
				auto &partition = sample.partition_sizes[info.GetPartitionIndexOfFile(file.path)];
				partition.files++;
				auto size = ListedFileSize(file);
				partition.bytes += size.IsValid() ? size.GetIndex() : average_file_size;
			}
		}
		if (listed.empty()) {
			return sample;
		}
		if (!measured.IsValid()) {
			// no sizes listed: the first file the scan reads
			for (idx_t i = 0; i < listed.size() && !measured.IsValid(); i++) {
				if (measurable(listed[i])) {
					measured = i;
				}
			}
		}
		for (idx_t i = 0; i < listed.size() && !measured.IsValid(); i++) {
			if (readable(listed[i])) {
				measured = i;
			}
		}
		if (!measured.IsValid()) {
			return sample;
		}
		auto &file = listed[measured.GetIndex()];
		sample.file_bytes = ListedFileSize(file);
		sample.file_rows = MeasuredFileRows(context, bind_data, files, file);
	} catch (std::exception &ex) {
		// costing must not fail a query: the scan reports a directory or file it cannot read
		ErrorData error(ex);
		DUCKDB_LOG_WARNING(context, "Could not sample Hive table '%s' for its cardinality: %s", info.Describe(),
		                   error.RawMessage());
	}
	return sample;
}

//! Estimate without listing; the format's own cardinality asks for GetFileCount(500), which lists while planning
static unique_ptr<NodeStatistics> UnsampledCardinality(ClientContext &context, const MultiFileBindData &bind_data) {
	auto count_info = bind_data.file_list->GetFileCount();
	auto estimated_file_count = count_info.count;
	if (count_info.type != FileExpansionType::ALL_FILES_EXPANDED) {
		estimated_file_count *= 2;
	}
	return bind_data.interface->GetCardinality(context, bind_data, estimated_file_count);
}

string HiveScanInfo::CacheKey() const {
	if (catalog_name.empty()) {
		return HiveQueryCache::TableKey(string(), string(), root_location);
	}
	return HiveQueryCache::TableKey(catalog_name, database_name, table_name);
}

//! The sample of the table 'hive_list' reads, measured by the first scan of the table in this query to ask
static shared_ptr<const HiveTableSample> SampleTable(ClientContext &context, const MultiFileBindData &bind_data,
                                                     const HiveMultiFileList &hive_list) {
	auto &info = hive_list.ScanInfo();
	auto key = info.CacheKey();
	if (!info.partition_keys.empty()) {
		// the sample keeps partition sizes by index into the scan's partitions: one sample per partition list
		info.Partitions(context);
		key += "\x1f" + info.PartitionExpression();
	}
	auto entry = HiveQueryCache::Get(context)->GetSample(key);
	annotated_lock_guard<annotated_mutex> guard(entry->lock);
	if (!entry->sample) {
		GlueScanEvent event(info.Describe(), info.scan_id, "sample");
		entry->sample = make_shared_ptr<const HiveTableSample>(MeasureTable(context, bind_data, hive_list));
		if (entry->sample->listed) {
			event.files = entry->sample->files;
		}
		event.Finish();
		DUCKDB_LOG(context, GlueScanLogType, event);
	}
	return entry->sample;
}

idx_t HiveFooterStatisticsMaxFiles(ClientContext &context) {
	Value setting;
	if (context.TryGetCurrentSetting("hive_footer_statistics_max_files", setting) && !setting.IsNull()) {
		// SET checks the bound; DBConfig::SetOptionByName does not
		return MinValue<idx_t>(setting.GetValue<idx_t>(), HIVE_FOOTER_STATISTICS_MAX_FILES_LIMIT);
	}
	return HIVE_FOOTER_STATISTICS_DEFAULT_MAX_FILES;
}

//! The footers of every file of the table 'bind_data' scans, read by the reader's own maximum_files_for_stats on a
//! copy of its bind data, which the optimizer only hands out const
vector<shared_ptr<BaseUnionData>> HiveScanInfo::ReadFooters(ClientContext &context, const MultiFileBindData &bind_data,
                                                            idx_t max_files) const {
	auto reading = unique_ptr_cast<FunctionData, MultiFileBindData>(bind_data.Copy());
	// the scan's own list, so the files it lists are the ones the scan reads
	reading->file_list = bind_data.file_list;
	reading->file_options.maximum_files_for_stats = max_files;
	GlueScanEvent event(Describe(), scan_id, "footers");
	try {
		reading->interface->ReadFilesForStatistics(context, *reading);
	} catch (std::exception &ex) {
		// costing must not fail a query: the scan reports a location it cannot list
		ErrorData error(ex);
		if (error.Type() == ExceptionType::INTERRUPT) {
			throw;
		}
		DUCKDB_LOG_WARNING(context, "Could not read the footers of Hive table '%s': %s", Describe(),
		                   error.RawMessage());
		return {};
	}
	event.files = reading->union_readers.size();
	event.Finish();
	DUCKDB_LOG(context, GlueScanLogType, event);
	return std::move(reading->union_readers);
}

string HiveScanInfo::FootersCacheKey(bool path_filtered) const {
	// the footers are read with the scan's binary_as_string, which follows its schema
	auto key = CacheKey();
	auto binary_as_string = reader_parameters.find("binary_as_string");
	if (binary_as_string != reader_parameters.end()) {
		key += "\x1f" + binary_as_string->second.ToString();
	}
	// Different path filters read different files, whose footer bounds cannot be shared between scans.
	if (path_filtered) {
		key += StringUtil::Format("\x1fpath_filters\x1f%llu", scan_id);
	}
	return key;
}

unique_ptr<MultiFileBindData> HiveScanInfo::FooterStatisticsBindData(ClientContext &context,
                                                                     const MultiFileBindData &bind_data) const {
	if (!ReadsFooterStatistics()) {
		return nullptr;
	}
	auto &hive_list = bind_data.file_list->Cast<HiveMultiFileList>();
	auto entry = HiveQueryCache::Get(context)->GetFooters(FootersCacheKey(hive_list.HasPathFilters()));
	vector<shared_ptr<BaseUnionData>> footers;
	{
		annotated_lock_guard<annotated_mutex> guard(entry->lock);
		if (!entry->read) {
			entry->read = true;
			auto max_files = HiveFooterStatisticsMaxFiles(context);
			if (max_files > 0) {
				entry->footers = ReadFooters(context, bind_data, max_files);
			}
		}
		footers = entry->footers;
	}
	if (footers.empty()) {
		return nullptr;
	}
	// FIXME: the footers stay in this copy, so the scan reads them again when it opens its files. Core can avoid that
	// by reading the footers only once statistics are asked for, into the scan's own bind data
	auto result = unique_ptr_cast<FunctionData, MultiFileBindData>(bind_data.Copy());
	result->file_list = bind_data.file_list;
	result->union_readers = std::move(footers);
	return result;
}

//! Cardinality of a Hive scan: the files listed for the table, measured once per query, scaled to the partitions
//! this scan reads. Replaces a constant: without it a 40-row dimension table and a 200,000-row fact table cost the
//! same, and csv and json are estimated at one row.
unique_ptr<NodeStatistics> HiveScanCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<MultiFileBindData>();
	auto &hive_list = bind_data.file_list->Cast<HiveMultiFileList>();
	auto &info = hive_list.ScanInfo();
	// no join order or build side depends on a limit-bound scan's estimate, which would load every partition
	if (info.limit_bound && !info.partition_keys.empty() && !info.PartitionsLoaded()) {
		return nullptr;
	}
	// pruning has already happened by the time the cardinality is asked for, so these are the partitions read
	auto partitions = info.partition_keys.empty() ? idx_t(1) : hive_list.PartitionIndexes()->size();
	if (partitions == 0) {
		return make_uniq<NodeStatistics>(0);
	}
	if (info.format_cardinality) {
		auto footer_data = info.FooterStatisticsBindData(context, bind_data);
		if (footer_data) {
			// the row counts of the footers of every file
			return info.format_cardinality(context, footer_data.get());
		}
	}
	auto sample_ptr = SampleTable(context, bind_data, hive_list);
	auto &sample = *sample_ptr;
	if (!sample.file_rows.IsValid()) {
		if (sample.listed && sample.files == 0 && info.partition_keys.empty()) {
			// the only directory of the table holds no data file
			return make_uniq<NodeStatistics>(0);
		}
		return UnsampledCardinality(context, bind_data);
	}
	// The files and bytes the scan reads: those of its partitions the listing saw, and for each of the rest the
	// average of the partitions it saw
	auto files = static_cast<double>(sample.files);
	auto bytes = sample.bytes.IsValid() ? static_cast<double>(sample.bytes.GetIndex()) : 0.0;
	// the rows the bytes of each partition read imply at a conservative width: the floor below
	static constexpr idx_t ESTIMATED_BYTES_PER_ROW = 100;
	idx_t bytes_rows = 0;
	if (!info.partition_keys.empty() && !sample.partition_sizes.empty()) {
		auto seen = static_cast<double>(sample.partition_sizes.size());
		auto average_files = files / seen;
		auto average_bytes = bytes / seen;
		files = 0;
		bytes = 0;
		for (auto partition_index : *hive_list.PartitionIndexes()) {
			auto entry = sample.partition_sizes.find(partition_index);
			if (entry == sample.partition_sizes.end()) {
				files += average_files;
				bytes += average_bytes;
				bytes_rows += static_cast<idx_t>(average_bytes) / ESTIMATED_BYTES_PER_ROW;
			} else {
				files += static_cast<double>(entry->second.files);
				bytes += static_cast<double>(entry->second.bytes);
				bytes_rows += entry->second.bytes / ESTIMATED_BYTES_PER_ROW;
			}
		}
	} else {
		files *= static_cast<double>(partitions);
		bytes *= static_cast<double>(partitions);
	}
	// An estimate, never a max: max_cardinality is a bound the optimizer may rely on, and the files listed say
	// nothing about the size of the rest.
	//
	// Files of about one size hold about one number of rows, so the measured file stands in for all of them and the
	// answer is exact when they are equal -- which is the normal shape, one similar file per INSERT. Once they differ
	// by more than a factor of two the count says nothing (10 rows beside 90,000 is two files either way) and only
	// bytes carry the difference.
	double rows;
	if (sample.bytes.IsValid() && sample.file_bytes.IsValid() && sample.file_bytes.GetIndex() > 0 &&
	    sample.max_file_size > sample.min_file_size * 2) {
		rows = bytes / static_cast<double>(sample.file_bytes.GetIndex()) *
		       static_cast<double>(sample.file_rows.GetIndex());
	} else {
		rows = static_cast<double>(sample.file_rows.GetIndex()) * files;
	}
	// The listing may have seen a single near-empty partition (a one-row parquet file is mostly format overhead), and
	// scaling it to the partitions read then prices a large table at ~one row per partition. The file-size weighting
	// above cannot see that: with one file per partition min_file_size equals max_file_size. So floor each partition's
	// rows at what its bytes imply.
	if (partitions > 1 && sample.bytes.IsValid()) {
		rows = MaxValue<double>(rows, static_cast<double>(bytes_rows));
	}
	return make_uniq<NodeStatistics>(MaxValue<idx_t>(static_cast<idx_t>(rows + 0.5), files > 0 ? 1 : 0));
}

//===--------------------------------------------------------------------===//
// Partition column statistics
//===--------------------------------------------------------------------===//
//! Statistics for a partition column, from the values of the partitions the scan will read. We get the
//! complete set of values the column takes and can derive min/max, the distinct count and has-null.
//! Columns that are not partition keys are left to the format's own function.
unique_ptr<BaseStatistics> HivePartitionStatistics(ClientContext &context, TableFunctionGetStatisticsInput &input) {
	auto &bind_data = input.bind_data->Cast<MultiFileBindData>();
	auto &hive_list = bind_data.file_list->Cast<HiveMultiFileList>();
	auto &info = hive_list.ScanInfo();

	// the column is a partition key only when it is a whole top-level column of the table
	idx_t key_index = DConstants::INVALID_INDEX;
	if (input.column_index.HasPrimaryIndex() && !input.column_index.HasChildren()) {
		auto column_id = input.column_index.GetPrimaryIndex();
		if (column_id < bind_data.columns.size()) {
			key_index = info.GetPartitionKeyIndex(bind_data.columns[column_id].name.GetIdentifierName());
		}
	}
	if (key_index == DConstants::INVALID_INDEX) {
		// a data column, a struct field or a virtual column: the format merges the footers of every file
		if (!info.format_statistics) {
			return nullptr;
		}
		auto footer_data = info.FooterStatisticsBindData(context, bind_data);
		if (!footer_data) {
			return info.format_statistics(context, input);
		}
		TableFunctionGetStatisticsInput footer_input(footer_data.get(), input.column_index);
		return info.format_statistics(context, footer_input);
	}
	// off by default: key statistics can cost a join on the key its run-time partition pruning
	Value enabled;
	if (!context.TryGetCurrentSetting("glue_enable_partition_key_statistics", enabled) || enabled.IsNull() ||
	    !enabled.GetValue<bool>()) {
		return nullptr;
	}

	// the partitions left after pruning: filter pushdown runs before statistics are asked for
	auto partition_indexes = hive_list.PartitionIndexes();
	if (partition_indexes->empty()) {
		return nullptr;
	}
	auto &type = bind_data.columns[input.column_index.GetPrimaryIndex()].type;
	unique_ptr<BaseStatistics> result;
	value_set_t distinct_values;
	auto partitions = info.Partitions(context);
	for (auto partition_index : *partition_indexes) {
		auto &partition = (*partitions)[partition_index];
		if (key_index >= partition.values.size()) {
			// Glue registered the partition with fewer values than the table has keys
			return nullptr;
		}
		Value value;
		try {
			// the value as the scan emits it: the hive NULL sentinel mapped to NULL, converted to the column's declared
			// type. The same call the scan and the pruning use, so none of the three can disagree about a partition
			value =
			    GlueTypes::PartitionValue(context, info.partition_keys[key_index], partition.values[key_index], type);
		} catch (std::exception &) {
			// a value the column's type cannot hold: reading the partition would fail, but planning must not
			return nullptr;
		}
		auto value_stats = BaseStatistics::FromConstant(value);
		if (!result) {
			result = value_stats.ToUnique();
		} else {
			// a union of single values, not an accumulation over rows: expand the bounds and claim nothing more
			result->Merge(value_stats, StatsMergeType::EXPAND_BOUNDS);
		}
		distinct_values.insert(std::move(value));
	}
	// every value of the column is a partition value, so the count is exact rather than estimated
	result->SetDistinctCount(distinct_values.size());
	return result;
}

} // namespace duckdb
