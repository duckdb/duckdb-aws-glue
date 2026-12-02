#include "core/hive_location.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"

namespace duckdb {

string ComparableLocation(const string &location) {
	auto result = location;
	StringUtil::RTrim(result, "/");
	auto scheme = StringUtil::Lower(result.substr(0, 6));
	if (scheme == "s3a://" || scheme == "s3n://") {
		result = "s3://" + result.substr(6);
	} else if (StringUtil::Lower(result.substr(0, 5)) == "s3://") {
		result = "s3://" + result.substr(5);
	}
	return result;
}

bool LocationsOverlap(const string &a, const string &b) {
	return a == b || StringUtil::StartsWith(a, b + "/") || StringUtil::StartsWith(b, a + "/");
}

string LocationScheme(const string &location) {
	auto end = location.find("://");
	if (end == string::npos) {
		return string();
	}
	return StringUtil::Lower(location.substr(0, end));
}

bool IsS3Scheme(const string &scheme) {
	return scheme == "s3" || scheme == "s3a" || scheme == "s3n";
}

bool LocationHasGlob(const string &location) {
	return FileSystem::HasGlob(location);
}

unique_ptr<MultiFileList> ListLocation(FileSystem &fs, const string &location) {
	return fs.GlobFileList(location + "/**", FileGlobOptions::ALLOW_EMPTY);
}

vector<OpenFileInfo> HiveLocation::DataFiles(vector<OpenFileInfo> listed, const string &location) {
	auto prefix = location;
	StringUtil::RTrim(prefix, "/");
	prefix += "/";
	vector<OpenFileInfo> result;
	for (auto &file : listed) {
		if (IsDataFile(file, prefix)) {
			result.push_back(std::move(file));
		}
	}
	return result;
}

vector<OpenFileInfo> HiveLocation::ListDataFiles(FileSystem &fs, const string &location) {
	auto directory = location;
	StringUtil::RTrim(directory, "/");
	return DataFiles(ListLocation(fs, directory)->GetAllFiles(), directory);
}

bool HiveLocation::HasFilesNotWritten(const vector<OpenFileInfo> &data_files, const vector<string> &except) {
	unordered_set<string> skipped;
	for (auto &path : except) {
		skipped.insert(ComparableLocation(path));
	}
	for (auto &file : data_files) {
		if (skipped.find(ComparableLocation(file.path)) == skipped.end()) {
			return true;
		}
	}
	return false;
}

bool HiveLocation::HasDataFiles(FileSystem &fs, const string &location, const vector<string> &except) {
	if (LocationHasGlob(location)) {
		return true;
	}
	return HasFilesNotWritten(ListDataFiles(fs, location), except);
}

Path HivePartitionDirectory(const vector<string> &keys, const vector<string> &values) {
	D_ASSERT(keys.size() == values.size());
	Path result;
	for (idx_t i = 0; i < keys.size(); i++) {
		auto value = values[i] == HivePartitioning::DEFAULT_PARTITION_NAME ? values[i]
		                                                                   : HivePartitioning::EscapeValue(values[i]);
		result = result.Join(HivePartitioning::Escape(keys[i]) + "=" + value);
	}
	return result;
}

optional_idx ListedFileSize(const OpenFileInfo &file) {
	if (!file.extended_info) {
		return optional_idx();
	}
	idx_t size;
	if (!file.extended_info->TryGetOption("file_size", size)) {
		return optional_idx();
	}
	return size;
}

bool IsDataFile(const OpenFileInfo &file, const string &prefix) {
	auto path = ComparableLocation(file.path);
	auto base = ComparableLocation(prefix) + "/";
	if (!StringUtil::StartsWith(path, base)) {
		return false;
	}
	auto components = StringUtil::Split(path.substr(base.size()), '/');
	for (auto &component : components) {
		if (component.empty() || component[0] == '_' || component[0] == '.') {
			return false;
		}
	}
	if (components.empty() || StringUtil::EndsWith(components.back(), "_$folder$")) {
		return false;
	}
	// a zero-byte object holds no rows in any format the reader opens
	auto size = ListedFileSize(file);
	return !size.IsValid() || size.GetIndex() > 0;
}

} // namespace duckdb
