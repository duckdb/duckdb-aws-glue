#include "planning/hive_query_cache.hpp"

#include "core/hive_location.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "api/glue_api.hpp"
#include "catalog/glue_catalog.hpp"
#include "catalog/glue_transaction.hpp"
#include "planning/hive_multi_file_reader.hpp"

namespace duckdb {

static constexpr const char *HIVE_QUERY_CACHE = "glue_hive_query_cache";
static constexpr const char *HIVE_LISTING_CACHE = "glue_listing_cache";

namespace {

//! Everything under 'directory': the directory is a literal path, only the appended /** is a pattern
unique_ptr<MultiFileList> ListRecursively(FileSystem &fs, const string &directory) {
	string literal;
	for (auto c : directory) {
		if (c == '*' || c == '?' || c == '[' || c == '\\') {
			literal += '\\';
		}
		literal += c;
	}
	return fs.GlobFileList(literal + "/**", FileGlobOptions::ALLOW_EMPTY);
}

//! The directory listings of Glue tables, kept across statements under glue_cache_listings
class HiveListingCache : public ClientContextState {
public:
	shared_ptr<MultiFileList> GetListing(ClientContext &context, const string &directory) {
		return listings.Get(context, directory);
	}

	void Drop(const string &directory, const shared_ptr<MultiFileList> &listing) {
		listings.Drop(directory, listing);
	}

	void Clear() {
		listings.Clear();
	}

	void QueryEnd(ClientContext &context) override {
		Value enabled;
		if (!context.TryGetCurrentSetting("glue_cache_listings", enabled) || enabled.IsNull() ||
		    !BooleanValue::Get(enabled)) {
			Clear();
		}
	}

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		if (!GlueTransactionCache::ConnectionScoped(context)) {
			Clear();
		}
	}

	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override {
		Clear();
	}

private:
	HiveDirectoryListings listings;
};

} // namespace

shared_ptr<MultiFileList> HiveDirectoryListings::Get(ClientContext &context, const string &directory) {
	shared_ptr<HiveDirectoryListingEntry> entry;
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		auto &slot = listings[directory];
		if (!slot) {
			slot = make_shared_ptr<HiveDirectoryListingEntry>();
		}
		entry = slot;
	}
	// lock per directory: GlobFileList fetches the first page right away, and listings of other directories must not
	// wait behind it
	annotated_lock_guard<annotated_mutex> guard(entry->lock);
	if (!entry->listing) {
		auto &fs = FileSystem::GetFileSystem(context);
		entry->listing = shared_ptr<MultiFileList>(ListRecursively(fs, directory));
	}
	return entry->listing;
}

void HiveDirectoryListings::Drop(const string &directory, const shared_ptr<MultiFileList> &listing) {
	shared_ptr<HiveDirectoryListingEntry> entry;
	{
		annotated_lock_guard<annotated_mutex> guard(lock);
		auto found = listings.find(directory);
		if (found == listings.end()) {
			return;
		}
		entry = found->second;
	}
	annotated_lock_guard<annotated_mutex> guard(entry->lock);
	if (entry->listing == listing) {
		entry->listing.reset();
	}
}

void HiveDirectoryListings::Clear() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	listings.clear();
}

void ClearHiveListingCache(ClientContext &context) {
	auto cache = context.GetContext().GetRegisteredState().Get<HiveListingCache>(HIVE_LISTING_CACHE);
	if (cache) {
		cache->Clear();
	}
}

shared_ptr<HiveQueryCache> HiveQueryCache::Get(ClientContext &context) {
	return context.GetContext().GetRegisteredState().GetOrCreate<HiveQueryCache>(HIVE_QUERY_CACHE);
}

string HiveQueryCache::TableKey(const string &catalog, const string &database, const string &table) {
	return catalog + "\x1f" + database + "\x1f" + table;
}

void HiveQueryCache::QueryEnd(ClientContext &context) {
	partitions.Clear();
	directory_listings.Clear();
	annotated_lock_guard<annotated_mutex> guard(lock);
	glue_tables.clear();
	samples.clear();
	footers.clear();
	scan_count = 0;
}

idx_t HiveQueryCache::NextScanId() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	return ++scan_count;
}

shared_ptr<GlueTableEntry> HiveQueryCache::GetGlueTable(const string &key) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto &entry = glue_tables[key];
	if (!entry) {
		entry = make_shared_ptr<GlueTableEntry>();
	}
	return entry;
}

shared_ptr<GlueTableEntry> HiveQueryCache::FindGlueTable(const string &key) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto entry = glue_tables.find(key);
	return entry == glue_tables.end() ? nullptr : entry->second;
}

shared_ptr<HiveTableSampleEntry> HiveQueryCache::GetSample(const string &table) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto &entry = samples[table];
	if (!entry) {
		entry = make_shared_ptr<HiveTableSampleEntry>();
	}
	return entry;
}

shared_ptr<HiveFooterEntry> HiveQueryCache::GetFooters(const string &key) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto &entry = footers[key];
	if (!entry) {
		entry = make_shared_ptr<HiveFooterEntry>();
	}
	return entry;
}

static string ListingKey(const string &directory) {
	auto key = directory;
	StringUtil::RTrim(key, "/");
	return key;
}

shared_ptr<MultiFileList> HiveQueryCache::GetDirectoryListing(ClientContext &context, const string &directory,
                                                              bool cache_in_connection) {
	auto key = ListingKey(directory);
	if (cache_in_connection) {
		// the connection's listings (glue_cache_listings): kept for later statements, cleared with the metadata cache
		return context.GetContext()
		    .GetRegisteredState()
		    .GetOrCreate<HiveListingCache>(HIVE_LISTING_CACHE)
		    ->GetListing(context, key);
	}
	return directory_listings.Get(context, key);
}

void HiveQueryCache::ReadDirectoryListing(ClientContext &context, const string &directory, bool cache_in_connection,
                                          const std::function<void(MultiFileList &)> &read) {
	auto listing = GetDirectoryListing(context, directory, cache_in_connection);
	try {
		read(*listing);
	} catch (InterruptException &) {
		throw;
	} catch (...) {
		auto key = ListingKey(directory);
		if (cache_in_connection) {
			auto cache = context.GetContext().GetRegisteredState().Get<HiveListingCache>(HIVE_LISTING_CACHE);
			if (cache) {
				cache->Drop(key, listing);
			}
		} else {
			directory_listings.Drop(key, listing);
		}
		throw;
	}
}

shared_ptr<const vector<GluePartitionInfo>> FindTablePartitions(ClientContext &context, const HiveScanInfo &info) {
	auto entry = HiveQueryCache::Get(context)->FindGlueTable(info.CacheKey());
	if (!entry) {
		return nullptr;
	}
	annotated_lock_guard<annotated_mutex> guard(entry->lock);
	return entry->partitions;
}

} // namespace duckdb
