#include "catalog/glue_statement_prefetch.hpp"

#include "api/glue_api.hpp"
#include "catalog/glue_catalog.hpp"
#include "catalog/glue_statement_table_collector.hpp"
#include "catalog/glue_table_set.hpp"
#include "catalog/glue_transaction.hpp"

#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/transaction/transaction.hpp"

namespace duckdb {

static constexpr idx_t GLUE_MAX_PREFETCH_TABLES_PARALLELISM = 32;

namespace {

//! A name with characters other than letters, digits and '_' is seldom a Glue table, and often a file ('f.csv',
//! 's3://...'): under USE of a Glue database binding looks it up there before its replacement scan, so a prefetch
//! would only add a second GetTable
bool IsPlainName(const string &name) {
	return !name.empty() && name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == string::npos;
}

//! The Glue catalog (and database) binding looks 'name' up in first, chosen as core's file-local GetCatalogEntries
//! does; else null
optional_ptr<GlueCatalog> GlueCatalogOf(ClientContext &context, const QualifiedName &name, string &database) {
	auto &search_path = *ClientData::Get(context).catalog_search_path;
	vector<CatalogSearchEntry> candidates;
	if (!name.Catalog().empty()) {
		if (!name.Schema().empty()) {
			candidates.emplace_back(name.Catalog(), name.Schema());
		}
	} else if (name.Schema().empty()) {
		candidates = search_path.Get();
	} else {
		for (auto &catalog_name : search_path.GetCatalogsForSchema(name.Schema())) {
			candidates.emplace_back(catalog_name, name.Schema());
		}
		if (candidates.empty()) {
			candidates.emplace_back(search_path.GetDefault().GetCatalog(), name.Schema());
		}
	}
	for (auto &candidate : candidates) {
		auto catalog = Catalog::GetCatalogEntry(context, candidate.GetCatalog());
		if (!catalog || candidate.GetSchema().empty()) {
			continue;
		}
		if (catalog->IsDuckCatalog()) {
			try {
				if (catalog->GetEntry(context, CatalogType::TABLE_ENTRY, candidate.GetSchema(), name.Name(),
				                      OnEntryNotFound::RETURN_NULL)) {
					return nullptr;
				}
			} catch (const CatalogException &) {
				// an entry of another type, e.g. a view: binding uses it
				return nullptr;
			}
			continue;
		}
		if (catalog->GetCatalogType() != "glue") {
			return nullptr;
		}
		// as binding names the database, without asking Glue for it (GlueCatalog::TryLookupTableBeforeSchema)
		database = StringUtil::Lower(candidate.GetSchema().GetIdentifierName());
		return catalog->Cast<GlueCatalog>();
	}
	return nullptr;
}

//! Warms the transaction's cache with the uncached 'names' (database, table), 'parallelism' GetTable at a time;
//! returns the throttling error that stopped the lookups, if any
ErrorData WarmStatementTables(ClientContext &context, GlueCatalog &catalog, const set<pair<string, string>> &names,
                              idx_t parallelism) {
	// the cache exists only once the Glue transaction has started
	Transaction::Get(context, catalog);
	auto cache = GlueTransactionCache::Of(context, catalog);
	if (!cache) {
		return ErrorData();
	}
	vector<GlueTableLookup> lookups;
	for (auto &name : names) {
		if (!cache->HasTable(name.first, name.second)) {
			lookups.push_back(GlueTableLookup {name.first, name.second, nullptr});
		}
	}
	// the GetTable binding would send, so the same permission and resource link handling
	auto throttled = GlueAPI::GetTablesByName(context, catalog, lookups, parallelism);
	for (auto &lookup : lookups) {
		// a missing table or a failed request caches nothing: binding asks again and reports it as before
		if (lookup.table) {
			// warms only, as GlueTableSet::BulkLoadTableInfo: a value already cached wins
			cache->GetTable(lookup.database_name, lookup.table->name, [&lookup]() { return lookup.table; });
		}
	}
	return throttled;
}

} // namespace

void GlueStatementPrefetch::PreBind(PlannerExtensionInput &input, SQLStatement &statement) {
	auto &context = input.context;
	if (!GlueTableSet::BatchTableLookups(context)) {
		return;
	}
	try {
		GlueStatementTableCollector collector;
		collector.VisitStatement(statement);
		CatalogEntryRetriever retriever(context);
		reference_map_t<GlueCatalog, set<pair<string, string>>> names;
		for (auto &name : collector.tables) {
			auto table = StringUtil::Lower(name.Name().GetIdentifierName());
			string database;
			// qualified as binding does: in 'x.t', x is a catalog when one is attached as x
			auto catalog = IsPlainName(table) && !collector.IsCTEName(name)
			                   ? GlueCatalogOf(context, Binder::BindTableName(retriever, name), database)
			                   : nullptr;
			if (catalog) {
				names[*catalog].emplace(std::move(database), std::move(table));
			}
		}
		Value setting;
		idx_t parallelism = 1;
		if (context.TryGetCurrentSetting("glue_prefetch_tables_parallelism", setting) && !setting.IsNull()) {
			parallelism = setting.GetValue<idx_t>();
		}
		parallelism = MinValue<idx_t>(parallelism, GLUE_MAX_PREFETCH_TABLES_PARALLELISM);
		for (auto &catalog : names) {
			auto throttled = WarmStatementTables(context, catalog.first, catalog.second, parallelism);
			if (throttled.HasError()) {
				// nothing more is sent before binding, which looks up the rest with the SDK's retries
				DUCKDB_LOG_WARNING(context, "Glue throttled a lookup before binding, binding looks up the rest: %s",
				                   throttled.RawMessage());
				break;
			}
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto type = error.Type();
		if (type == ExceptionType::INTERRUPT || type == ExceptionType::FATAL || type == ExceptionType::INTERNAL) {
			throw;
		}
		DUCKDB_LOG_WARNING(context, "Not prefetching the statement's Glue tables, binding looks them up: %s",
		                   error.RawMessage());
	}
}

} // namespace duckdb
