#include "catalog/glue_table_prefetch.hpp"

#include "api/glue_api.hpp"
#include "catalog/glue_catalog.hpp"
#include "catalog/glue_schema_entry.hpp"
#include "catalog/glue_table_set.hpp"
#include "catalog/glue_transaction.hpp"

#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/transaction/transaction.hpp"

#include <algorithm>

namespace duckdb {

static constexpr idx_t GLUE_MAX_LIST_TABLES_PARALLELISM = 32;

void GlueTablePrefetchState::SetScannedSchemas(vector<string> names) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	scanned_schemas = std::move(names);
	scanned_table_scans = 0;
	in_window.clear();
}

vector<string> GlueTablePrefetchState::TakeWindow(const string &current, idx_t window) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	vector<string> names;
	if (++scanned_table_scans < 2 || in_window.count(current)) {
		return names;
	}
	auto position = std::find(scanned_schemas.begin(), scanned_schemas.end(), current);
	for (; position != scanned_schemas.end() && names.size() < window; ++position) {
		in_window.insert(*position);
		names.push_back(*position);
	}
	return names;
}

void GlueTablePrefetchState::Reset() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	scanned_schemas.clear();
	scanned_table_scans = 0;
	in_window.clear();
}

GlueTablePrefetch::GlueTablePrefetch(GlueCatalog &catalog) : catalog(catalog) {
}

void GlueTablePrefetch::RememberScannedSchemas(ClientContext &context, vector<string> names) {
	auto cache = GlueTransactionCache::Of(context, catalog);
	if (!cache) {
		return;
	}
	// the order Catalog::GetAllSchemas visits them in
	std::sort(names.begin(), names.end(),
	          [](const string &left, const string &right) { return Identifier(left) < Identifier(right); });
	cache->prefetch_state.SetScannedSchemas(std::move(names));
}

void GlueTablePrefetch::PrefetchTables(ClientContext &context, const string &schema_name) {
	Value setting;
	idx_t parallelism = 1;
	if (context.TryGetCurrentSetting("glue_list_tables_parallelism", setting) && !setting.IsNull()) {
		parallelism = setting.GetValue<idx_t>();
	}
	auto cache = GlueTransactionCache::Of(context, catalog);
	if (parallelism <= 1 || !cache) {
		return;
	}
	parallelism = MinValue<idx_t>(parallelism, GLUE_MAX_LIST_TABLES_PARALLELISM);
	// The transaction's own state, held only while the window is chosen: the Glue calls below run without a lock, so
	// another connection's scan does not wait for them, and this scan can be interrupted
	auto window = cache->prefetch_state.TakeWindow(schema_name, parallelism);
	auto &schemas = catalog.GetSchemas();
	vector<string> to_list;
	vector<glue_entry_set_id_t> set_ids;
	for (auto &name : window) {
		auto entry = schemas.GetCachedEntry(name);
		if (!entry) {
			continue;
		}
		auto set_id = entry->Cast<GlueSchemaEntry>().tables.Id();
		// Claimed, so that a scan reaching it meanwhile waits for this listing and does not repeat it
		if (cache->TryBeginPrefetch(set_id)) {
			to_list.push_back(name);
			set_ids.push_back(set_id);
		}
	}
	if (to_list.empty()) {
		return;
	}
	vector<GlueDatabaseTables> listed;
	try {
		listed = GlueAPI::GetTablesOfDatabases(context, catalog, to_list, parallelism);
	} catch (...) {
		for (auto set_id : set_ids) {
			cache->EndPrefetch(set_id, nullptr);
		}
		throw;
	}
	for (idx_t i = 0; i < to_list.size(); i++) {
		cache->EndPrefetch(set_ids[i], listed[i].fetched ? &listed[i].tables : nullptr);
	}
}

namespace {

//! The base tables a statement names, minus its CTE names (the collector of duckdb-iceberg#1646)
class StatementTableCollector {
public:
	void VisitStatement(SQLStatement &statement) {
		switch (statement.type) {
		case StatementType::SELECT_STATEMENT:
			VisitNode(statement.Cast<SelectStatement>().node.get());
			break;
		case StatementType::INSERT_STATEMENT:
			VisitNode(statement.Cast<InsertStatement>().node.get());
			break;
		case StatementType::EXPLAIN_STATEMENT: {
			auto &explain = statement.Cast<ExplainStatement>();
			if (explain.stmt) {
				VisitStatement(*explain.stmt);
			}
			break;
		}
		case StatementType::CREATE_STATEMENT: {
			auto &create = statement.Cast<CreateStatement>();
			if (create.info && create.info->type == CatalogType::TABLE_ENTRY) {
				auto &query = create.info->Cast<CreateTableInfo>().query;
				if (query) {
					VisitNode(query->node.get());
				}
			}
			break;
		}
		default:
			break;
		}
	}

public:
	vector<QualifiedName> tables;

private:
	void VisitNode(optional_ptr<QueryNode> node) {
		if (node) {
			VisitQueryNode(*node);
		}
	}
	void VisitQueryNode(QueryNode &node) {
		for (auto &cte : node.cte_map.map) {
			cte_names.insert(cte.first.GetIdentifierName());
			// visited here too so that the CTE names inside it are recorded
			if (cte.second && cte.second->query_node) {
				VisitQueryNode(*cte.second->query_node);
			}
		}
		ParsedExpressionIterator::EnumerateQueryNodeChildren(
		    node, [&](unique_ptr<ParsedExpression> &child) { VisitExpression(*child); },
		    [&](TableRef &ref) { VisitTableRef(ref); });
	}
	void VisitExpression(ParsedExpression &expression) {
		if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expression.Cast<SubqueryExpression>().Subquery();
			if (subquery && subquery->node) {
				VisitQueryNode(*subquery->node);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](ParsedExpression &child) { VisitExpression(child); });
	}
	void VisitTableRef(TableRef &ref) {
		if (ref.type != TableReferenceType::BASE_TABLE) {
			return;
		}
		auto &name = ref.Cast<BaseTableRef>().GetQualifiedName();
		if (name.Catalog().empty() && name.Schema().empty() && cte_names.count(name.Name().GetIdentifierName())) {
			return;
		}
		tables.push_back(name);
	}

private:
	case_insensitive_set_t cte_names;
};

//! Glue keeps names in lower case; other characters may be pattern characters of GetTables' Expression
bool IsPlainName(const string &name) {
	return !name.empty() && name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == string::npos;
}

//! The Glue catalog binding finds 'name' in first, its database in 'database'; null when another catalog holds it
//! first. A subset of core's GetCatalogEntries, which is not exported: a wrong guess costs a name in an expression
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

//! Warms the transaction's cache with the uncached 'names', one GetTables per Expression chunk
void FetchTables(ClientContext &context, GlueCatalog &catalog, const string &database, const vector<string> &names) {
	// GetTables' Expression is at most 2048 bytes
	constexpr idx_t MAX_EXPRESSION_LENGTH = 2048;
	// the cache exists only once the Glue transaction has started
	Transaction::Get(context, catalog);
	auto cache = GlueTransactionCache::Of(context, catalog);
	if (!cache) {
		return;
	}
	unordered_set<string> wanted;
	vector<string> expressions;
	for (auto &name : names) {
		if (cache->HasTable(database, name) || !wanted.insert(name).second) {
			continue;
		}
		if (expressions.empty() || expressions.back().size() + 1 + name.size() > MAX_EXPRESSION_LENGTH) {
			expressions.push_back(name);
		} else {
			expressions.back() += "|" + name;
		}
	}
	for (auto &expression : expressions) {
		vector<GlueTableInfo> tables;
		try {
			tables = GlueAPI::GetTables(context, catalog, database, /*single_page=*/false, /*has_more=*/nullptr,
			                            /*throw_if_denied=*/true, expression);
		} catch (const GlueException &ex) {
			ErrorData error(ex);
			if (!ex.access_denied) {
				DUCKDB_LOG_WARNING(context, "Not prefetching the tables of Glue database '%s', GetTables failed: %s",
				                   database, error.RawMessage());
			} else if (!catalog.table_prefetch_forbidden.exchange(true)) {
				DUCKDB_LOG_WARNING(context,
				                   "GetTables refused on Glue database '%s', tables are looked up one by one: %s",
				                   database, error.RawMessage());
			}
			return;
		}
		for (auto &table : tables) {
			// only the names asked for, should Glue match more
			if (!wanted.count(StringUtil::Lower(table.name))) {
				continue;
			}
			// warms only, as GlueTableSet::BulkLoadTableInfo: a value already cached wins
			auto info = make_shared_ptr<const GlueTableInfo>(std::move(table));
			cache->GetTable(database, info->name, [&info]() { return info; });
		}
	}
}

} // namespace

void GlueTablePrefetch::PreBind(PlannerExtensionInput &input, SQLStatement &statement) {
	auto &context = input.context;
	if (!GlueTableSet::BatchTableLookups(context)) {
		return;
	}
	try {
		StatementTableCollector collector;
		collector.VisitStatement(statement);
		CatalogEntryRetriever retriever(context);
		reference_map_t<GlueCatalog, map<string, vector<string>>> names;
		for (auto &name : collector.tables) {
			auto table = StringUtil::Lower(name.Name().GetIdentifierName());
			string database;
			// qualified as binding does: in 'x.t', x is a catalog when one is attached as x
			auto catalog =
			    IsPlainName(table) ? GlueCatalogOf(context, Binder::BindTableName(retriever, name), database) : nullptr;
			if (catalog) {
				names[*catalog][database].push_back(std::move(table));
			}
		}
		for (auto &catalog : names) {
			for (auto &database : catalog.second) {
				if (!catalog.first.get().table_prefetch_forbidden) {
					FetchTables(context, catalog.first, database.first, database.second);
				}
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
