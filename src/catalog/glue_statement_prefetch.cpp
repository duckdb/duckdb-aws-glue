#include "catalog/glue_statement_prefetch.hpp"

#include "api/glue_api.hpp"
#include "catalog/glue_catalog.hpp"
#include "catalog/glue_table_set.hpp"
#include "catalog/glue_transaction.hpp"

#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/transaction/transaction.hpp"

namespace duckdb {

namespace {

//! The base tables a statement names, and its CTE names (the collector of duckdb-iceberg#1646)
class StatementTableCollector {
public:
	void VisitStatement(SQLStatement &statement) {
		switch (statement.type) {
		case StatementType::SELECT_STATEMENT:
			VisitNode(statement.Cast<SelectStatement>().node.get());
			break;
		case StatementType::INSERT_STATEMENT: {
			auto &insert = statement.Cast<InsertStatement>();
			if (insert.node) {
				// the target is a name, not one of the node's table refs
				tables.push_back(insert.node->qualified_name);
			}
			VisitNode(insert.node.get());
			break;
		}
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

	//! A name binding may resolve to one of the statement's CTEs
	bool IsCTEName(const QualifiedName &name) const {
		return name.Catalog().empty() && name.Schema().empty() && cte_names.count(name.Name().GetIdentifierName());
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
		RecordCTENames(node);
		ParsedExpressionIterator::EnumerateQueryNodeChildren(
		    node, [&](unique_ptr<ParsedExpression> &child) { VisitExpression(*child); },
		    [&](TableRef &ref) { VisitTableRef(ref); });
	}
	//! Core's iterator has no callback for nested query nodes, so their CTE names are collected here
	void RecordCTENames(QueryNode &node) {
		for (auto &cte : node.cte_map.map) {
			cte_names.insert(cte.first.GetIdentifierName());
			if (cte.second && cte.second->query_node) {
				RecordCTENames(*cte.second->query_node);
			}
		}
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			for (auto &child : node.Cast<SetOperationNode>().children) {
				RecordCTENames(*child);
			}
		} else if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
			auto &insert = node.Cast<InsertQueryNode>();
			if (insert.select_statement && insert.select_statement->node) {
				RecordCTENames(*insert.select_statement->node);
			}
		}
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
		if (ref.type == TableReferenceType::SUBQUERY) {
			// core walks the subquery's tables, not its CTE names
			RecordCTENames(*ref.Cast<SubqueryRef>().subquery->node);
		} else if (ref.type == TableReferenceType::BASE_TABLE) {
			tables.push_back(ref.Cast<BaseTableRef>().GetQualifiedName());
		}
	}

private:
	case_insensitive_set_t cte_names;
};

//! Glue keeps names in lower case; other characters may be pattern characters of GetTables' Expression
bool IsPlainName(const string &name) {
	return !name.empty() && name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == string::npos;
}

//! The Glue catalog (and database) binding finds 'name' in, as core's file-local GetCatalogEntries; else null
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
void WarmStatementTables(ClientContext &context, GlueCatalog &catalog, const string &database,
                         const vector<string> &names) {
	// GetTables' Expression is at most 2048 bytes
	constexpr idx_t MAX_EXPRESSION_LENGTH = 2048;
	{
		lock_guard<mutex> guard(catalog.paged_databases_lock);
		if (catalog.paged_databases.count(database)) {
			return;
		}
	}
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
		bool has_more = false;
		try {
			// one page: Glue filters page by page, so later pages are mostly empty; binding looks up the rest
			tables = GlueAPI::GetTables(context, catalog, database, /*single_page=*/true, &has_more,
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
		if (has_more) {
			// larger than one page: later statements leave its tables to binding
			lock_guard<mutex> guard(catalog.paged_databases_lock);
			catalog.paged_databases.insert(database);
			return;
		}
	}
}

} // namespace

void GlueStatementPrefetch::PreBind(PlannerExtensionInput &input, SQLStatement &statement) {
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
			auto catalog = IsPlainName(table) && !collector.IsCTEName(name)
			                   ? GlueCatalogOf(context, Binder::BindTableName(retriever, name), database)
			                   : nullptr;
			if (catalog) {
				names[*catalog][database].push_back(std::move(table));
			}
		}
		for (auto &catalog : names) {
			for (auto &database : catalog.second) {
				if (!catalog.first.get().table_prefetch_forbidden) {
					WarmStatementTables(context, catalog.first, database.first, database.second);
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
