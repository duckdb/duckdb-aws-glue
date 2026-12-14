#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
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

namespace duckdb {

//! The base tables a statement names, and its CTE names (the collector of duckdb-iceberg#1646)
class GlueStatementTableCollector {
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

} // namespace duckdb
