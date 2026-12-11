#pragma once

namespace duckdb {
class SQLStatement;
struct PlannerExtensionInput;

//! Before binding, fetches a statement's Glue tables with one GetTables per database
struct GlueStatementPrefetch {
	static void PreBind(PlannerExtensionInput &input, SQLStatement &statement);
};

} // namespace duckdb
