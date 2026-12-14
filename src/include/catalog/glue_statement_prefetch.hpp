#pragma once

namespace duckdb {
class SQLStatement;
struct PlannerExtensionInput;

//! Before binding, looks a statement's Glue tables up with GetTable calls running at the same time
struct GlueStatementPrefetch {
	static void PreBind(PlannerExtensionInput &input, SQLStatement &statement);
};

} // namespace duckdb
