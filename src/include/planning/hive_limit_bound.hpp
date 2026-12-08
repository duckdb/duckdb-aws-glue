#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

namespace duckdb {

//! Before the optimizer runs, marks the Hive scan that only a constant LIMIT and projections read
//! (HiveScanInfo::limit_bound), so it is planned without an estimate
class HiveLimitBoundScans : public OptimizerExtension {
public:
	static constexpr const char *SETTING = "glue_limit_bound_max_rows";
	static constexpr idx_t DEFAULT_MAX_ROWS = 50;

	HiveLimitBoundScans();

	static void PreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb
