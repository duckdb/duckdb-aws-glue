#pragma once

#include "duckdb/optimizer/optimizer_extension.hpp"

namespace duckdb {

//! Before the optimizer runs, marks the Hive scan that only a constant LIMIT and projections read
//! (HiveScanInfo::limit_bound), so it is planned without an estimate
class HiveLimitBoundScans : public OptimizerExtension {
public:
	HiveLimitBoundScans();

	static void PreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb
