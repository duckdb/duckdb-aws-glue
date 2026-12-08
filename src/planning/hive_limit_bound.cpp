#include "planning/hive_limit_bound.hpp"

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "planning/hive_multi_file_reader.hpp"

namespace duckdb {

//! Late materialization rewrites a LIMIT above late_materialization_max_rows or with an OFFSET into a join of the scan
//! with a copy of it, after join ordering has estimated the scan: such a scan is not limit-bound
static optional_ptr<LogicalGet> LimitBoundScan(LogicalOperator &op, idx_t max_rows, bool limited = false) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_EXPLAIN:
	case LogicalOperatorType::LOGICAL_PROJECTION:
		break;
	case LogicalOperatorType::LOGICAL_LIMIT: {
		auto &limit = op.Cast<LogicalLimit>();
		if (limited || limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
		    limit.limit_val.GetConstantValue() > max_rows || limit.offset_val.Type() != LimitNodeType::UNSET) {
			return nullptr;
		}
		limited = true;
		break;
	}
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		if (!limited || !op.children.empty() || get.table_filters.HasFilters()) {
			return nullptr;
		}
		return &get;
	}
	default:
		return nullptr;
	}
	if (op.children.size() != 1) {
		return nullptr;
	}
	return LimitBoundScan(*op.children[0], max_rows, limited);
}

static optional_ptr<const HiveScanInfo> HiveScan(const LogicalGet &get) {
	if (get.function.GetName() != "hive_scan" || !get.bind_data) {
		return nullptr;
	}
	auto bind_data = dynamic_cast<const MultiFileBindData *>(get.bind_data.get());
	if (!bind_data) {
		return nullptr;
	}
	auto list = dynamic_cast<const HiveMultiFileList *>(bind_data->file_list.get());
	if (!list) {
		return nullptr;
	}
	return &list->ScanInfo();
}

HiveLimitBoundScans::HiveLimitBoundScans() {
	pre_optimize_function = PreOptimize;
}

void HiveLimitBoundScans::PreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto get = LimitBoundScan(*plan, Settings::Get<LateMaterializationMaxRowsSetting>(input.context));
	auto info = get ? HiveScan(*get) : nullptr;
	if (info) {
		info->limit_bound = true;
	}
}

} // namespace duckdb
