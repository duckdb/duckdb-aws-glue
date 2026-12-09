#include "planning/hive_limit_bound.hpp"

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "planning/hive_multi_file_reader.hpp"

namespace duckdb {

//! The scan that only a constant LIMIT of at most max_rows and projections read. Not under an OFFSET, whose skipped
//! rows the scan reads too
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

static idx_t LimitBoundMaxRows(ClientContext &context) {
	Value setting;
	idx_t max_rows = HiveLimitBoundScans::DEFAULT_MAX_ROWS;
	if (context.TryGetCurrentSetting(HiveLimitBoundScans::SETTING, setting) && !setting.IsNull()) {
		max_rows = UBigIntValue::Get(setting);
	}
	return max_rows;
}

void HiveLimitBoundScans::PreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto max_rows = LimitBoundMaxRows(input.context);
	if (max_rows == 0) {
		return;
	}
	auto get = LimitBoundScan(*plan, max_rows);
	auto info = get ? HiveScan(*get) : nullptr;
	if (info) {
		info->limit_bound = true;
	}
}

} // namespace duckdb
