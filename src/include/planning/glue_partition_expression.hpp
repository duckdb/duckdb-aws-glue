#pragma once

#include "planning/hive_partition_pruning.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {
struct HiveScanInfo;

//! The filters as a GetPartitions Expression matching at least the partitions they keep; empty if none can be written.
//! 'used_filters' gets the indexes of the filters it covers.
string GluePartitionExpression(const HiveScanInfo &info, TableIndex table_index,
                               const vector<PartitionKeyProjection> &projections,
                               const vector<unique_ptr<Expression>> &filters, unordered_set<idx_t> &used_filters);

} // namespace duckdb
