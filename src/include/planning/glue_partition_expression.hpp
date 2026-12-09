#pragma once

#include "planning/hive_partition_pruning.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {
struct HiveScanInfo;

//! The longest expression GetPartitions accepts
static constexpr idx_t GLUE_MAX_PARTITION_EXPRESSION_LENGTH = 2048;

//! A partition key of a scan: the name to write, and the Glue type whose values Glue compares
struct GluePartitionKey {
	string name;
	string glue_type;
};

//! One comparison of a partition key with constants: 'key <= c', or 'key IN (c, ...)'
struct GluePartitionTerm {
	idx_t key_index = DConstants::INVALID_INDEX;
	ExpressionType comparison = ExpressionType::INVALID;
	vector<Value> constants;
};

//! An AND of terms: one comparison, or the two bounds of a BETWEEN
struct GluePartitionConjunct {
	vector<GluePartitionTerm> all_of;
};

//! One filter of a scan: a conjunct, or an OR of conjuncts
struct GluePartitionFilter {
	idx_t filter_index;
	//! Whether every part of the filter is among the terms. False when one was left out, which widens what Glue
	//! answers: the filter still narrows the partitions, but not on its own, so it is not reported as having
	vector<GluePartitionConjunct> any_of;
	bool complete = true;
};

//! The expression for 'filters', matching at least the partitions they keep and no longer than 'budget';
//! 'used_filters' gets the indexes of the filters it covers. A pure function, so test/unittest covers the type,
//! quoting and length rules without a Glue server
string RenderGlueExpression(const vector<GluePartitionFilter> &filters, const vector<GluePartitionKey> &keys,
                            unordered_set<idx_t> &used_filters, idx_t budget = GLUE_MAX_PARTITION_EXPRESSION_LENGTH);

//! The filters of one scan as the terms Glue can compare, for RenderGlueExpression
vector<GluePartitionFilter> MatchGlueFilters(TableIndex table_index, const vector<PartitionKeyProjection> &projections,
                                             const vector<unique_ptr<Expression>> &filters);

//! The partition keys of a scan, as RenderGlueExpression needs them
vector<GluePartitionKey> GluePartitionKeys(const HiveScanInfo &info);

//! The filters as a GetPartitions Expression matching at least the partitions they keep; empty if none can be written.
//! 'used_filters' gets the indexes of the filters it covers.
string GluePartitionExpression(const HiveScanInfo &info, TableIndex table_index,
                               const vector<PartitionKeyProjection> &projections,
                               const vector<unique_ptr<Expression>> &filters, unordered_set<idx_t> &used_filters);

} // namespace duckdb
