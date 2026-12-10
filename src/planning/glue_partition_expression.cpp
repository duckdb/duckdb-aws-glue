#include "planning/glue_partition_expression.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "core/glue_types.hpp"
#include "planning/hive_multi_file_reader.hpp"

#include <algorithm>

namespace duckdb {

namespace {

bool SupportedFilterComparison(ExpressionType expression_type) {
	switch (expression_type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_NOTEQUAL:
		return true;
	default:
		return false;
	}
}

//! duckdb's FilterCombiner::GetComparedExpression, which the DuckDB this branch builds against does not have: it was
//! added by duckdb/duckdb#28002, after v2.0. The side of 'filter' that is not a constant, when it compares one
//! expression with constants, and nothing for any other shape. Kept the same as duckdb's, so that the same filters
//! are matched; drop this copy and call FilterCombiner directly once the API is available here
optional_ptr<const Expression> GetComparedExpression(const Expression &filter) {
	const auto filter_type = filter.GetExpressionType();
	// BETWEEN and IN compare their first child with the others
	const bool compares_first_child =
	    filter_type == ExpressionType::COMPARE_BETWEEN || filter_type == ExpressionType::COMPARE_IN;
	if ((!SupportedFilterComparison(filter_type) && !compares_first_child) || filter.IsVolatile()) {
		return nullptr;
	}
	optional_ptr<const Expression> compared;
	bool valid = true;
	idx_t child_idx = 0;
	ExpressionIterator::EnumerateChildren(filter, [&](const Expression &child) {
		if (!child.IsFoldable()) {
			valid = valid && !compared && (!compares_first_child || child_idx == 0);
			compared = &child;
		}
		child_idx++;
	});
	return valid ? compared : nullptr;
}

//! Picks out the filters on partition keys and groups them as terms inside conjuncts
class GlueFilterMatcher {
public:
	GlueFilterMatcher(TableIndex table_index, const vector<PartitionKeyProjection> &projections)
	    : table_index(table_index), projections(projections) {
	}

	bool TryMatchFilter(const Expression &filter, vector<GluePartitionConjunct> &any_of, bool &complete) const;

private:
	optional_idx PartitionKeyOf(const Expression &expr) const;
	bool TryMatchTerms(const Expression &filter, vector<GluePartitionTerm> &terms) const;

	TableIndex table_index;
	const vector<PartitionKeyProjection> &projections;
};

} // namespace

//! Finds the partition key behind a column reference, if the column is one of this scan's keys
optional_idx GlueFilterMatcher::PartitionKeyOf(const Expression &expr) const {
	if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return optional_idx();
	}
	if (expr.GetExpressionClass() != BoundColumnRefExpression::TYPE) {
		return optional_idx();
	}
	auto &colref = expr.Cast<BoundColumnRefExpression>();
	if (colref.Binding().table_index != table_index) {
		return optional_idx();
	}
	for (auto &projection : projections) {
		if (projection.projected_column_index == colref.Binding().column_index.GetIndex()) {
			return projection.partition_key_index;
		}
	}
	return optional_idx();
}

//! Pulls the value out of a constant, and nothing out of anything else
static optional_ptr<const Value> ConstantOf(const Expression &expr) {
	if (expr.GetExpressionType() != ExpressionType::VALUE_CONSTANT ||
	    expr.GetExpressionClass() != BoundConstantExpression::TYPE) {
		return nullptr;
	}
	return &expr.Cast<BoundConstantExpression>().GetValue();
}

//! Turns one filter into terms. Glue has an operator for these shapes:
//!   dt = 'a', <>, <, <=, >, >=     one term
//!   dt IN ('a', 'b')               one term, both values
//!   dt BETWEEN 'a' AND 'c'         two terms, one per bound
bool GlueFilterMatcher::TryMatchTerms(const Expression &filter, vector<GluePartitionTerm> &terms) const {
	auto compared = GetComparedExpression(filter);
	if (!compared) {
		return false;
	}
	auto key_index = PartitionKeyOf(*compared);
	if (!key_index.IsValid()) {
		return false;
	}
	auto type = filter.GetExpressionType();
	switch (type) {
	case ExpressionType::COMPARE_IN: {
		if (filter.GetExpressionClass() != BoundOperatorExpression::TYPE) {
			return false;
		}
		GluePartitionTerm term;
		term.key_index = key_index.GetIndex();
		term.comparison = type;
		auto &children = filter.Cast<BoundOperatorExpression>().GetChildren();
		for (idx_t i = 1; i < children.size(); i++) {
			auto value = ConstantOf(*children[i]);
			if (!value) {
				return false;
			}
			term.constants.push_back(*value);
		}
		if (term.constants.empty()) {
			return false;
		}
		terms.push_back(std::move(term));
		return true;
	}
	case ExpressionType::COMPARE_BETWEEN: {
		if (filter.GetExpressionClass() != BoundFunctionExpression::TYPE) {
			return false;
		}
		auto &between = filter.Cast<BoundFunctionExpression>();
		if (!BoundBetweenExpression::HasValidBindData(between)) {
			return false;
		}
		auto lower = ConstantOf(BoundBetweenExpression::LowerBound(between));
		auto upper = ConstantOf(BoundBetweenExpression::UpperBound(between));
		if (!lower || !upper) {
			return false;
		}
		terms.push_back({key_index.GetIndex(), BoundBetweenExpression::LowerComparisonType(between), {*lower}});
		terms.push_back({key_index.GetIndex(), BoundBetweenExpression::UpperComparisonType(between), {*upper}});
		return true;
	}
	default:
		break;
	}
	if (!BoundComparisonExpression::IsComparison(filter) ||
	    filter.GetExpressionClass() != BoundFunctionExpression::TYPE) {
		return false;
	}
	// GetComparedExpression gave the one side that is not a constant, so the other side is the value, if it has one
	auto &comparison = filter.Cast<BoundFunctionExpression>();
	auto value = ConstantOf(BoundComparisonExpression::Right(comparison));
	if (!value) {
		return false;
	}
	terms.push_back({key_index.GetIndex(), type, {*value}});
	return true;
}

//! Collects one filter as the conjuncts of an OR, the terms of an AND, or a lone term
bool GlueFilterMatcher::TryMatchFilter(const Expression &filter, vector<GluePartitionConjunct> &any_of,
                                       bool &complete) const {
	switch (filter.GetExpressionType()) {
	case ExpressionType::CONJUNCTION_OR: {
		if (filter.GetExpressionClass() != BoundConjunctionExpression::TYPE) {
			return false;
		}
		// an OR has to go whole: losing a branch would narrow what Glue returns, and a partition with it.
		// A branch is an AND or a term, and an OR of ORs selects what one flat OR of them all does
		for (auto &child : filter.Cast<BoundConjunctionExpression>().GetChildren()) {
			if (!TryMatchFilter(*child, any_of, complete)) {
				return false;
			}
		}
		return !any_of.empty();
	}
	case ExpressionType::CONJUNCTION_AND: {
		if (filter.GetExpressionClass() != BoundConjunctionExpression::TYPE) {
			return false;
		}
		// losing a term of an AND only widens what Glue returns, so the rest still goes
		GluePartitionConjunct conjunct;
		for (auto &child : filter.Cast<BoundConjunctionExpression>().GetChildren()) {
			complete = TryMatchTerms(*child, conjunct.all_of) && complete;
		}
		if (conjunct.all_of.empty()) {
			return false;
		}
		any_of.push_back(std::move(conjunct));
		return true;
	}
	default: {
		GluePartitionConjunct conjunct;
		if (!TryMatchTerms(filter, conjunct.all_of)) {
			return false;
		}
		any_of.push_back(std::move(conjunct));
		return true;
	}
	}
}

//! Walks the scan's filter list, keeping the ones Glue can compare and where each came from
vector<GluePartitionFilter> MatchGlueFilters(TableIndex table_index, const vector<PartitionKeyProjection> &projections,
                                             const vector<unique_ptr<Expression>> &filters) {
	GlueFilterMatcher matcher(table_index, projections);
	vector<GluePartitionFilter> result;
	for (idx_t filter_index = 0; filter_index < filters.size(); filter_index++) {
		GluePartitionFilter matched;
		matched.filter_index = filter_index;
		if (matcher.TryMatchFilter(*filters[filter_index], matched.any_of, matched.complete)) {
			result.push_back(std::move(matched));
		}
	}
	return result;
}

//! Glue's parser treats these as keywords, so a key named like one cannot be sent
static const case_insensitive_set_t GLUE_RESERVED_KEYWORDS = {
    "AS",      "BY",      "DO",      "IS",      "IN",       "OR",       "ON",       "ALL",    "AND",
    "ANY",     "KEY",     "NOT",     "SET",     "ASC",      "TOP",      "END",      "DESC",   "INTO",
    "NULL",    "LIKE",    "DROP",    "JOIN",    "LEFT",     "FROM",     "OPEN",     "CASE",   "WHEN",
    "THEN",    "ELSE",    "SOME",    "FULL",    "WITH",     "TABLE",    "WHERE",    "USING",  "UNION",
    "GROUP",   "BEGIN",   "INDEX",   "INNER",   "LIMIT",    "OUTER",    "ORDER",    "RIGHT",  "DELETE",
    "CREATE",  "SELECT",  "OFFSET",  "EXISTS",  "HAVING",   "INSERT",   "UPDATE",   "VALUES", "ESCAPE",
    "PRIMARY", "NATURAL", "REPLACE", "BETWEEN", "TRUNCATE", "DISTINCT", "INTERSECT"};

//! How to write a literal for a key, not what type the key is: NUMBER covers every integer width,
//! since Glue reads them all as bare digits. The key's own type is 'key_type' below, which is what
//! decides whether a value may be sent for it
enum class GluePartitionType : uint8_t { UNSUPPORTED, STRING, NUMBER, DATE };

//! Read from the Glue type, not DuckDB's, which flattens string, varchar(n) and char(n) into one VARCHAR. Only three
//! kinds go to Glue for now: string and varchar(n), the integer widths, and date. The rest - decimal, timestamp,
//! double, boolean, char(n) - can be added once we know Glue compares them as DuckDB does.
static GluePartitionType GluePartitionTypeOf(const string &glue_type) {
	auto name = StringUtil::Lower(StringUtil::Replace(glue_type, " ", ""));
	if (name == "string" || StringUtil::StartsWith(name, "varchar(")) {
		return GluePartitionType::STRING;
	}
	if (name == "tinyint" || name == "smallint" || name == "int" || name == "integer" || name == "bigint" ||
	    name == "long") {
		return GluePartitionType::NUMBER;
	}
	if (name == "date") {
		return GluePartitionType::DATE;
	}
	return GluePartitionType::UNSUPPORTED;
}

//! A name Glue's parser will take for a column: letters, digits and underscores, and not a keyword
static bool IsGlueColumnName(const string &name) {
	if (name.empty() || GLUE_RESERVED_KEYWORDS.find(name) != GLUE_RESERVED_KEYWORDS.end()) {
		return false;
	}
	for (auto c : name) {
		if (!StringUtil::CharacterIsAlphaNumeric(c) && c != '_') {
			return false;
		}
	}
	return true;
}

//! Writes a value the way Glue reads it, and gives up when Glue would read it differently. Takes the key's own type
//! so a value of another width stays home, and ordered for a range, where only ASCII strings sort alike
static bool TryGlueLiteral(const Value &value, GluePartitionType type, const LogicalType &key_type, bool ordered,
                           string &result) {
	if (value.IsNull() || value.type() != key_type) {
		return false;
	}
	switch (type) {
	case GluePartitionType::NUMBER:
		result = value.ToString();
		return true;
	case GluePartitionType::DATE: {
		auto date = value.GetValue<date_t>();
		if (!GlueTypes::IsGlueDate(date)) {
			return false;
		}
		result = "'" + Date::ToString(date) + "'";
		return true;
	}
	case GluePartitionType::STRING: {
		auto &str = StringValue::Get(value);
		for (auto c : str) {
			auto byte = static_cast<uint8_t>(c);
			if (c == '\'' || c == '\\' || byte < 0x20 || (ordered && byte >= 0x80)) {
				return false;
			}
		}
		result = "'" + str + "'";
		return true;
	}
	default:
		return false;
	}
}

//! Glue's spelling of a comparison, empty when Glue has no operator for it
static string GlueComparisonOperator(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "<>";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	default:
		return string();
	}
}

//! Writes one term: "key <op> literal", or "key IN (...)" when it came from an IN
static bool TryRenderTerm(const GluePartitionTerm &term, const vector<GluePartitionKey> &keys, string &result) {
	if (term.key_index >= keys.size()) {
		return false;
	}
	auto &key = keys[term.key_index];
	auto type = GluePartitionTypeOf(key.glue_type);
	if (type == GluePartitionType::UNSUPPORTED || !IsGlueColumnName(key.name)) {
		return false;
	}
	auto key_type = GlueTypes::ToLogicalType(key.glue_type);
	if (term.comparison == ExpressionType::COMPARE_IN) {
		vector<string> literals;
		for (auto &value : term.constants) {
			string literal;
			if (!TryGlueLiteral(value, type, key_type, false, literal)) {
				return false;
			}
			literals.push_back(std::move(literal));
		}
		std::sort(literals.begin(), literals.end());
		literals.erase(std::unique(literals.begin(), literals.end()), literals.end());
		result = literals.size() == 1 ? key.name + " = " + literals[0]
		                              : key.name + " IN (" + StringUtil::Join(literals, ", ") + ")";
		return true;
	}
	auto op = GlueComparisonOperator(term.comparison);
	if (op.empty() || term.constants.size() != 1) {
		return false;
	}
	bool ordered =
	    term.comparison != ExpressionType::COMPARE_EQUAL && term.comparison != ExpressionType::COMPARE_NOTEQUAL;
	string literal;
	if (!TryGlueLiteral(term.constants[0], type, key_type, ordered, literal)) {
		return false;
	}
	result = key.name + " " + op + " " + literal;
	return true;
}

//! Joins a conjunct's terms with AND. A term we cannot write clears complete and is left out
static bool TryRenderConjunct(const GluePartitionConjunct &conjunct, const vector<GluePartitionKey> &keys,
                              string &result, bool &complete) {
	vector<string> parts;
	for (auto &term : conjunct.all_of) {
		string part;
		if (TryRenderTerm(term, keys, part)) {
			parts.push_back(std::move(part));
		} else {
			complete = false;
		}
	}
	if (parts.empty()) {
		return false;
	}
	std::sort(parts.begin(), parts.end());
	parts.erase(std::unique(parts.begin(), parts.end()), parts.end());
	result = StringUtil::Join(parts, " AND ");
	return true;
}

//! A conjunct that is nothing but "key = value". Several of these can merge into one IN
static optional_ptr<const GluePartitionTerm> SingleEquality(const GluePartitionConjunct &conjunct) {
	if (conjunct.all_of.size() != 1 || conjunct.all_of[0].comparison != ExpressionType::COMPARE_EQUAL ||
	    conjunct.all_of[0].constants.size() != 1) {
		return nullptr;
	}
	return &conjunct.all_of[0];
}

//! Folds an OR of equalities on one key into an IN, so it shares a fetch with an IN written that way
static bool TryMergeEqualities(const GluePartitionFilter &filter, GluePartitionTerm &merged) {
	if (filter.any_of.size() < 2) {
		return false;
	}
	for (auto &conjunct : filter.any_of) {
		auto term = SingleEquality(conjunct);
		if (!term || (!merged.constants.empty() && term->key_index != merged.key_index)) {
			return false;
		}
		merged.key_index = term->key_index;
		merged.constants.push_back(term->constants[0]);
	}
	merged.comparison = ExpressionType::COMPARE_IN;
	return true;
}

//! Joins a filter's conjuncts with OR, or folds them into an IN. Gives up unless every one can be written, since
//! losing a branch would narrow what Glue returns
static bool TryRenderFilter(const GluePartitionFilter &filter, const vector<GluePartitionKey> &keys, string &result,
                            bool &complete) {
	GluePartitionTerm merged;
	if (TryMergeEqualities(filter, merged) && TryRenderTerm(merged, keys, result)) {
		return true;
	}
	vector<string> parts;
	for (auto &conjunct : filter.any_of) {
		string part;
		if (!TryRenderConjunct(conjunct, keys, part, complete)) {
			return false;
		}
		parts.push_back(std::move(part));
	}
	if (parts.empty()) {
		return false;
	}
	std::sort(parts.begin(), parts.end());
	parts.erase(std::unique(parts.begin(), parts.end()), parts.end());
	if (parts.size() == 1) {
		// branches that came out the same are one branch, which needs no parentheses of its own
		result = std::move(parts[0]);
		return true;
	}
	for (auto &part : parts) {
		part = "(" + part + ")";
	}
	result = StringUtil::Join(parts, " OR ");
	return true;
}

namespace {

//! A top-level piece of the expression, and the filters Glue applies in full by it
struct RenderedPart {
	string text;
	vector<idx_t> filter_indexes;
};

} // namespace

//! Writes the whole Expression, keeping it inside budget, and notes which filters Glue ends up applying in full
string RenderGlueExpression(const vector<GluePartitionFilter> &filters, const vector<GluePartitionKey> &keys,
                            unordered_set<idx_t> &used_filters, idx_t budget) {
	// a filter that lost a term still needs the scan to apply it, so leave it out of used_filters
	vector<RenderedPart> parts;
	for (auto &filter : filters) {
		string text;
		bool complete = filter.complete;
		if (!TryRenderFilter(filter, keys, text, complete)) {
			continue;
		}
		auto same =
		    std::find_if(parts.begin(), parts.end(), [&text](const RenderedPart &part) { return part.text == text; });
		if (same == parts.end()) {
			parts.push_back({std::move(text), {}});
			same = parts.end() - 1;
		}
		if (complete) {
			same->filter_indexes.push_back(filter.filter_index);
		}
	}
	// ' AND ' counts, and so do the parentheses that go around each of several parts
	auto written_length = [](const vector<RenderedPart> &kept) {
		idx_t length = 0;
		for (auto &part : kept) {
			length += part.text.size() + (kept.size() > 1 ? 7 : 0);
		}
		return kept.size() > 1 ? length - 5 : length;
	};
	// each part narrows the partitions on its own, so dropping one is safe; longest first keeps the most of them
	std::sort(parts.begin(), parts.end(), [](const RenderedPart &a, const RenderedPart &b) {
		return a.text.size() != b.text.size() ? a.text.size() > b.text.size() : a.text < b.text;
	});
	while (!parts.empty() && written_length(parts) > budget) {
		parts.erase(parts.begin());
	}
	if (parts.empty()) {
		return string();
	}
	vector<string> written;
	for (auto &part : parts) {
		written.push_back(parts.size() == 1 ? part.text : "(" + part.text + ")");
		for (auto filter_index : part.filter_indexes) {
			used_filters.insert(filter_index);
		}
	}
	// filters in any order come out the same, so two scans share one cache entry and one fetch
	std::sort(written.begin(), written.end());
	return StringUtil::Join(written, " AND ");
}

//! Pairs up the scan's partition keys with their Glue types
vector<GluePartitionKey> GluePartitionKeys(const HiveScanInfo &info) {
	vector<GluePartitionKey> keys;
	for (idx_t i = 0; i < info.partition_keys.size(); i++) {
		auto glue_type = i < info.partition_key_glue_types.size() ? info.partition_key_glue_types[i] : string();
		keys.push_back({info.partition_keys[i], std::move(glue_type)});
	}
	return keys;
}

//! Runs both steps: match the scan's filters, then write out what Glue can compare
string GluePartitionExpression(const HiveScanInfo &info, TableIndex table_index,
                               const vector<PartitionKeyProjection> &projections,
                               const vector<unique_ptr<Expression>> &filters, unordered_set<idx_t> &used_filters) {
	auto matched = MatchGlueFilters(table_index, projections, filters);
	return RenderGlueExpression(matched, GluePartitionKeys(info), used_filters);
}

} // namespace duckdb
