#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "planning/glue_partition_expression.hpp"
#include "planning/hive_partition_pruning.hpp"

using namespace duckdb;

namespace {

//! 'dt' a string, 'n' an integer, 'd' a date, 'order' a reserved word and 'c' a char(5)
vector<GluePartitionKey> TestKeys() {
	return {{"dt", "string"}, {"n", "int"}, {"d", "date"}, {"order", "string"}, {"c", "char(5)"}};
}

GluePartitionTerm Term(idx_t key_index, ExpressionType comparison, vector<Value> constants) {
	return {key_index, comparison, std::move(constants)};
}

GluePartitionTerm Eq(idx_t key_index, Value constant) {
	return Term(key_index, ExpressionType::COMPARE_EQUAL, {std::move(constant)});
}

GluePartitionTerm In(idx_t key_index, vector<Value> constants) {
	return Term(key_index, ExpressionType::COMPARE_IN, std::move(constants));
}

//! One filter holding the AND of 'terms'
GluePartitionFilter AllOf(idx_t filter_index, vector<GluePartitionTerm> terms) {
	return {filter_index, {GluePartitionConjunct {std::move(terms)}}};
}

//! One filter holding the OR of its conjuncts, each a single term
GluePartitionFilter AnyOf(idx_t filter_index, vector<GluePartitionTerm> terms) {
	GluePartitionFilter filter;
	filter.filter_index = filter_index;
	for (auto &term : terms) {
		filter.any_of.push_back(GluePartitionConjunct {{term}});
	}
	return filter;
}

string Render(const vector<GluePartitionFilter> &filters, idx_t budget = GLUE_MAX_PARTITION_EXPRESSION_LENGTH) {
	unordered_set<idx_t> used;
	return RenderGlueExpression(filters, TestKeys(), used, budget);
}

unordered_set<idx_t> UsedFilters(const vector<GluePartitionFilter> &filters,
                                 idx_t budget = GLUE_MAX_PARTITION_EXPRESSION_LENGTH) {
	unordered_set<idx_t> used;
	RenderGlueExpression(filters, TestKeys(), used, budget);
	return used;
}

} // namespace

TEST_CASE("Glue partition expression: comparisons", "[glue_partition_expression]") {
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a"))})}) == "dt = 'a'");
	REQUIRE(Render({AllOf(0, {Term(1, ExpressionType::COMPARE_LESSTHANOREQUALTO, {Value::INTEGER(7)})})}) == "n <= 7");
	REQUIRE(Render({AllOf(0, {Term(0, ExpressionType::COMPARE_NOTEQUAL, {Value("a")})})}) == "dt <> 'a'");
	// an integer is compared as a number, so it is written without quotes
	REQUIRE(Render({AllOf(0, {Eq(1, Value::INTEGER(10))})}) == "n = 10");
}

TEST_CASE("Glue partition expression: key types", "[glue_partition_expression]") {
	// a char(n) key is left out: Glue may compare its values padded to n, which the DuckDB value is not
	REQUIRE(Render({AllOf(0, {Eq(4, Value("a"))})}).empty());
	// a key named like a word Glue's parser reserves is left out
	REQUIRE(Render({AllOf(0, {Eq(3, Value("a"))})}).empty());
	// the value has to be of the key's kind
	REQUIRE(Render({AllOf(0, {Eq(0, Value::INTEGER(1))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(1, Value("a"))})}).empty());
	// and of the width the key holds: Glue reads the partition values as the key's own Glue type, so a value of
	// another width is not one it would compare with them
	REQUIRE(Render({AllOf(0, {Eq(1, Value::BIGINT(10))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(1, Value::TINYINT(10))})}).empty());
	// and never NULL, which Glue holds as a string of its own
	REQUIRE(Render({AllOf(0, {Eq(0, Value(LogicalType::VARCHAR))})}).empty());
}

TEST_CASE("Glue partition expression: string literals", "[glue_partition_expression]") {
	// a quote cannot be escaped in the expression, nor can a backslash or a control character
	REQUIRE(Render({AllOf(0, {Eq(0, Value("it's"))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a\\b"))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a\nb"))})}).empty());
	// equality holds for any text, but a range needs ASCII, where Glue's order and DuckDB's agree
	REQUIRE(Render({AllOf(0, {Eq(0, Value("café"))})}) == "dt = 'café'");
	REQUIRE(Render({AllOf(0, {Term(0, ExpressionType::COMPARE_GREATERTHAN, {Value("café")})})}).empty());
}

TEST_CASE("Glue partition expression: dates", "[glue_partition_expression]") {
	auto date = [](int32_t y, int32_t m, int32_t d) {
		return Value::DATE(Date::FromDate(y, m, d));
	};
	REQUIRE(Render({AllOf(0, {Eq(2, date(2024, 1, 9))})}) == "d = '2024-01-09'");
	// a year below 1000 is written with leading zeros, so Glue still reads it
	REQUIRE(Render({AllOf(0, {Eq(2, date(24, 3, 7))})}) == "d = '0024-03-07'");
	// Glue reads no year beyond four digits, and no BC date
	REQUIRE(Render({AllOf(0, {Eq(2, date(10000, 1, 1))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(2, date(-100, 1, 1))})}).empty());
	// nor the ten days the Gregorian switch skipped, which Glue rolls forward and DuckDB does not
	REQUIRE(Render({AllOf(0, {Eq(2, date(1582, 10, 4))})}) == "d = '1582-10-04'");
	REQUIRE(Render({AllOf(0, {Eq(2, date(1582, 10, 5))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(2, date(1582, 10, 24))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(2, date(1582, 10, 25))})}) == "d = '1582-10-25'");
	// an infinite date is not a day at all, so there is nothing to write for Glue
	REQUIRE(Render({AllOf(0, {Eq(2, Value::DATE(date_t::infinity()))})}).empty());
	REQUIRE(Render({AllOf(0, {Eq(2, Value::DATE(date_t::ninfinity()))})}).empty());
}

TEST_CASE("Glue partition expression: IN lists", "[glue_partition_expression]") {
	REQUIRE(Render({AllOf(0, {In(0, {Value("b"), Value("a")})})}) == "dt IN ('a', 'b')");
	// the same values in either order, and twice over, are asked for the same way
	REQUIRE(Render({AllOf(0, {In(0, {Value("a"), Value("b"), Value("a")})})}) == "dt IN ('a', 'b')");
	// one value is a comparison
	REQUIRE(Render({AllOf(0, {In(0, {Value("a")})})}) == "dt = 'a'");
	// integers go out as the list they are, sorted, whether or not they are consecutive
	REQUIRE(Render({AllOf(0, {In(1, {Value::INTEGER(3), Value::INTEGER(1), Value::INTEGER(2)})})}) == "n IN (1, 2, 3)");
	REQUIRE(Render({AllOf(0, {In(1, {Value::INTEGER(1), Value::INTEGER(2), Value::INTEGER(4)})})}) == "n IN (1, 2, 4)");
	// one value that cannot be written leaves the whole list out
	REQUIRE(Render({AllOf(0, {In(0, {Value("a"), Value("it's")})})}).empty());
	// including a NULL, which Glue has no literal for
	REQUIRE(Render({AllOf(0, {In(1, {Value::INTEGER(1), Value::INTEGER(2), Value(LogicalType::INTEGER)})})}).empty());
	REQUIRE(Render({AllOf(0, {In(0, {Value("a"), Value(LogicalType::VARCHAR)})})}).empty());
}

TEST_CASE("Glue partition expression: AND and OR", "[glue_partition_expression]") {
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a")), Eq(1, Value::INTEGER(2))})}) == "dt = 'a' AND n = 2");
	// the same terms in either order are asked for the same way
	REQUIRE(Render({AllOf(0, {Eq(1, Value::INTEGER(2)), Eq(0, Value("a"))})}) == "dt = 'a' AND n = 2");
	// a term of an AND that cannot be written is left out, which keeps the rest a superset
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a")), Eq(4, Value("b"))})}) == "dt = 'a'");
	// an OR of equalities on one key is the IN it selects, so it shares the fetch with an IN written that way
	REQUIRE(Render({AnyOf(0, {Eq(0, Value("b")), Eq(0, Value("a"))})}) == "dt IN ('a', 'b')");
	REQUIRE(Render({AnyOf(0, {Eq(1, Value::INTEGER(1)), Eq(1, Value::INTEGER(2))})}) == "n IN (1, 2)");
	REQUIRE(Render({AnyOf(0, {Eq(1, Value::INTEGER(1)), Eq(1, Value::INTEGER(2)), Eq(1, Value::INTEGER(3))})}) ==
	        "n IN (1, 2, 3)");
	// equalities on different keys are not one IN, so they stay an OR
	REQUIRE(Render({AnyOf(0, {Eq(0, Value("a")), Eq(1, Value::INTEGER(1))})}) == "(dt = 'a') OR (n = 1)");
	// nor is an OR of anything but equalities
	REQUIRE(Render({AnyOf(0, {Eq(0, Value("a")), Term(0, ExpressionType::COMPARE_GREATERTHAN, {Value("m")})})}) ==
	        "(dt = 'a') OR (dt > 'm')");
	// a branch that cannot be written drops the filter: an OR cannot be narrowed
	REQUIRE(Render({AnyOf(0, {Eq(0, Value("a")), Eq(4, Value("b"))})}).empty());
	// two filters that are the same partition filter written differently are asked for once, and both are reported
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a"))}), AllOf(1, {In(0, {Value("a")})})}) == "dt = 'a'");
	REQUIRE(UsedFilters({AllOf(0, {Eq(0, Value("a"))}), AllOf(1, {In(0, {Value("a")})})}) ==
	        unordered_set<idx_t>({0, 1}));
	// several filters are ANDed
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a"))}), AllOf(1, {Eq(1, Value::INTEGER(2))})}) == "(dt = 'a') AND (n = 2)");
	// two branches of an OR that are the same terms in another order are one branch, written as one would be
	GluePartitionFilter same_branches;
	same_branches.filter_index = 0;
	same_branches.any_of.push_back(GluePartitionConjunct {{Eq(0, Value("a")), Eq(1, Value::INTEGER(1))}});
	same_branches.any_of.push_back(GluePartitionConjunct {{Eq(1, Value::INTEGER(1)), Eq(0, Value("a"))}});
	REQUIRE(Render({same_branches}) == "dt = 'a' AND n = 1");
}

TEST_CASE("Glue partition expression: the length limit", "[glue_partition_expression]") {
	// 300 values with a gap cannot be written as a range, so the list is far past the limit
	vector<Value> many;
	for (idx_t i = 0; i < 300; i++) {
		many.push_back(Value::INTEGER(NumericCast<int32_t>(100000 + 2 * i)));
	}
	auto filters = vector<GluePartitionFilter> {AllOf(0, {Eq(0, Value("a"))}), AllOf(1, {In(1, many)})};
	// the longest is left out until the rest fits, and each of the rest narrows the partitions on its own
	REQUIRE(Render(filters) == "dt = 'a'");
	REQUIRE(UsedFilters(filters) == unordered_set<idx_t> {0});
	// a budget that not even the shortest fits sends nothing
	REQUIRE(Render(filters, 4).empty());
	REQUIRE(UsedFilters(filters, 4).empty());
	// what fits is reported as covered, so the scan knows which filters Glue applied
	REQUIRE(UsedFilters({AllOf(0, {Eq(0, Value("a"))}), AllOf(1, {Eq(1, Value::INTEGER(2))})}) ==
	        unordered_set<idx_t>({0, 1}));
	// a filter that cannot be written is not reported
	REQUIRE(UsedFilters({AllOf(0, {Eq(0, Value("a"))}), AllOf(1, {Eq(4, Value("b"))})}) == unordered_set<idx_t> {0});
	// nor is one that lost a part: it still narrows the partitions, but not on its own, so Glue is not reported
	// as having applied it
	REQUIRE(Render({AllOf(0, {Eq(0, Value("a")), Eq(4, Value("b"))})}) == "dt = 'a'");
	REQUIRE(UsedFilters({AllOf(0, {Eq(0, Value("a")), Eq(4, Value("b"))})}).empty());
}

//===--------------------------------------------------------------------===//
// Step 1: the filters of a scan as terms. No Glue and no scan: the matcher reads
// bound expressions, so these build them directly
//===--------------------------------------------------------------------===//

namespace {

//! The scan these filters belong to; another index is another table's column
constexpr idx_t SCAN_TABLE = 7;

//! Projected column 0 is partition key 0 ('dt'), column 1 is key 1 ('n'); column 2 is a data column
vector<PartitionKeyProjection> TestProjections() {
	return {{0, 0}, {1, 1}};
}

unique_ptr<Expression> Col(idx_t column_index, LogicalType type = LogicalType::VARCHAR,
                           idx_t table_index = SCAN_TABLE) {
	return make_uniq<BoundColumnRefExpression>(std::move(type),
	                                           ColumnBinding(TableIndex(table_index), ProjectionIndex(column_index)));
}

unique_ptr<Expression> Const(Value value) {
	return make_uniq<BoundConstantExpression>(std::move(value));
}

unique_ptr<Expression> Compare(ExpressionType type, unique_ptr<Expression> left, unique_ptr<Expression> right) {
	return BoundComparisonExpression::Create(type, std::move(left), std::move(right));
}

unique_ptr<Expression> In(unique_ptr<Expression> input, vector<Value> values) {
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(input));
	for (auto &value : values) {
		children.push_back(Const(std::move(value)));
	}
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
	for (auto &child : children) {
		result->GetChildrenMutable().push_back(std::move(child));
	}
	return std::move(result);
}

unique_ptr<Expression> Conjunction(ExpressionType type, vector<unique_ptr<Expression>> children) {
	return BoundConjunctionExpression::Create(type, std::move(children));
}

vector<GluePartitionFilter> Match(vector<unique_ptr<Expression>> filters) {
	return MatchGlueFilters(TableIndex(SCAN_TABLE), TestProjections(), filters);
}

} // namespace

TEST_CASE("Glue partition matcher: one comparison", "[glue_partition_expression]") {
	vector<unique_ptr<Expression>> filters;
	filters.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("a"))));
	auto matched = Match(std::move(filters));
	REQUIRE(matched.size() == 1);
	REQUIRE(matched[0].filter_index == 0);
	REQUIRE(matched[0].complete);
	REQUIRE(matched[0].any_of.size() == 1);
	REQUIRE(matched[0].any_of[0].all_of.size() == 1);
	auto &term = matched[0].any_of[0].all_of[0];
	REQUIRE(term.key_index == 0);
	REQUIRE(term.comparison == ExpressionType::COMPARE_EQUAL);
	REQUIRE(term.constants.size() == 1);
	REQUIRE(term.constants[0] == Value("a"));
}

TEST_CASE("Glue partition matcher: what is not a filter on this scan's keys", "[glue_partition_expression]") {
	// a data column of the scan: column 2 is not in the projections
	vector<unique_ptr<Expression>> data_column;
	data_column.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(2), Const(Value("a"))));
	REQUIRE(Match(std::move(data_column)).empty());
	// the same column of another table
	vector<unique_ptr<Expression>> other_table;
	other_table.push_back(
	    Compare(ExpressionType::COMPARE_EQUAL, Col(0, LogicalType::VARCHAR, SCAN_TABLE + 1), Const(Value("a"))));
	REQUIRE(Match(std::move(other_table)).empty());
	// two columns compared with each other, with no constant to send
	vector<unique_ptr<Expression>> two_columns;
	two_columns.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Col(1, LogicalType::VARCHAR)));
	REQUIRE(Match(std::move(two_columns)).empty());
	// the key written on the right of the constant. DuckDB's rewriter moves it back to the left before a scan sees
	// it, which test_glue_partition_filter.test covers against Glue; the shape itself holds no value to send
	vector<unique_ptr<Expression>> key_on_the_right;
	key_on_the_right.push_back(Compare(ExpressionType::COMPARE_EQUAL, Const(Value("a")), Col(0)));
	REQUIRE(Match(std::move(key_on_the_right)).empty());
	// a right side that is not a constant either
	vector<unique_ptr<Expression>> not_a_constant;
	not_a_constant.push_back(Compare(ExpressionType::COMPARE_LESSTHAN, Col(1, LogicalType::INTEGER),
	                                 Col(1, LogicalType::INTEGER, SCAN_TABLE + 1)));
	REQUIRE(Match(std::move(not_a_constant)).empty());
}

TEST_CASE("Glue partition matcher: IN and BETWEEN", "[glue_partition_expression]") {
	// an IN is one term holding every value
	vector<unique_ptr<Expression>> in_list;
	in_list.push_back(In(Col(0), {Value("a"), Value("b")}));
	auto in_matched = Match(std::move(in_list));
	REQUIRE(in_matched.size() == 1);
	REQUIRE(in_matched[0].any_of[0].all_of.size() == 1);
	REQUIRE(in_matched[0].any_of[0].all_of[0].comparison == ExpressionType::COMPARE_IN);
	REQUIRE(in_matched[0].any_of[0].all_of[0].constants.size() == 2);
	// a BETWEEN is two terms, one per bound, since Glue has no BETWEEN of its own
	vector<unique_ptr<Expression>> between;
	between.push_back(BoundBetweenExpression::Create(Col(0), Const(Value("a")), Const(Value("c")), true, true));
	auto between_matched = Match(std::move(between));
	REQUIRE(between_matched.size() == 1);
	auto &terms = between_matched[0].any_of[0].all_of;
	REQUIRE(terms.size() == 2);
	REQUIRE(terms[0].comparison == ExpressionType::COMPARE_GREATERTHANOREQUALTO);
	REQUIRE(terms[0].constants[0] == Value("a"));
	REQUIRE(terms[1].comparison == ExpressionType::COMPARE_LESSTHANOREQUALTO);
	REQUIRE(terms[1].constants[0] == Value("c"));
	// an exclusive BETWEEN keeps the strict comparisons
	vector<unique_ptr<Expression>> exclusive;
	exclusive.push_back(BoundBetweenExpression::Create(Col(0), Const(Value("a")), Const(Value("c")), false, false));
	auto exclusive_matched = Match(std::move(exclusive));
	REQUIRE(exclusive_matched[0].any_of[0].all_of[0].comparison == ExpressionType::COMPARE_GREATERTHAN);
	REQUIRE(exclusive_matched[0].any_of[0].all_of[1].comparison == ExpressionType::COMPARE_LESSTHAN);
}

TEST_CASE("Glue partition matcher: an AND keeps the terms it can", "[glue_partition_expression]") {
	// a term on a data column is left out and the rest still sent: Glue then answers with more partitions than
	// the filter keeps, which is safe, and 'complete' says the scan must apply the filter itself
	vector<unique_ptr<Expression>> partial;
	vector<unique_ptr<Expression>> children;
	children.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("a"))));
	children.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(2), Const(Value("x"))));
	partial.push_back(Conjunction(ExpressionType::CONJUNCTION_AND, std::move(children)));
	auto matched = Match(std::move(partial));
	REQUIRE(matched.size() == 1);
	REQUIRE_FALSE(matched[0].complete);
	REQUIRE(matched[0].any_of.size() == 1);
	REQUIRE(matched[0].any_of[0].all_of.size() == 1);
	REQUIRE(matched[0].any_of[0].all_of[0].key_index == 0);

	// an AND of nothing sendable holds no term at all, so the filter is not sent
	vector<unique_ptr<Expression>> none;
	vector<unique_ptr<Expression>> data_children;
	data_children.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(2), Const(Value("x"))));
	data_children.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(2), Const(Value("y"))));
	none.push_back(Conjunction(ExpressionType::CONJUNCTION_AND, std::move(data_children)));
	REQUIRE(Match(std::move(none)).empty());
}

TEST_CASE("Glue partition matcher: an OR needs every branch", "[glue_partition_expression]") {
	// every branch sendable: one conjunct each, and Glue answers with exactly what the filter keeps
	vector<unique_ptr<Expression>> whole;
	vector<unique_ptr<Expression>> branches;
	branches.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("a"))));
	branches.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("b"))));
	whole.push_back(Conjunction(ExpressionType::CONJUNCTION_OR, std::move(branches)));
	auto matched = Match(std::move(whole));
	REQUIRE(matched.size() == 1);
	REQUIRE(matched[0].complete);
	REQUIRE(matched[0].any_of.size() == 2);

	// one branch on a data column: sending the rest would narrow what Glue answers and lose partitions,
	// so the whole filter stays behind
	vector<unique_ptr<Expression>> partial;
	vector<unique_ptr<Expression>> mixed;
	mixed.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("a"))));
	mixed.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(2), Const(Value("x"))));
	partial.push_back(Conjunction(ExpressionType::CONJUNCTION_OR, std::move(mixed)));
	REQUIRE(Match(std::move(partial)).empty());
}

TEST_CASE("Glue partition matcher: an OR inside an OR", "[glue_partition_expression]") {
	// SQL cannot produce this: the parser merges a conjunction into a parent of the same type. One built
	// afterwards is flattened here instead, since an OR of ORs selects what one flat OR of them all does
	vector<unique_ptr<Expression>> inner;
	inner.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("b"))));
	inner.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("c"))));
	vector<unique_ptr<Expression>> branches;
	branches.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value("a"))));
	branches.push_back(Conjunction(ExpressionType::CONJUNCTION_OR, std::move(inner)));
	vector<unique_ptr<Expression>> filters;
	filters.push_back(Conjunction(ExpressionType::CONJUNCTION_OR, std::move(branches)));
	auto matched = Match(std::move(filters));
	REQUIRE(matched.size() == 1);
	REQUIRE(matched[0].complete);
	// three branches, not two with one of them nested
	REQUIRE(matched[0].any_of.size() == 3);
	for (auto &conjunct : matched[0].any_of) {
		REQUIRE(conjunct.all_of.size() == 1);
		REQUIRE(conjunct.all_of[0].key_index == 0);
	}
}

TEST_CASE("Glue partition matcher: an OR of ANDs, and the filter index", "[glue_partition_expression]") {
	vector<unique_ptr<Expression>> filters;
	// a filter of its own first, so the OR is filter 1
	filters.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(1, LogicalType::INTEGER), Const(Value::INTEGER(1))));
	vector<unique_ptr<Expression>> branches;
	for (auto &value : vector<string> {"a", "b"}) {
		vector<unique_ptr<Expression>> terms;
		terms.push_back(Compare(ExpressionType::COMPARE_EQUAL, Col(0), Const(Value(value))));
		terms.push_back(
		    Compare(ExpressionType::COMPARE_GREATERTHAN, Col(1, LogicalType::INTEGER), Const(Value::INTEGER(2))));
		branches.push_back(Conjunction(ExpressionType::CONJUNCTION_AND, std::move(terms)));
	}
	filters.push_back(Conjunction(ExpressionType::CONJUNCTION_OR, std::move(branches)));
	auto matched = Match(std::move(filters));
	REQUIRE(matched.size() == 2);
	// each keeps where it came from, which is how RenderGlueExpression reports the filters Glue applied
	REQUIRE(matched[0].filter_index == 0);
	REQUIRE(matched[1].filter_index == 1);
	REQUIRE(matched[1].complete);
	REQUIRE(matched[1].any_of.size() == 2);
	for (auto &conjunct : matched[1].any_of) {
		REQUIRE(conjunct.all_of.size() == 2);
	}
}
