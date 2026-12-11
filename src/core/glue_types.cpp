#include "core/glue_types.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"

namespace duckdb {

namespace {

//! Recursive descent parser for Hive style type strings
class GlueTypeParser {
public:
	explicit GlueTypeParser(const string &input) : input(input), pos(0) {
	}

	LogicalType Parse() {
		auto result = ParseType();
		SkipWhitespace();
		if (pos != input.size()) {
			throw InvalidInputException("Unexpected trailing characters in Glue type '%s' at position %d", input, pos);
		}
		return result;
	}

private:
	void SkipWhitespace() {
		while (pos < input.size() && StringUtil::CharacterIsSpace(input[pos])) {
			pos++;
		}
	}

	bool Peek(char c) {
		SkipWhitespace();
		return pos < input.size() && input[pos] == c;
	}

	void Expect(char c) {
		if (!Peek(c)) {
			throw InvalidInputException("Expected '%c' in Glue type '%s' at position %d", c, input, pos);
		}
		pos++;
	}

	//! A character that ends a type name
	static bool IsTypeDelimiter(char c) {
		return c == '<' || c == '>' || c == ',' || c == ':' || c == '(' || c == ')';
	}

	//! Read a type name up to the next delimiter. Hive spells some names with spaces ('timestamp with time zone'), so
	//! whitespace stays part of the name: runs collapse to one space and trailing whitespace is dropped
	string ReadIdentifier() {
		SkipWhitespace();
		string result;
		while (pos < input.size() && !IsTypeDelimiter(input[pos])) {
			if (StringUtil::CharacterIsSpace(input[pos])) {
				if (!result.empty() && result.back() != ' ') {
					result += ' ';
				}
			} else {
				result += input[pos];
			}
			pos++;
		}
		if (!result.empty() && result.back() == ' ') {
			result.pop_back();
		}
		if (result.empty()) {
			throw InvalidInputException("Expected a type name in Glue type '%s' at position %d", input, pos);
		}
		return result;
	}

	//! Read a struct field name: everything up to its ':', as Hive allows spaces in field names, or quoted with
	//! backticks
	string ReadFieldName() {
		SkipWhitespace();
		if (pos < input.size() && input[pos] == '`') {
			pos++;
			auto start = pos;
			while (pos < input.size() && input[pos] != '`') {
				pos++;
			}
			if (pos >= input.size()) {
				throw InvalidInputException("Unterminated quoted identifier in Glue type '%s'", input);
			}
			auto result = input.substr(start, pos - start);
			pos++;
			return result;
		}
		auto start = pos;
		while (pos < input.size() && input[pos] != ':' && input[pos] != '<' && input[pos] != '>' && input[pos] != ',') {
			pos++;
		}
		auto result = input.substr(start, pos - start);
		StringUtil::RTrim(result);
		if (result.empty()) {
			throw InvalidInputException("Expected a field name in Glue type '%s' at position %d", input, pos);
		}
		return result;
	}

	int64_t ReadInteger() {
		SkipWhitespace();
		auto start = pos;
		while (pos < input.size() && StringUtil::CharacterIsDigit(input[pos])) {
			pos++;
		}
		if (start == pos) {
			throw InvalidInputException("Expected a number in Glue type '%s' at position %d", input, pos);
		}
		return std::stoll(input.substr(start, pos - start));
	}

	LogicalType ParseType() {
		auto name = StringUtil::Lower(ReadIdentifier());
		if (name == "array") {
			Expect('<');
			auto child = ParseType();
			Expect('>');
			return LogicalType::LIST(child);
		}
		if (name == "map") {
			Expect('<');
			auto key = ParseType();
			Expect(',');
			auto value = ParseType();
			Expect('>');
			return LogicalType::MAP(key, value);
		}
		if (name == "struct") {
			Expect('<');
			child_list_t<LogicalType> children;
			while (true) {
				auto field_name = ReadFieldName();
				Expect(':');
				auto field_type = ParseType();
				children.emplace_back(field_name, field_type);
				if (Peek(',')) {
					pos++;
					continue;
				}
				break;
			}
			Expect('>');
			return LogicalType::STRUCT(std::move(children));
		}
		if (name == "decimal" || name == "numeric") {
			// decimal(precision, scale), defaults to decimal(10,0) like Hive
			int64_t width = 10;
			int64_t scale = 0;
			if (Peek('(')) {
				pos++;
				width = ReadInteger();
				if (Peek(',')) {
					pos++;
					scale = ReadInteger();
				}
				Expect(')');
			}
			if (width < 1 || width > Decimal::MAX_WIDTH_DECIMAL || scale < 0 || scale > width) {
				throw InvalidInputException("Unsupported decimal type '%s' in Glue type", input);
			}
			return LogicalType::DECIMAL(NumericCast<uint8_t>(width), NumericCast<uint8_t>(scale));
		}
		if (name == "varchar" || name == "char") {
			// varchar(n) / char(n): the length is not enforced
			if (Peek('(')) {
				pos++;
				ReadInteger();
				Expect(')');
			}
			return LogicalType::VARCHAR;
		}
		if (name == "boolean" || name == "bool") {
			return LogicalType::BOOLEAN;
		}
		if (name == "tinyint") {
			return LogicalType::TINYINT;
		}
		if (name == "smallint") {
			return LogicalType::SMALLINT;
		}
		if (name == "int" || name == "integer") {
			return LogicalType::INTEGER;
		}
		if (name == "bigint" || name == "long") {
			return LogicalType::BIGINT;
		}
		if (name == "float" || name == "real") {
			return LogicalType::FLOAT;
		}
		if (name == "double") {
			return LogicalType::DOUBLE;
		}
		if (name == "string") {
			return LogicalType::VARCHAR;
		}
		if (name == "binary") {
			return LogicalType::BLOB;
		}
		if (name == "date") {
			return LogicalType::DATE;
		}
		if (name == "time") {
			return LogicalType::TIME;
		}
		if (name == "timestamp") {
			return LogicalType::TIMESTAMP;
		}
		if (name == "timestamptz" || name == "timestamp with time zone" || name == "timestamp with local time zone" ||
		    name == "timestamp_with_local_time_zone") {
			return LogicalType::TIMESTAMP_TZ;
		}
		if (name == "uuid") {
			return LogicalType::UUID;
		}
		if (name == "variant") {
			return LogicalType::VARIANT();
		}
		throw NotImplementedException("Glue type '%s' (in '%s') is not supported", name, input);
	}

private:
	const string &input;
	idx_t pos;
};

//! Hive type strings don't quote field names, and Spark reads a name starting with a digit as a number
bool IsPlainHiveFieldName(const string &name) {
	if (name.empty() || StringUtil::CharacterIsDigit(name[0])) {
		return false;
	}
	for (auto c : name) {
		if (!StringUtil::CharacterIsAlphaNumeric(c) && c != '_') {
			return false;
		}
	}
	return true;
}

} // namespace

bool GlueTypes::IsGlueDate(date_t date) {
	if (!date.IsFinite()) {
		return false;
	}
	auto year = Date::ExtractYear(date);
	if (year < 1 || year > 9999) {
		return false;
	}
	return date < Date::FromDate(1582, 10, 5) || date > Date::FromDate(1582, 10, 24);
}

LogicalType GlueTypes::ToLogicalType(const string &glue_type) {
	GlueTypeParser parser(glue_type);
	return parser.Parse();
}

string GlueTypes::FromLogicalType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "boolean";
	case LogicalTypeId::TINYINT:
		return "tinyint";
	case LogicalTypeId::SMALLINT:
		return "smallint";
	case LogicalTypeId::INTEGER:
		return "int";
	case LogicalTypeId::BIGINT:
		return "bigint";
	case LogicalTypeId::UTINYINT:
		return "smallint";
	case LogicalTypeId::USMALLINT:
		return "int";
	case LogicalTypeId::UINTEGER:
		return "bigint";
	case LogicalTypeId::HUGEINT:
		return "decimal(38,0)";
	case LogicalTypeId::FLOAT:
		return "float";
	case LogicalTypeId::DOUBLE:
		return "double";
	case LogicalTypeId::DECIMAL: {
		uint32_t width;
		uint32_t scale;
		type.GetDecimalProperties(width, scale);
		return StringUtil::Format("decimal(%d,%d)", width, scale);
	}
	case LogicalTypeId::VARCHAR:
		return "string";
	case LogicalTypeId::BLOB:
		return "binary";
	case LogicalTypeId::DATE:
		return "date";
	case LogicalTypeId::TIME:
		return "time";
	case LogicalTypeId::TIMESTAMP:
		return "timestamp";
	case LogicalTypeId::TIMESTAMP_TZ:
		return "timestamptz";
	case LogicalTypeId::UUID:
		return "uuid";
	case LogicalTypeId::VARIANT:
		return "variant";
	case LogicalTypeId::LIST:
		return "array<" + FromLogicalType(ListType::GetChildType(type)) + ">";
	case LogicalTypeId::MAP:
		return "map<" + FromLogicalType(MapType::KeyType(type)) + "," + FromLogicalType(MapType::ValueType(type)) + ">";
	case LogicalTypeId::STRUCT: {
		vector<string> fields;
		auto &children = StructType::GetChildTypes(type);
		if (children.empty()) {
			throw NotImplementedException("DuckDB type '%s' can not be converted to a Glue type", type.ToString());
		}
		for (auto &child : children) {
			auto &name = child.first.GetIdentifierName();
			// Hive type strings do not quote field names, so these would change the type's structure
			if (name.empty() || name.find_first_of(":,<>`") != string::npos ||
			    StringUtil::CharacterIsSpace(name.front()) || StringUtil::CharacterIsSpace(name.back())) {
				throw NotImplementedException("Struct field name '%s' can not be stored in a Glue type", name);
			}
			fields.push_back(name + ":" + FromLogicalType(child.second));
		}
		return "struct<" + StringUtil::Join(fields, ",") + ">";
	}
	default:
		throw NotImplementedException("DuckDB type '%s' can not be converted to a Glue type", type.ToString());
	}
}

string GlueTypes::FromLogicalTypeForView(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
		return FromLogicalType(type);
	case LogicalTypeId::UBIGINT:
		return "decimal(20,0)";
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
		return "decimal(38,0)";
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return "timestamp";
	case LogicalTypeId::LIST:
		return "array<" + FromLogicalTypeForView(ListType::GetChildType(type)) + ">";
	case LogicalTypeId::ARRAY:
		return "array<" + FromLogicalTypeForView(ArrayType::GetChildType(type)) + ">";
	case LogicalTypeId::MAP:
		// Hive map keys are primitive
		if (MapType::KeyType(type).IsNested()) {
			return "string";
		}
		return "map<" + FromLogicalTypeForView(MapType::KeyType(type)) + "," +
		       FromLogicalTypeForView(MapType::ValueType(type)) + ">";
	case LogicalTypeId::STRUCT: {
		auto &children = StructType::GetChildTypes(type);
		if (children.empty()) {
			return "string";
		}
		vector<string> fields;
		for (auto &child : children) {
			auto &name = child.first.GetIdentifierName();
			if (!IsPlainHiveFieldName(name)) {
				return "string";
			}
			fields.push_back(name + ":" + FromLogicalTypeForView(child.second));
		}
		return "struct<" + StringUtil::Join(fields, ",") + ">";
	}
	default:
		return "string";
	}
}

bool GlueTypes::PartitionValueIsNull(const string &str_value, const LogicalType &type) {
	if (str_value == HivePartitioning::DEFAULT_PARTITION_NAME) {
		return true;
	}
	// for a non-string column these are the spellings a NULL arrives as
	return type.id() != LogicalTypeId::VARCHAR && (StringUtil::CIEquals(str_value, "NULL") || str_value.empty());
}

Value GlueTypes::PartitionValue(ClientContext &context, const string &key, const string &str_value,
                                const LogicalType &type) {
	if (PartitionValueIsNull(str_value, type)) {
		return Value(type);
	}
	if (type.id() == LogicalTypeId::VARCHAR) {
		// verbatim: what Glue holds IS the value
		return Value(str_value);
	}
	Value value(str_value);
	auto cast = value.TryCastAs(context, type);
	if (!cast) {
		throw InvalidInputException("Unable to cast '%s' (from Glue partition column '%s') to: '%s'", str_value,
		                            StringUtil::Upper(key), type.ToString());
	}
	return std::move(*cast);
}

bool GlueTypes::IsAllowedHiveTypeChange(const LogicalType &from, const LogicalType &to) {
	if (from == to) {
		return true;
	}
	auto rank = [](LogicalTypeId id) -> int {
		switch (id) {
		case LogicalTypeId::TINYINT:
			return 1;
		case LogicalTypeId::SMALLINT:
			return 2;
		case LogicalTypeId::INTEGER:
			return 3;
		case LogicalTypeId::BIGINT:
			return 4;
		default:
			return 0;
		}
	};
	if (rank(from.id()) > 0 && rank(to.id()) > 0) {
		return rank(to.id()) > rank(from.id());
	}
	if (from.id() == LogicalTypeId::FLOAT && to.id() == LogicalTypeId::DOUBLE) {
		return true;
	}
	if (to.id() == LogicalTypeId::VARCHAR) {
		// everything can be read as a string
		return true;
	}
	return false;
}

bool GlueTypes::CanReadPartitionTypeAs(ClientContext &context, const LogicalType &from, const LogicalType &to) {
	if (from.IsNested() || to.IsNested() || IsAllowedHiveTypeChange(from, to)) {
		return true;
	}
	if (from.id() == LogicalTypeId::DECIMAL && to.id() == LogicalTypeId::DECIMAL) {
		return true;
	}
	return CastFunctionSet::ImplicitCastCost(context, from, to) >= 0;
}

static string NormalizedHiveType(const string &type) {
	auto result = StringUtil::Lower(type);
	result.erase(std::remove_if(result.begin(), result.end(), StringUtil::CharacterIsSpace), result.end());
	return result;
}

bool GlueTypes::SameColumnType(const string &a, const string &b) {
	try {
		return ToLogicalType(a) == ToLogicalType(b);
	} catch (std::exception &) {
		// a type the parser can not read is compared as text
		return NormalizedHiveType(a) == NormalizedHiveType(b);
	}
}

} // namespace duckdb
