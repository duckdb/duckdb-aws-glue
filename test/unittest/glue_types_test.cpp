#include "catch.hpp"
#include "duckdb.hpp"
#include "core/glue_types.hpp"

using namespace duckdb;

TEST_CASE("Glue type names spelled with spaces parse", "[glue_types]") {
	REQUIRE(GlueTypes::ToLogicalType("timestamp with time zone") == LogicalType::TIMESTAMP_TZ);
	REQUIRE(GlueTypes::ToLogicalType("timestamp with local time zone") == LogicalType::TIMESTAMP_TZ);
	REQUIRE(GlueTypes::ToLogicalType("timestamptz") == LogicalType::TIMESTAMP_TZ);
	// upper case, repeated whitespace, and whitespace around the name
	REQUIRE(GlueTypes::ToLogicalType("TIMESTAMP  WITH \t TIME ZONE") == LogicalType::TIMESTAMP_TZ);
	REQUIRE(GlueTypes::ToLogicalType("  timestamp with time zone  ") == LogicalType::TIMESTAMP_TZ);
	// nested
	REQUIRE(GlueTypes::ToLogicalType("array<timestamp with time zone>") ==
	        LogicalType::LIST(LogicalType::TIMESTAMP_TZ));
	REQUIRE(GlueTypes::ToLogicalType("array< timestamp with time zone >") ==
	        LogicalType::LIST(LogicalType::TIMESTAMP_TZ));
	REQUIRE(GlueTypes::ToLogicalType("map<string,timestamp with time zone>") ==
	        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::TIMESTAMP_TZ));
	REQUIRE(GlueTypes::ToLogicalType("struct<a b:timestamp with time zone,c:int>") ==
	        LogicalType::STRUCT({{"a b", LogicalType::TIMESTAMP_TZ}, {"c", LogicalType::INTEGER}}));
}

TEST_CASE("Glue type names the parser does not read still fail", "[glue_types]") {
	// names with spaces that are not a supported type
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType("double precision"), Catch::Contains("'double precision'"));
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType("double precision"), Catch::Contains("is not supported"));
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType("int foo"), Catch::Contains("is not supported"));
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType("array<int foo>"), Catch::Contains("is not supported"));
	// types the parser does not map
	for (auto name : {"json", "utinyint", "hugeint", "interval"}) {
		REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType(name), Catch::Contains("is not supported"));
	}
	// text after a complete type
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType("struct<a:int>x"), Catch::Contains("trailing characters"));
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType("array<int>x"), Catch::Contains("trailing characters"));
	// a missing type name
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType("array<>"), Catch::Contains("Expected a type name"));
	REQUIRE_THROWS_WITH(GlueTypes::ToLogicalType(""), Catch::Contains("Expected a type name"));
}
