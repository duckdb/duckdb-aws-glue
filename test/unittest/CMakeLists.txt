# Catch tests of the Glue partition expression's type, quoting and length rules,
# of functions/hive_reader_call.hpp, which no SQL reaches, of Glue states only
# the API reaches, and of what a copied plan's scans report, which no SQL shows;
# built only on request (make test-cpp)
add_executable(
  unittest_glue EXCLUDE_FROM_ALL
  main.cpp
  glue_partitions_test.cpp
  glue_partition_expression_test.cpp
  hive_reader_call_test.cpp
  hive_scan_copy_test.cpp
  glue_view_iceberg_test.cpp
  glue_types_test.cpp)
target_include_directories(unittest_glue
                           PRIVATE ${CMAKE_SOURCE_DIR}/third_party/catch)
set_target_properties(unittest_glue PROPERTIES RUNTIME_OUTPUT_DIRECTORY
                                               ${CMAKE_BINARY_DIR}/test)
target_link_libraries(unittest_glue duckdb_static)
link_threads(unittest_glue "")

# Linked and loaded in this order (glue looks up read_parquet when it loads),
# once the build has added the extensions that come after glue
function(link_unittest_glue_extensions)
  set(EXTENSIONS core_functions parquet json httpfs avro glue)
  duckdb_link_extensions(unittest_glue ${EXTENSIONS})
endfunction()
cmake_language(DEFER DIRECTORY ${CMAKE_SOURCE_DIR} CALL
               link_unittest_glue_extensions)
