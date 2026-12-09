add_subdirectory(insert)
add_subdirectory(stats)

add_library_unity(
  glue_planning
  OBJECT
  glue_partition_expression.cpp
  hive_field_conversion.cpp
  hive_limit_bound.cpp
  hive_multi_file_reader.cpp
  hive_partition_cache.cpp
  hive_partition_pruning.cpp
  hive_query_cache.cpp)
set(GLUE_EXTENSION_FILES
    ${GLUE_EXTENSION_FILES} $<TARGET_OBJECTS:glue_planning>
    PARENT_SCOPE)
