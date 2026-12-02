add_library_unity(glue_planning_insert OBJECT glue_hive_insert.cpp
                  statistics.cpp)
set(GLUE_EXTENSION_FILES
    ${GLUE_EXTENSION_FILES} $<TARGET_OBJECTS:glue_planning_insert>
    PARENT_SCOPE)
