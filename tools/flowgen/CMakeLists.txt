# flowgen: deterministic realistic order flow (see include/flowgen/flowgen.hpp).
# A library, so the pipeline benchmark and the Phase 5 load client can share
# it, plus a small CLI that prints statistics of a generated stream.
add_library(tachyon_flowgen STATIC
    flowgen.cpp)
add_library(tachyon::flowgen ALIAS tachyon_flowgen)
target_include_directories(tachyon_flowgen PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(tachyon_flowgen PUBLIC tachyon::tachyon)
tachyon_set_warnings(tachyon_flowgen)

add_executable(tachyon_flowgen_cli
    main.cpp)
set_target_properties(tachyon_flowgen_cli PROPERTIES OUTPUT_NAME tachyon_flowgen)
target_link_libraries(tachyon_flowgen_cli PRIVATE tachyon::flowgen)
tachyon_set_warnings(tachyon_flowgen_cli)
