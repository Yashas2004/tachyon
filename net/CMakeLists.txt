# Network order entry (Phase 5): the wire protocol, and later the TCP
# gateway and execution report publisher that put the pipeline behind it.
#
# A separate library so the engine stays network-agnostic: tachyon_net
# depends on tachyon, never the other way round, and nothing under include/
# includes a net header.
#
# Header-only until the gateway and publisher sources arrive.
add_library(tachyon_net INTERFACE)
add_library(tachyon::net ALIAS tachyon_net)
target_include_directories(tachyon_net INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(tachyon_net INTERFACE tachyon::tachyon)
