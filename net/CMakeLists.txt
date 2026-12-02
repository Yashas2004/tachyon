# Network order entry (Phase 5): the wire protocol, the TCP gateway and the
# execution report publisher that put the pipeline behind TCP.
#
# A separate library so the engine stays network-agnostic: tachyon_net
# depends on tachyon, never the other way round, and nothing under include/
# includes a net header.
add_library(tachyon_net STATIC
    src/gateway.cpp
    src/publisher.cpp)
add_library(tachyon::net ALIAS tachyon_net)
target_include_directories(tachyon_net PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(tachyon_net PUBLIC tachyon::tachyon)
tachyon_set_warnings(tachyon_net)

# The server executable: flags, signal handling and stats printing around
# tachyon::net::Server (include/tachyon/net/server.hpp).
add_executable(tachyon_server
    server_main.cpp)
target_link_libraries(tachyon_server PRIVATE tachyon::net)
tachyon_set_warnings(tachyon_server)
