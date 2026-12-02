# tachyon_loadclient: open-loop TCP load generator for tachyon_server that
# measures order-to-ack latency (see main.cpp). Uses flowgen for the order
# flow and the net library's codec and frame assembler for the wire format.
add_executable(tachyon_loadclient
    main.cpp)
target_link_libraries(tachyon_loadclient PRIVATE
    tachyon::bench_support
    tachyon::flowgen
    tachyon::net)
tachyon_set_warnings(tachyon_loadclient)
