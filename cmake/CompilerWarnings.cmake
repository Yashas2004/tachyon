# Strict warnings for tachyon's own targets.
#
# Applied per target, never globally, so third-party code pulled in with
# FetchContent (GoogleTest, Google Benchmark) is not held to our standard.
#
# -Wconversion and -Wsign-conversion matter most here: prices, quantities and
# order ids will be fixed-width integers, and a silent narrowing or sign flip
# is exactly the kind of bug that corrupts a book without ever crashing.
function(tachyon_set_warnings target)
    set(warnings
        -Wall
        -Wextra
        -Wpedantic
        -Wshadow
        -Wconversion
        -Wsign-conversion
        -Wold-style-cast
        -Wnon-virtual-dtor
        -Wnull-dereference
        -Wimplicit-fallthrough)

    if(TACHYON_WERROR)
        list(APPEND warnings -Werror)
    endif()

    target_compile_options(${target} PRIVATE ${warnings})
endfunction()
