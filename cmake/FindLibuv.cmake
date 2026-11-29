option(ASYNC_SIMPLE_FETCH_LIBUV "Download libuv when it cannot be found locally" ON)
set(ASYNC_SIMPLE_LIBUV_GIT_TAG "v1.53.0" CACHE STRING "libuv git tag used for automatic download")
set(ASYNC_SIMPLE_LIBUV_GIT_REPOSITORY "https://github.com/libuv/libuv.git"
    CACHE STRING "libuv git repository used for automatic download")

if(TARGET Libuv::Libuv)
    set(Libuv_FOUND TRUE)
    return()
endif()

if(ASYNC_SIMPLE_LIBUV_SOURCE_DIR)
    if(NOT EXISTS "${ASYNC_SIMPLE_LIBUV_SOURCE_DIR}/include/uv.h")
        message(FATAL_ERROR "ASYNC_SIMPLE_LIBUV_SOURCE_DIR must contain include/uv.h")
    endif()
    set(LIBUV_BUILD_SHARED OFF CACHE BOOL "Build shared libuv" FORCE)
    set(LIBUV_BUILD_TESTS OFF CACHE BOOL "Build libuv tests" FORCE)
    set(LIBUV_BUILD_BENCH OFF CACHE BOOL "Build libuv benchmarks" FORCE)
    add_subdirectory("${ASYNC_SIMPLE_LIBUV_SOURCE_DIR}" "${CMAKE_BINARY_DIR}/libuv")
    add_library(Libuv::Libuv INTERFACE IMPORTED GLOBAL)
    target_link_libraries(Libuv::Libuv INTERFACE uv_a)
    set(Libuv_FOUND TRUE)
    return()
endif()

find_package(libuv CONFIG QUIET)
foreach(libuv_target IN ITEMS libuv::uv_a uv_a libuv::uv uv)
    if(TARGET ${libuv_target})
        add_library(Libuv::Libuv INTERFACE IMPORTED GLOBAL)
        target_link_libraries(Libuv::Libuv INTERFACE ${libuv_target})
        set(Libuv_FOUND TRUE)
        return()
    endif()
endforeach()

find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
    pkg_check_modules(PC_LIBUV QUIET IMPORTED_TARGET libuv)
endif()
find_path(LIBUV_INCLUDE_DIR NAMES uv.h HINTS ${PC_LIBUV_INCLUDE_DIRS})
find_library(LIBUV_LIBRARY NAMES uv libuv HINTS ${PC_LIBUV_LIBRARY_DIRS})

if(NOT (LIBUV_INCLUDE_DIR AND LIBUV_LIBRARY) AND ASYNC_SIMPLE_FETCH_LIBUV)
    message(STATUS "libuv not found locally; downloading ${ASYNC_SIMPLE_LIBUV_GIT_TAG}"
                   " from ${ASYNC_SIMPLE_LIBUV_GIT_REPOSITORY}")
    include(FetchContent)
    FetchContent_Declare(
        libuv
        GIT_REPOSITORY "${ASYNC_SIMPLE_LIBUV_GIT_REPOSITORY}"
        GIT_TAG "${ASYNC_SIMPLE_LIBUV_GIT_TAG}"
        GIT_SHALLOW ON
    )
    set(LIBUV_BUILD_SHARED OFF CACHE BOOL "" FORCE)
    set(LIBUV_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(LIBUV_BUILD_BENCH OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(libuv)
    add_library(Libuv::Libuv INTERFACE IMPORTED GLOBAL)
    target_link_libraries(Libuv::Libuv INTERFACE uv_a)
    set(Libuv_FOUND TRUE)
    return()
endif()

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(Libuv REQUIRED_VARS LIBUV_INCLUDE_DIR LIBUV_LIBRARY)
mark_as_advanced(LIBUV_INCLUDE_DIR LIBUV_LIBRARY)

if(Libuv_FOUND)
    add_library(Libuv::Libuv INTERFACE IMPORTED GLOBAL)
    if(TARGET PkgConfig::PC_LIBUV)
        target_link_libraries(Libuv::Libuv INTERFACE PkgConfig::PC_LIBUV)
    else()
        target_include_directories(Libuv::Libuv INTERFACE "${LIBUV_INCLUDE_DIR}")
        target_link_libraries(Libuv::Libuv INTERFACE "${LIBUV_LIBRARY}")
        if(WIN32)
            target_link_libraries(Libuv::Libuv INTERFACE
                psapi user32 advapi32 iphlpapi userenv ws2_32 dbghelp
                ole32 shell32 synchronization)
        else()
            target_link_libraries(Libuv::Libuv INTERFACE Threads::Threads ${CMAKE_DL_LIBS})
            if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
                target_link_libraries(Libuv::Libuv INTERFACE rt)
            endif()
        endif()
    endif()
endif()
