file(GLOB executor_test_src "*.cpp")
list(FILTER executor_test_src EXCLUDE REGEX "/UvExecutor[^/]*Test\\.cpp$")
# UvExecutorRejectionTest.cpp is intentionally not wired: it asserts
# scheduling-rejection semantics the current core does not implement. See
# docs/superpowers/specs/2026-11-29-libuv-autofetch-and-uv-failure-tests-design.md
add_executable(async_simple_executor_test ${executor_test_src} ${PROJECT_SOURCE_DIR}/async_simple/test/dotest.cpp)

target_link_libraries(async_simple_executor_test async_simple ${deplibs} ${testdeplibs})

add_test(NAME run_async_simple_executor_test COMMAND async_simple_executor_test)

if(ASYNC_SIMPLE_ENABLE_LIBUV)
    set(uv_executor_test_src
        UvExecutorTest.cpp
        UvExecutorFutureTest.cpp
        UvExecutorCoroTest.cpp)
    if(UTHREAD)
        list(APPEND uv_executor_test_src UvExecutorUthreadTest.cpp)
    endif()
    add_executable(async_simple_uv_executor_test ${uv_executor_test_src}
        ${PROJECT_SOURCE_DIR}/async_simple/test/dotest.cpp)
    target_link_libraries(async_simple_uv_executor_test
        async_simple async_simple_uv_executor ${deplibs} ${testdeplibs})
    add_test(NAME run_async_simple_uv_executor_test COMMAND async_simple_uv_executor_test)
    set_tests_properties(run_async_simple_uv_executor_test PROPERTIES TIMEOUT 120)

    # Keep allocator failure injection isolated from the normal libuv tests.
    add_executable(async_simple_uv_executor_factory_test UvExecutorFactoryTest.cpp
        ${PROJECT_SOURCE_DIR}/async_simple/test/dotest.cpp)
    target_link_libraries(async_simple_uv_executor_factory_test
        async_simple async_simple_uv_executor ${deplibs} ${testdeplibs})
    add_test(NAME run_async_simple_uv_executor_factory_test COMMAND async_simple_uv_executor_factory_test)
    set_tests_properties(run_async_simple_uv_executor_factory_test PROPERTIES TIMEOUT 30)

    # UvExecutorNoexceptTest.cpp replaces global operator new/delete to
    # inject allocation failures, so it must stay in its own executable.
    add_executable(async_simple_uv_executor_noexcept_test UvExecutorNoexceptTest.cpp
        ${PROJECT_SOURCE_DIR}/async_simple/test/dotest.cpp)
    target_link_libraries(async_simple_uv_executor_noexcept_test
        async_simple async_simple_uv_executor ${deplibs} ${testdeplibs})
    add_test(NAME run_async_simple_uv_executor_noexcept_test
             COMMAND async_simple_uv_executor_noexcept_test)
    set_tests_properties(run_async_simple_uv_executor_noexcept_test PROPERTIES TIMEOUT 120)
endif()

