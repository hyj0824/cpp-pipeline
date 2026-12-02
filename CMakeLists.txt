cmake_minimum_required(VERSION 3.16)
project(utils-pipeline VERSION 0.1.0 LANGUAGES CXX)

include(GNUInstallDirs)

# 只有"本仓库被当成顶层工程"时，才做这些会强加给别人的事。
# 作为子项目（add_subdirectory / FetchContent）接入时一律不做。
if(PROJECT_IS_TOP_LEVEL)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
    if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
        set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "Build type" FORCE)
    endif()
endif()

# ---------------------------------------------------------------------------
# header-only 库：一个 INTERFACE 目标，只需要 C++20 + Threads
# ---------------------------------------------------------------------------
add_library(utils_pipeline INTERFACE)
add_library(utils::pipeline ALIAS utils_pipeline)
# 导出后的名字：EXPORT 用目标名 + 命名空间拼成 utils::utils_pipeline，
# 所以这里显式指定导出名，装完后下游拿到的是 utils::pipeline（alias 本身不会被导出）
set_target_properties(utils_pipeline PROPERTIES EXPORT_NAME pipeline)
target_compile_features(utils_pipeline INTERFACE cxx_std_20)   # 下游不必自己设 C++ 标准
target_include_directories(utils_pipeline INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

find_package(Threads REQUIRED)
target_link_libraries(utils_pipeline INTERFACE Threads::Threads)

# ---------------------------------------------------------------------------
# 示例
# ---------------------------------------------------------------------------
# 关掉所有统计埋点（零成本的性能模式）。注意：会改变内联函数体，
# 整个可执行文件必须一致，所以这里作为全局 INTERFACE 定义下发。
option(UTILS_PIPELINE_NO_STATS "Compile out all stats instrumentation" OFF)
if(UTILS_PIPELINE_NO_STATS)
    target_compile_definitions(utils_pipeline INTERFACE UTILS_PIPELINE_NO_STATS)
    message(STATUS "utils::pipeline: stats instrumentation disabled")
endif()

# 示例/测试/基准默认只在"顶层工程"构建；接入别人的项目时默认全关
set(UTILS_PIPELINE_DEV_DEFAULT OFF)
if(PROJECT_IS_TOP_LEVEL)
    set(UTILS_PIPELINE_DEV_DEFAULT ON)
endif()

option(UTILS_PIPELINE_BUILD_EXAMPLES "Build examples" ${UTILS_PIPELINE_DEV_DEFAULT})

if(UTILS_PIPELINE_BUILD_EXAMPLES)
    file(GLOB UTILS_EXAMPLE_SOURCES CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/examples/*.cpp")
    foreach(source IN LISTS UTILS_EXAMPLE_SOURCES)
        get_filename_component(name "${source}" NAME_WE)
        add_executable(${name} "${source}")
        target_link_libraries(${name} PRIVATE utils::pipeline)
        if(MSVC)
            target_compile_options(${name} PRIVATE /W4 /utf-8)
        else()
            target_compile_options(${name} PRIVATE -Wall -Wextra -Wpedantic)
        endif()
    endforeach()
endif()


# ---------------------------------------------------------------------------
# 基准（README 里数据的出处）
# ---------------------------------------------------------------------------
option(UTILS_PIPELINE_BUILD_BENCHMARKS "Build benchmarks" ${UTILS_PIPELINE_DEV_DEFAULT})

if(UTILS_PIPELINE_BUILD_BENCHMARKS)
    file(GLOB UTILS_BENCH_SOURCES CONFIGURE_DEPENDS
        "${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/*.cpp")
    # 与成熟方案的对照基准需要外部依赖（Taskflow/TBB），单独开关，见文件末尾
    list(FILTER UTILS_BENCH_SOURCES EXCLUDE REGEX "(vs_taskflow|vision_blocking)\\.cpp$")
    foreach(source IN LISTS UTILS_BENCH_SOURCES)
        get_filename_component(name "${source}" NAME_WE)
        add_executable(${name} "${source}")
        target_link_libraries(${name} PRIVATE utils::pipeline)
        if(NOT MSVC)
            target_compile_options(${name} PRIVATE -Wall -Wextra -Wpedantic)
        endif()
    endforeach()
endif()

# ---------------------------------------------------------------------------
# 测试（顶层工程默认开启；ctest 运行）
# ---------------------------------------------------------------------------
option(UTILS_PIPELINE_BUILD_TESTS "Build stress tests" ${UTILS_PIPELINE_DEV_DEFAULT})

if(UTILS_PIPELINE_BUILD_TESTS)
    file(GLOB UTILS_TEST_SOURCES CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp")
    foreach(source IN LISTS UTILS_TEST_SOURCES)
        get_filename_component(name "${source}" NAME_WE)
        add_executable(${name} "${source}")
        target_link_libraries(${name} PRIVATE utils::pipeline)
        if(NOT MSVC)
            target_compile_options(${name} PRIVATE -Wall -Wextra -Wpedantic)
        endif()
        add_test(NAME ${name} COMMAND ${name})
        set_tests_properties(${name} PROPERTIES TIMEOUT 120)
    endforeach()
    enable_testing()
endif()

# ---------------------------------------------------------------------------
# 安装与导出：装完之后下游可以 find_package(utils-pipeline) + utils::pipeline
# ---------------------------------------------------------------------------
include(CMakePackageConfigHelpers)

set(UTILS_PIPELINE_CMAKE_DIR ${CMAKE_INSTALL_LIBDIR}/cmake/utils-pipeline)

install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(TARGETS utils_pipeline EXPORT utils-pipeline-targets)
install(EXPORT utils-pipeline-targets
    NAMESPACE utils::
    DESTINATION ${UTILS_PIPELINE_CMAKE_DIR})

configure_package_config_file(
    cmake/utils-pipeline-config.cmake.in
    "${CMAKE_CURRENT_BINARY_DIR}/utils-pipeline-config.cmake"
    INSTALL_DESTINATION ${UTILS_PIPELINE_CMAKE_DIR})
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/utils-pipeline-config-version.cmake"
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/utils-pipeline-config.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/utils-pipeline-config-version.cmake"
    DESTINATION ${UTILS_PIPELINE_CMAKE_DIR})

# ---------------------------------------------------------------------------
# 对照基准：utils::pipeline vs 成熟方案（Taskflow / oneTBB）
#
# 需要外部依赖，且 Taskflow 默认要联网抓取，因此默认关闭：
#   cmake -DUTILS_PIPELINE_BENCH_VS_TASKFLOW=ON ..
#   cmake -DUTILS_PIPELINE_BENCH_VS_TASKFLOW=ON -DUTILS_PIPELINE_TASKFLOW_DIR=/path/to/taskflow ..
# 产物：vs_taskflow（统计埋点开）、vs_taskflow_nostats（-DUTILS_PIPELINE_NO_STATS）
# ---------------------------------------------------------------------------
option(UTILS_PIPELINE_BENCH_VS_TASKFLOW "Build the Taskflow/TBB comparison benchmark" OFF)
set(UTILS_PIPELINE_TASKFLOW_TAG "v4.1.0" CACHE STRING "Taskflow git tag to fetch")
set(UTILS_PIPELINE_TASKFLOW_DIR "" CACHE PATH "Existing Taskflow source dir (skips the download)")

if(UTILS_PIPELINE_BENCH_VS_TASKFLOW)
    if(UTILS_PIPELINE_TASKFLOW_DIR)
        set(UTILS_TASKFLOW_INCLUDE_DIR "${UTILS_PIPELINE_TASKFLOW_DIR}")
    else()
        include(FetchContent)
        # SOURCE_SUBDIR 指向一个没有 CMakeLists.txt 的目录：只把源码取下来，
        # 不把 Taskflow 自己的工程（测试/示例/全局 CMAKE_* 设置）拉进本工程
        FetchContent_Declare(taskflow
            GIT_REPOSITORY https://github.com/taskflow/taskflow.git
            GIT_TAG ${UTILS_PIPELINE_TASKFLOW_TAG}
            GIT_SHALLOW TRUE
            SOURCE_SUBDIR doxygen)
        FetchContent_MakeAvailable(taskflow)
        set(UTILS_TASKFLOW_INCLUDE_DIR "${taskflow_SOURCE_DIR}")
    endif()

    if(NOT EXISTS "${UTILS_TASKFLOW_INCLUDE_DIR}/taskflow/taskflow.hpp")
        message(FATAL_ERROR "Taskflow not found at ${UTILS_TASKFLOW_INCLUDE_DIR}")
    endif()

    add_library(utils_bench_taskflow INTERFACE)
    target_include_directories(utils_bench_taskflow INTERFACE "${UTILS_TASKFLOW_INCLUDE_DIR}")

    find_package(TBB QUIET COMPONENTS tbb)

    foreach(variant IN ITEMS stats nostats)
        if(variant STREQUAL "nostats")
            set(UTILS_BENCH_NAME vs_taskflow_nostats)
        else()
            set(UTILS_BENCH_NAME vs_taskflow)
        endif()
        add_executable(${UTILS_BENCH_NAME} "${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/vs_taskflow.cpp")
        target_link_libraries(${UTILS_BENCH_NAME} PRIVATE utils::pipeline utils_bench_taskflow)
        if(variant STREQUAL "nostats")
            target_compile_definitions(${UTILS_BENCH_NAME} PRIVATE UTILS_PIPELINE_NO_STATS)
        endif()
        if(TBB_FOUND)
            target_link_libraries(${UTILS_BENCH_NAME} PRIVATE TBB::tbb)
            target_compile_definitions(${UTILS_BENCH_NAME} PRIVATE UTILS_BENCH_HAVE_TBB=1)
        else()
            message(STATUS "utils::pipeline: oneTBB not found, TBB engine disabled in benchmark")
        endif()
        if(NOT MSVC)
            target_compile_options(${UTILS_BENCH_NAME} PRIVATE -O3 -Wall -Wextra -Wpedantic)
        endif()
    endforeach()

    # 视觉/长任务形态（大载荷 + 阻塞阶段 + 多路流）：只需要 Taskflow
    add_executable(vision_blocking "${CMAKE_CURRENT_SOURCE_DIR}/benchmarks/vision_blocking.cpp")
    target_link_libraries(vision_blocking PRIVATE utils::pipeline utils_bench_taskflow)
    if(NOT MSVC)
        target_compile_options(vision_blocking PRIVATE -O3 -Wall -Wextra -Wpedantic)
    endif()
endif()
