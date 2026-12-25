cmake_minimum_required(VERSION 3.20)
project(spanner_adbc_validation LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Set before fetching arrow-adbc, so that the driver manager and the suite are instrumented too.
set(SPANNER_VALIDATION_SANITIZE "" CACHE STRING "-fsanitize list, such as address,undefined")
if(SPANNER_VALIDATION_SANITIZE)
  add_compile_options(-fsanitize=${SPANNER_VALIDATION_SANITIZE}
                      -fno-omit-frame-pointer -fno-sanitize-recover=all)
  add_link_options(-fsanitize=${SPANNER_VALIDATION_SANITIZE})
endif()

# Keep this on the release of the adbc_* crates in Cargo.toml.
set(ARROW_ADBC_TAG "apache-arrow-adbc-25")

# arrow-adbc's own defaults don't apply when it is part of another project.
set(ADBC_BUILD_SHARED ON)
set(ADBC_BUILD_TESTS ON)
set(ADBC_DRIVER_MANAGER ON)
set(ADBC_WITH_VENDORED_FMT ON)
set(ADBC_WITH_VENDORED_NANOARROW ON)
# A host's GoogleTest would only be visible to arrow-adbc, so have it fetch its own.
set(CMAKE_DISABLE_FIND_PACKAGE_GTest TRUE)

include(FetchContent)
FetchContent_Declare(
  arrow_adbc
  GIT_REPOSITORY https://github.com/apache/arrow-adbc.git
  GIT_TAG ${ARROW_ADBC_TAG}
  GIT_SHALLOW TRUE
  SOURCE_SUBDIR c)
FetchContent_MakeAvailable(arrow_adbc)

add_executable(spanner_validation spanner_validation.cc)
target_link_libraries(spanner_validation PRIVATE adbc_validation
                                                 adbc_driver_manager_shared
                                                 GTest::gtest_main)
target_compile_options(
  spanner_validation PRIVATE -Wall -Wextra -Wpedantic -Wshadow -Wconversion
                             -Wsign-conversion -Werror)
target_include_directories(
  spanner_validation SYSTEM
  PRIVATE "${arrow_adbc_SOURCE_DIR}/c" "${arrow_adbc_SOURCE_DIR}/c/include"
          "${arrow_adbc_SOURCE_DIR}/c/vendor" "${arrow_adbc_SOURCE_DIR}/c/driver")
