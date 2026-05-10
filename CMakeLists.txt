cmake_minimum_required(VERSION 3.20)
project(dkvs LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)

include(FetchContent)

# Standalone Asio (header-only, no Boost)
FetchContent_Declare(
  asio
  GIT_REPOSITORY https://github.com/chriskohlhoff/asio.git
  GIT_TAG asio-1-30-2
)
FetchContent_MakeAvailable(asio)
add_library(asio INTERFACE)
target_include_directories(asio SYSTEM INTERFACE ${asio_SOURCE_DIR}/asio/include)
target_compile_definitions(asio INTERFACE ASIO_STANDALONE ASIO_NO_DEPRECATED)
find_package(Threads REQUIRED)
target_link_libraries(asio INTERFACE Threads::Threads)

# GoogleTest
FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://github.com/google/googletest.git
  GIT_TAG v1.15.2
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

# Core library — everything except main()
add_library(dkvs_core
  src/common/log.cpp
  src/net/frame.cpp
  src/net/session.cpp
  src/net/server.cpp
  src/net/client.cpp
  src/client/sync_client.cpp
  src/kv/store.cpp
  src/raft/client_messages.cpp
  src/raft/log.cpp
  src/raft/messages.cpp
  src/raft/node.cpp
  src/storage/wal.cpp
)
target_include_directories(dkvs_core PUBLIC src)
target_link_libraries(dkvs_core PUBLIC asio)

add_executable(dkvs_node src/node/main.cpp)
target_link_libraries(dkvs_node PRIVATE dkvs_core)

enable_testing()
add_subdirectory(tests)
