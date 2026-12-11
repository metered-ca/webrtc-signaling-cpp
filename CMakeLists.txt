cmake_minimum_required(VERSION 3.16)
project(realtime_signalling_cpp LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(BUILD_DEMO "Build the demo (needs libdatachannel built with USE_NICE=ON)" ON)
option(BUILD_CLIENT_TESTS "Build the RealtimeClient tests (need libdatachannel with WebSocket support, POSIX only)" OFF)

if(MSVC)
	add_compile_definitions(_CRT_SECURE_NO_WARNINGS) # std::getenv in options.h
endif()

# libcurl must be built with WebSocket support (the WSS component). The
# program checks it again when it starts.
find_package(CURL REQUIRED COMPONENTS WSS)
find_package(nlohmann_json REQUIRED)
find_package(Threads REQUIRED)

# The Realtime Messaging client on its own: RealtimeClient.h/.cpp + libcurl +
# nlohmann/json. Copy the two files into your project, or link this target.
add_library(realtime_client STATIC RealtimeClient.cpp RealtimeClient.h)
target_include_directories(realtime_client PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(realtime_client PUBLIC CURL::libcurl nlohmann_json::nlohmann_json Threads::Threads)

# TURN over TLS for libnice-based WebRTC stacks.
add_library(turn_tls_tunnel STATIC TurnTlsTunnel.cpp TurnTlsTunnel.h)
target_include_directories(turn_tls_tunnel PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(turn_tls_tunnel PUBLIC CURL::libcurl Threads::Threads)

if(WIN32)
	target_link_libraries(realtime_client PUBLIC ws2_32)
	target_link_libraries(turn_tls_tunnel PUBLIC ws2_32)
	target_compile_definitions(realtime_client PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
	target_compile_definitions(turn_tls_tunnel PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
endif()

if(BUILD_DEMO OR BUILD_CLIENT_TESTS)
	find_package(LibDataChannel REQUIRED)
endif()

if(BUILD_DEMO)
	add_executable(realtime-signalling-demo main.cpp options.h)
	target_link_libraries(realtime-signalling-demo
		PRIVATE realtime_client turn_tls_tunnel LibDataChannel::LibDataChannel)
endif()

if(BUILD_CLIENT_TESTS)
	if(WIN32)
		message(FATAL_ERROR "The client tests are POSIX only.")
	endif()
	enable_testing()
	add_executable(realtime-client-test tests/realtime_client_test.cpp)
	target_link_libraries(realtime-client-test PRIVATE realtime_client LibDataChannel::LibDataChannel)
	add_test(NAME realtime-client-test COMMAND realtime-client-test)
	set_tests_properties(realtime-client-test PROPERTIES TIMEOUT 180)
endif()
