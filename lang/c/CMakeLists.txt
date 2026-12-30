#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
cmake_minimum_required(VERSION 3.1)
project(AvroC C)
enable_testing()

set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} ${CMAKE_SOURCE_DIR})

option(BUILD_EXAMPLES "Build examples." OFF)
option(BUILD_TESTS "Build tests." OFF)
option(BUILD_DOCS "Build docs." OFF)
option(THREADSAFE "Use thread-local error storage." ON)
# Eliminates warning about linker paths when linking both zlib and
# liblzma.
cmake_policy(SET CMP0003 NEW)

#-----------------------------------------------------------------------
# Retrieve the current version number

if (UNIX)
    execute_process(COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/version.sh project
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        RESULT_VARIABLE AVRO_VERSION_RESULT
        OUTPUT_VARIABLE AVRO_VERSION
        OUTPUT_STRIP_TRAILING_WHITESPACE)
    if(AVRO_VERSION_RESULT)
        message(FATAL_ERROR "Cannot determine Avro version number")
    endif(AVRO_VERSION_RESULT)

    execute_process(COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/version.sh libtool
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        RESULT_VARIABLE LIBAVRO_VERSION_RESULT
        OUTPUT_VARIABLE LIBAVRO_VERSION
        OUTPUT_STRIP_TRAILING_WHITESPACE)
    if(LIBAVRO_VERSION_RESULT)
        message(FATAL_ERROR "Cannot determine libavro version number")
    endif(LIBAVRO_VERSION_RESULT)

    execute_process(COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/version.sh libcurrent
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        RESULT_VARIABLE LIBAVRO_SOVERSION_RESULT
        OUTPUT_VARIABLE LIBAVRO_SOVERSION
        OUTPUT_STRIP_TRAILING_WHITESPACE)
    if(LIBAVRO_SOVERSION_RESULT)
        message(FATAL_ERROR "Cannot determine libavro version number")
    endif(LIBAVRO_SOVERSION_RESULT)

else(UNIX)
    # Hard code for win32 -- need to figure out how to port version.sh for
    # Windows.
    set(LIBAVRO_VERSION "22:0:0")
endif(UNIX)


#-----------------------------------------------------------------------
# Extract major.minor.patch from version number

if (UNIX)
    string(REGEX REPLACE "([0-9]+)\\..*"
        "\\1"
        AVRO_MAJOR_VERSION
        ${AVRO_VERSION}
    )
    string(REGEX REPLACE ".*\\.([0-9]+)\\..*"
        "\\1"
        AVRO_MINOR_VERSION
        ${AVRO_VERSION}
    )
    string(REGEX REPLACE ".*\\..*\\.([0-9]+).*"
        "\\1"
        AVRO_PATCH_VERSION
        ${AVRO_VERSION}
    )
    string(REGEX REPLACE ".*\\..*\\.[0-9]+(.*)"
        "\\1"
        AVRO_VERSION_EXTENSION
        ${AVRO_VERSION}
    )
endif(UNIX)

#-----------------------------------------------------------------------
# Source package support

include(CPackConfig.txt)
include(CheckLibraryExists)


if(APPLE)
    if (NOT CMAKE_INSTALL_NAME_DIR)
        set(CMAKE_INSTALL_NAME_DIR "${CMAKE_INSTALL_PREFIX}/lib")
    endif (NOT CMAKE_INSTALL_NAME_DIR)
endif(APPLE)

if(CMAKE_COMPILER_IS_GNUCC)
    add_definitions(-W -Wall)
endif(CMAKE_COMPILER_IS_GNUCC)

if (WIN32 AND NOT CMAKE_C_COMPILER_ID MATCHES "Clang")
   # Compile win32 in C++ to allow declarations after statements.
   # Only needed for MSVC's cl.exe: clang-cl supports C99 natively, and
   # compiling this C code as C++ fails under clang's stricter conversion
   # rules (e.g. string literal to void* in datafile.c).
   add_definitions(/TP)
endif()

# Uncomment to allow missing fields in the resolved-writer
# add_definitions(-DAVRO_ALLOW_MISSING_FIELDS_IN_RESOLVED_WRITER)

# Uncomment to allow non-atomic increment/decrement of reference count
# add_definitions(-DAVRO_ALLOW_NON_ATOMIC_REFCOUNT)

# Thread support
set(THREADS_LIBRARIES)
if(THREADSAFE)
    add_definitions(-DTHREADSAFE -D_REENTRANT)
    if(UNIX)
        set(CMAKE_THREAD_PREFER_PTHREAD ON)
        find_package(Threads REQUIRED)
        set(THREADS_LIBRARIES Threads::Threads)
    endif()
endif()

include_directories(${AvroC_SOURCE_DIR}/src)


# Enable codecs

find_package(ZLIB)
if (ZLIB_FOUND)
    set(ZLIB_PKG zlib)
    add_definitions(-DDEFLATE_CODEC)
    include_directories(${ZLIB_INCLUDE_DIRS})
    message("Enabled deflate codec")
else (ZLIB_FOUND)
    set(ZLIB_PKG "")
    set(ZLIB_LIBRARIES "")
    message("Disabled deflate codec. zlib not found.")
endif (ZLIB_FOUND)

find_package(Snappy CONFIG REQUIRED)
if (Snappy_FOUND AND ZLIB_FOUND)  # Snappy borrows crc32 from zlib
    set(SNAPPY_PKG libsnappy)
    add_definitions(-DSNAPPY_CODEC)
    set(SNAPPY_LIBRARIES Snappy::snappy)
    if (UNIX)
        set(SNAPPY_LIBRARIES ${SNAPPY_LIBRARIES} -lstdc++)
    endif ()
    include_directories(${SNAPPY_INCLUDE_DIRS})
    message("Enabled snappy codec")
else (Snappy_FOUND AND ZLIB_FOUND)
    set(SNAPPY_PKG "")
    set(SNAPPY_LIBRARIES "")
    message("Disabled snappy codec. libsnappy not found or zlib not found.")
endif (Snappy_FOUND AND ZLIB_FOUND)

find_package(LibLZMA REQUIRED)
set(LZMA_FOUND 1)
set(LZMA_LIBRARIES LibLZMA::LibLZMA)
if (LZMA_FOUND)
    set(LZMA_PKG liblzma)
    add_definitions(-DLZMA_CODEC)
    include_directories(${LZMA_INCLUDE_DIRS})
    link_directories(${LZMA_LIBRARY_DIRS})
    message("Enabled lzma codec")
else (LZMA_FOUND)
    set(LZMA_PKG "")
    set(LZMA_LIBRARIES "")
    message("Disabled lzma codec. liblzma not found.")
endif (LZMA_FOUND)

find_package(zstd CONFIG)
if (zstd_FOUND)
    set(ZSTD_PKG libzstd)
    add_definitions(-DZSTANDARD_CODEC)
    if (TARGET zstd::libzstd_static)
        set(ZSTD_LIBRARIES zstd::libzstd_static)
    else ()
        set(ZSTD_LIBRARIES zstd::libzstd_shared)
    endif ()
    # An embedding project's own zstd.h (DuckDB bundles zstd as C++ in its own namespace) must not hide libzstd's
    get_directory_property(INHERITED_INCLUDE_DIRS INCLUDE_DIRECTORIES)
    list(FILTER INHERITED_INCLUDE_DIRS EXCLUDE REGEX "/third_party/zstd/include$")
    set_property(DIRECTORY PROPERTY INCLUDE_DIRECTORIES "${INHERITED_INCLUDE_DIRS}")
    message("Enabled zstandard codec")
else (zstd_FOUND)
    set(ZSTD_PKG "")
    set(ZSTD_LIBRARIES "")
    message("Disabled zstandard codec. libzstd not found.")
endif (zstd_FOUND)

find_package(BZip2)
if (BZIP2_FOUND)
    set(BZIP2_PKG bzip2)
    add_definitions(-DBZIP2_CODEC)
    set(BZIP2_LIBRARIES BZip2::BZip2)
    message("Enabled bzip2 codec")
else (BZIP2_FOUND)
    set(BZIP2_PKG "")
    set(BZIP2_LIBRARIES "")
    message("Disabled bzip2 codec. libbz2 not found.")
endif (BZIP2_FOUND)

set(CODEC_LIBRARIES ${ZLIB_LIBRARIES} ${LZMA_LIBRARIES} ${SNAPPY_LIBRARIES} ${ZSTD_LIBRARIES} ${BZIP2_LIBRARIES})
set(CODEC_PKG "@ZLIB_PKG@ @LZMA_PKG@ @SNAPPY_PKG@ @ZSTD_PKG@ @BZIP2_PKG@")

# Jansson JSON library
find_package(jansson CONFIG REQUIRED)
if (jansson_FOUND)
    set(JANSSON_PKG libjansson)
    set(JANSSON_LIBRARIES jansson::jansson)
    include_directories(${JANSSON_INCLUDE_DIRS})
    link_directories(${JANSSON_LIBRARY_DIRS})
else (jansson_FOUND)
    message(FATAL_ERROR "libjansson >=2.3 not found")
endif (jansson_FOUND)


add_subdirectory(src)
if(BUILD_EXAMPLES)
add_subdirectory(examples)
endif()
if(BUILD_TESTS)
add_subdirectory(tests)
endif()
if(BUILD_DOCS)
add_subdirectory(docs)
endif()
add_custom_target(pretty
    "${CMAKE_COMMAND}" -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake_pretty.cmake")
