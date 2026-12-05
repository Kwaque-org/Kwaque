#pragma once

#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/codec/transaction.h"
#include "src/model/checkpoint.h"
#include "src/model/checkpoint_wire.h"

#include <seastar/core/chunked_fifo.hh>
#include <seastar/core/future.hh>

#include <cstdint>
#include <span>

namespace kwaque::model {

enum class checkpoint_field : std::uint16_t {
    topic = 128,
    cursor_count = 129,
    range = 130,
    next = 131,
};

struct constructed_read_checkpoint final {
    read_checkpoint value;
    codec::decode_budget remaining;
};

struct decoded_read_checkpoint final {
    read_checkpoint value;
    codec::checkpoint_digest fingerprint;
    codec::decode_budget remaining;
};

struct encoded_read_checkpoint final {
    bytes::fragmented_buffer bytes;
    codec::checkpoint_digest fingerprint;
};

// Copies strictly ordered scalar entries into admitted private storage. Never
// sorts borrowed input. The fixed copy/comparison leaf needs at least 128 work
// bytes and 8 items.
// Input, work and abort stay alive, unmoved and exclusive through completion.
[[nodiscard]] seastar::future<codec::result<constructed_read_checkpoint>>
make_read_checkpoint(
  topic_id topic,
  std::span<const range_cursor> sorted,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {});

// Takes ownership before the first suspension. memory INCLUDES native source
// chunks, unlike the borrowed sorted path. Conversion needs 128 work bytes/8
// items; the bounded sorter also requires its count-dependent heap quantum and
// scratch reservation.
[[nodiscard]] seastar::future<codec::result<constructed_read_checkpoint>>
make_read_checkpoint_from_unordered(
  topic_id topic,
  seastar::chunked_fifo<range_cursor, 16>&& source,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {});

// Borrows a stable checked value; rejection preserves it. The writer emits an
// extension-free envelope with a fixed u32 count. Fixed wire leaves need at
// least 256 work bytes and 64 items.
[[nodiscard]] seastar::future<codec::result<encoded_read_checkpoint>>
encode_read_checkpoint(
  const read_checkpoint& value,
  codec::cooperative_work& work,
  byte_count parent_remaining,
  bytes::allocation_charge_fn charge,
  codec::field_context context = {});

seastar::future<codec::result<encoded_read_checkpoint>> encode_read_checkpoint(
  const read_checkpoint&&,
  codec::cooperative_work&,
  byte_count,
  bytes::allocation_charge_fn,
  codec::field_context = {}) = delete;

// One parent transaction: integrity, exact fixed-u32 body, independent topic
// expectation, strict key order and semantic fingerprint all precede commit.
// Caller first reserves the input once with reserve_decode_input. Fixed wire
// leaves need at least 256 work bytes and 64 items.
[[nodiscard]] seastar::future<codec::result<decoded_read_checkpoint>>
decode_read_checkpoint(
  bytes::fragmented_buffer_parser& input,
  topic_id expected_topic,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {},
  codec::input_boundary boundary = codec::input_boundary::open);

} // namespace kwaque::model
