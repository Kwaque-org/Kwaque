#pragma once

#include "src/codec/cooperative.h"
#include "src/codec/transaction.h"
#include "src/protocol/control.h"
#include "src/protocol/frame.h"

namespace kwaque::protocol {

struct control_expectation final {
    std::optional<model::cluster_id> cluster;
    std::optional<model::broker_id> broker;
    std::optional<model::topic_id> topic;
};
struct decoded_control final {
    control value;
    codec::decode_budget remaining;
};

// Consume one of the four concrete owning control aggregates, validate its
// domains and ordered sets, and retain its admitted capacities. Transfer
// precedes the first await; failure joins bounded teardown.
[[nodiscard]] seastar::future<codec::result<decoded_control>> make_control(
  control_data&&,
  codec::decode_budget memory,
  codec::cooperative_work&,
  codec::field_context = {});

// Borrow a validated, unmoved owner exclusively through completion. Writers
// emit sorted packed advertisements and drop received unknown fields; bytes are
// not a canonical identity. Native exceptions and cancellation join cleanup
// before returning; the input remains unchanged.
[[nodiscard]] seastar::future<codec::result<bytes::fragmented_buffer>>
encode_control(
  const control&,
  codec::cooperative_work&,
  codec::operation_usage other_live,
  byte_count parent_remaining,
  bytes::allocation_charge_fn,
  codec::field_context = {});
void encode_control(
  const control&&,
  codec::cooperative_work&,
  codec::operation_usage,
  byte_count,
  bytes::allocation_charge_fn,
  codec::field_context = {}) = delete;

// Decode the exact complete remaining payload under an independently selected
// control kind; raw kinds reject without a trial parse. Reserve this parser
// once with reserve_decode_input. work, abort and input remain alive, unmoved
// and exclusive until completion.
//
// Failure, exception or observed cancellation restores position/marks; success
// consumes the exact remaining extent after joined cleanup and a final poll. No
// generated objects or borrowed payload views escape.
//
// Expected IDs must be nonnil; inapplicable expectations reject as invalid
// arguments. A discovery request may omit its expected cluster.
[[nodiscard]] seastar::future<codec::result<decoded_control>> decode_control(
  bytes::fragmented_buffer_parser& input,
  frame_kind expected_kind,
  control_expectation expected,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context = {});

} // namespace kwaque::protocol
