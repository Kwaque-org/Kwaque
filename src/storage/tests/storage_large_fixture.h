#pragma once

#include "src/storage/encoded_batch.h"

namespace kwaque::storage::testing {
// Shared maximum fixture. Eight maximum-sized records fill the 8-MiB expanded
// region.
seastar::future<codec::result<encoded_assigned_batch>>
large_child(bool compressed, codec::cooperative_work&, byte_count remaining);
} // namespace kwaque::storage::testing
