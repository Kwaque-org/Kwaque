#include "src/metadata/objects_producer.h"

#include "src/codec/error.h"
#include "src/codec/format_registry.h"
#include "src/codec/wire.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/served_time.h"

#include <cstdint>
#include <span>

namespace kwaque::metadata {
namespace {
constexpr std::uint16_t producer_field = 77;
constexpr codec::field_context context{
  static_cast<std::uint16_t>(codec::format_family::metadata_snapshot)};

model::producer_epoch epoch(codec::wire_reader& in) noexcept {
    return model::producer_epoch::make(in.number<std::uint64_t>())
      .value_or(model::producer_epoch{});
}
} // namespace

bool is_valid(const producer& of) noexcept {
    return !of.id.is_nil() && !of.tenant.is_nil() && of.epoch.is_valid()
           && of.last_epoch < of.epoch && of.active_at.is_valid();
}

void write(codec::wire_writer& out, const producer& of) noexcept {
    out.id(of.id)
      .id(of.tenant)
      .number(of.epoch.value())
      .number(of.last_epoch.value())
      .number(of.active_at.nanoseconds());
}

codec::result<producer>
read_producer(std::span<const char, producer_bytes.value()> object) noexcept {
    codec::wire_reader in{object, context, producer_field};
    producer made;
    made.id = in.id<model::producer_id>();
    made.tenant = in.id<model::tenant_id>();
    made.epoch = epoch(in);
    made.last_epoch = epoch(in);
    made.active_at = model::served_time{in.number<std::uint64_t>()};
    in.require(is_valid(made), producer_bytes.value());
    if (const auto sound = in.outcome(); !sound)
        return codec::failure(sound.error());
    return made;
}

} // namespace kwaque::metadata
