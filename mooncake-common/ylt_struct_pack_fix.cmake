# Fixes yalantinglibs' struct_pack at configure time (FindYLT.cmake), in
# `YLT_SOURCE_DIR`; once fixed, nothing to do.
#
# struct_pack writes the hash head of serialize(t, args...) from the first
# argument's type alone (packer::calculate_hash_head checks
# check_has_metainfo<conf, T>), while the buffer is sized for all of them. With
# NDEBUG (no type literal), when a struct_pack::compatible member is in a later
# argument only, no metainfo is written, so neither is the size of the
# compatible part: a reader takes the members for absent. coro_rpc packs a
# call's arguments so: BatchPutEnd(client_id, metas, ...) lost each ObjectMeta's
# replica_outcome in release builds, unless a container of the call had 256 or
# more items (metainfo written for its size type). Readers handle both forms, so
# masters and clients without the fix read what a fixed one writes.

set(_ylt_packer "${YLT_SOURCE_DIR}/include/ylt/struct_pack/packer.hpp")
file(READ "${_ylt_packer}" _ylt_text)
set(_ylt_bug "if constexpr (check_has_metainfo<conf, T>()) {")
set(_ylt_fix
    "if constexpr (check_has_metainfo<conf, get_args_type<T, Args...>>()) {")
string(FIND "${_ylt_text}" "${_ylt_fix}" _ylt_fixed)
if(_ylt_fixed EQUAL -1)
  string(FIND "${_ylt_text}" "${_ylt_bug}" _ylt_at)
  if(_ylt_at EQUAL -1)
    message(
      FATAL_ERROR
        "yalantinglibs: ${_ylt_packer} changed; check whether struct_pack "
        "still writes the hash head from the first argument only "
        "(mooncake-common/ylt_struct_pack_fix.cmake)")
  endif()
  string(REPLACE "${_ylt_bug}" "${_ylt_fix}" _ylt_text "${_ylt_text}")
  file(WRITE "${_ylt_packer}" "${_ylt_text}")
  message(STATUS "yalantinglibs: struct_pack hash head fixed for compatible "
                 "members past the first argument")
endif()
