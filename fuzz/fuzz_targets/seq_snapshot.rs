// SPDX-License-Identifier: MIT OR Apache-2.0
//! Fuzz the decoders for what a broker stores about producers that number their messages (#834): the
//! snapshot in both of its versions, and the mark on a message. Torn or hostile bytes must never panic.
//! Mirrors the sibling `cursor_snapshot` target.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    use ironbus_core::producer_mark::{split, ProducerMark};
    use ironbus_core::producer_state::SavedProducers;
    use ironbus_core::types::RecordFlags;
    let _ = ironbus_core::producer_seq::decode_seq_snapshot(data);
    let _ = SavedProducers::decode(data);
    let _ = split(RecordFlags::HAS_PRODUCER, data);
    let _ = ProducerMark::decode(data);
});
