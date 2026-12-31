// SPDX-License-Identifier: MIT OR Apache-2.0
//! Fuzz the decoders of the protocol that have no target of their own. Most of them read what the broker gets from a client, the
//! others what a client gets from the broker. Whatever the bytes are, they must never panic or read out of bounds, but only
//! return an error or a valid view. All of them are small, so each input goes to all of them.
#![no_main]

use ironbus_proto::{err, message};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = message::decode_sub(data);
    let _ = message::decode_cumulative_ack(data);
    let _ = message::decode_fetch(data);
    let _ = message::decode_stream_fetch(data);
    let _ = message::decode_stream_commit(data);
    let _ = message::decode_stream_declare(data);
    let _ = message::decode_stream_info(data);
    let _ = message::decode_txn_resolve(data);
    let _ = message::decode_txn_check_result(data);
    let _ = message::decode_txn_listen(data);
    let _ = message::decode_pause_group(data);
    let _ = message::decode_remove_node(data);

    let _ = err::decode_err_body(data);
    let _ = message::decode_pub_ack(data);
    let _ = message::decode_truncated(data);
    let _ = message::decode_produce_confirm(data);
    let _ = message::decode_not_leader(data);
    let _ = message::decode_flow_end(data);
    let _ = message::decode_stream_info_response(data);
});
