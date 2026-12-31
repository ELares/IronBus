// SPDX-License-Identifier: MIT OR Apache-2.0
//! Files that several nodes have, which stay the same on all of them.
//!
//! The broker of a cluster runs on one node, on a [`ReplicatedFs`]. Whatever it changes there, does not happen at once. The changes
//! are collected in an entry, in their order, and the nodes agree on that. Then each of them makes the same changes in its own
//! files ([`Applier`]), the node with the broker as well. A sync of the broker returns when all changes before it were made. The
//! broker does not notice any of that: what it reads always has all of its own changes.
//!
//! So the files of each node are those of the broker at some moment, a little earlier. For a broker that starts on them, that is
//! as if the power had failed at this moment, only simpler: no change is missing that is older than one that is there.
//!
//! How the nodes agree is not decided here. Whoever does it takes the entries from the broker's node, and gives them to the
//! [`Applier`] of each node in the same order.
//!
//! A node that lacks too many of them can get [`AllFiles`] of another one instead.
//!
//! The files of a node that does not run can lack some changes that are in its log. An [`Overlay`] has room for them, for somebody who
//! only wants to look.

mod all_files;
mod applier;
mod entry;
mod files;
mod overlay;

pub use all_files::{bytes_of_all_files, AllFiles};
pub use applier::{dir_at, Applier, Changed};
pub use entry::check_entry;
pub use files::{ReplicatedFile, ReplicatedFs};
pub use overlay::{Overlay, OverlayFile};
