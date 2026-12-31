// SPDX-License-Identifier: MIT OR Apache-2.0
//! All files of a node go to another one, whose own ones are damaged, or which lacks entries that are not in the log of the leader any
//! more.
//!
//! The leader offers them, see [`Node::take_offer`](super::super::node::Node::take_offer). A thread of the leader takes the offer to the
//! other node, on a connection of its own, and sends the files in parts. The other node only asks for the next part when it has the last
//! one on its disk. So neither of them needs much memory, and both know whether the other one goes on.
//!
//! If anything goes wrong, the copy ends, and the leader makes a new offer. The other node has nothing then, and says so.

use std::io;
use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Instant;

use ironbus_storage::fs::Filesystem;
use ironbus_storage::replicated::{AllFiles, Applier};
use raft::eraftpb::Message;

use super::super::link::{Link, LinkError, PING_TIME};
use super::super::node::{Answer, FILES_DIR};
use super::super::raft_log::EntryId;
use super::{is_new, lock, Card, DataId, Fit, Input, Line, Shared, RETRY_TIME};
use crate::places::Place;
use crate::server::ACCEPT_POLL;

/// How many bytes a part has, more or less.
const PART_BYTES: usize = 1 << 20;

/// How often the pause after a copy that has failed is doubled at most. So it is up to half a minute.
const MOST_DOUBLED: u32 = 6;

/// Why a copy ends if the files have another version since it has begun.
pub(super) const NOT_WHOLE: &str =
    "its own files are damaged, or it gets all files of another node itself";

/// The node that has the files.
impl<F: Filesystem + Clone + 'static> Shared<F> {
    /// Takes this offer to the other node, and all files after that. The node hears of the end ([`Input::CopyWasSent`]).
    pub(super) fn start_copy(self: &Arc<Self>, offer: Message) {
        let to = offer.to;
        let Some(other) = self.lines.get(&to) else {
            return;
        };
        if other.gets_files.swap(true, Ordering::SeqCst) {
            // This node has led before, and the copy from then goes on. Its end is the answer.
            return;
        }
        let (at, version) = (Arc::clone(self), self.version.load(Ordering::SeqCst));
        let thread = std::thread::Builder::new().name(format!("ib-cluster-copy-{to}"));
        let result = thread.spawn(move || {
            let Some(other) = at.lines.get(&to) else {
                return;
            };
            let is_complete = at.copy_to(other, &offer, version);
            at.copy_has_ended(other, to, is_complete);
        });
        if let Err(error) = result {
            tracing::warn!(node = to, %error, "cannot start a thread for all files of this node");
            self.copy_has_ended(other, to, false);
        }
    }

    pub(super) fn copy_has_ended(&self, other: &Line, to: u64, is_complete: bool) {
        other.gets_files.store(false, Ordering::SeqCst);
        let _ = self.inputs.send(Input::CopyWasSent(to, is_complete));
    }

    /// Returns whether the other node has all files now, in this [`Node::version`](super::super::node::Node::version).
    pub(super) fn copy_to(&self, other: &Line, offer: &Message, version: u64) -> bool {
        let (to, start) = (offer.to, Instant::now());
        let problem = match self.send_copy(other, offer, version) {
            Ok(bytes) => {
                let seconds = start.elapsed().as_secs();
                tracing::info!(
                    node = to,
                    bytes,
                    seconds,
                    "another node has got all files of this one"
                );
                *lock(&other.copy_problem) = None;
                other.failed_copies.store(0, Ordering::SeqCst);
                return true;
            }
            Err(_) if self.is_stopped() => return false,
            Err(error) => error.to_string(),
        };
        if is_new(&problem, &other.copy_problem) {
            tracing::warn!(
                node = to,
                problem,
                "another node has not got all files of this one"
            );
        }
        // Otherwise, the next offer would come at once. And if the disk of the other node is too small, for example, there would be nothing
        // but copies any more.
        let doubled = other.failed_copies.load(Ordering::SeqCst);
        let end = Instant::now() + RETRY_TIME * (1 << doubled.min(MOST_DOUBLED));
        while Instant::now() < end && !self.is_stopped() {
            std::thread::sleep(ACCEPT_POLL);
        }
        false
    }

    /// Returns how many bytes were sent.
    fn send_copy(&self, other: &Line, offer: &Message, version: u64) -> Result<u64, LinkError> {
        let (mut link, greeting, fit) = self.call(offer.to)?;
        if fit != Fit::Together {
            return Err(LinkError::DoesNotFit(
                "it does not belong to the cluster yet".to_owned(),
            ));
        }
        // After the offer, the other node has nothing any more.
        self.check_copy(&greeting.card, version)?;
        link.add(offer)?;
        link.flush()?;
        link.wait_until_ready()?;
        if lock(&other.copy_problem).is_none() {
            tracing::info!(
                node = offer.to,
                "another node gets all files of this one, because its own ones are damaged, or because it lacks changes that are not in the log any more"
            );
        }
        let result = self.send_all_files(&mut link, &greeting.card, version);
        if let Err(error) = &result {
            other.failed_copies.fetch_add(1, Ordering::SeqCst);
            let _ = link.refuse(&error.to_string());
        }
        result
    }

    /// Whether it still makes sense that this node gets the files in this version.
    fn check_copy(&self, to: &Card, version: u64) -> Result<(), LinkError> {
        let why = if self.is_gone(to) {
            "one of them is not a member of the cluster any more"
        } else if self.version.load(Ordering::SeqCst) != version {
            NOT_WHOLE
        } else {
            return Ok(());
        };
        Err(LinkError::DoesNotFit(why.to_owned()))
    }

    fn send_all_files(&self, link: &mut Link, to: &Card, version: u64) -> Result<u64, LinkError> {
        let mut files = AllFiles::new(self.dir.subdir(FILES_DIR)?, PART_BYTES);
        let mut bytes = 0;
        for part in files.by_ref() {
            self.check_copy(to, version)?;
            let part = part?;
            bytes += part.len() as u64;
            link.send_files(&part, false)?;
            link.wait_until_ready()?;
        }
        let marker = files.marker()?;
        let (answer, all_answers) = channel();
        let _ = self.inputs.send(Input::FilesWereRead(answer));
        let Ok((last_version, last_change)) = all_answers.recv() else {
            return Err(LinkError::DoesNotFit("this node stops".to_owned()));
        };
        if last_version != version {
            return Err(LinkError::DoesNotFit(NOT_WHOLE.to_owned()));
        }
        let numbers = [last_change.index, last_change.term];
        let mut last = numbers.map(u64::to_le_bytes).concat();
        last.extend(marker);
        link.send_files(&last, true)?;
        link.wait_until_ready()?;
        Ok(bytes)
    }

    /// The node that gets the files, if it takes this offer of a node with the files `data`. Returns when that is over.
    pub(super) fn take_copy(&self, link: &mut Link, offer: Message, data: DataId) {
        let from = offer.from;
        // The end of the node waits for this.
        let _place = Place::take(&self.takes_files, usize::MAX);
        let (answer, all_answers) = channel();
        let _ = self.inputs.send(Input::Offer(offer, data, answer));
        let why_not = match all_answers.recv() {
            Ok(Answer::Takes) => None,
            Ok(Answer::HasThem) => Some("it has everything that is in them"),
            Ok(Answer::Refuses(why)) => Some(why),
            // The node has ended.
            Err(_) => return,
        };
        if let Some(why) = why_not {
            let _ = link.refuse(why);
            return;
        }
        if lock(&self.copy_problem).is_none() {
            tracing::info!(
                node = from,
                "this node gets all files of another one, because its own ones are damaged, or because it lacks changes that are not in the log there any more"
            );
        }
        let result = self.take_all_files(link);
        let (answer, all_answers) = channel();
        let last_change = result.as_ref().ok().copied();
        let _ = self.inputs.send(Input::EndCopy(last_change, answer));
        if all_answers.recv().is_err() {
            return;
        }
        match result {
            Ok(_) => {
                *lock(&self.copy_problem) = None;
                tracing::info!(node = from, "this node has got all files of another one");
                let _ = link.say_ready();
            }
            Err(error) => {
                let problem = error.to_string();
                let _ = link.refuse(&problem);
                if is_new(&problem, &self.copy_problem) && !self.is_stopped() {
                    tracing::warn!(
                        node = from,
                        problem,
                        "this node has not got all files of another one, and needs a new copy"
                    );
                }
            }
        }
    }

    /// Replaces all files of this node. Returns the last entry whose changes can be in the new ones.
    pub(super) fn take_all_files(&self, link: &mut Link) -> Result<EntryId, LinkError> {
        let mut applier = Applier::new(self.dir.subdir(FILES_DIR)?);
        let mut last_sign = Instant::now();
        applier.remove_all(&mut || {
            if self.is_stopped() {
                return Err(io::Error::other("this node stops"));
            }
            if last_sign.elapsed() >= PING_TIME {
                last_sign = Instant::now();
                link.ping()?;
            }
            Ok(())
        })?;
        loop {
            let files = link.next_files()?;
            if files.is_last {
                let part = files.part();
                let number = |at: usize| Some(u64::from_le_bytes(*part.get(at..)?.first_chunk()?));
                let (Some(index), Some(term)) = (number(0), number(8)) else {
                    let why = "the last part of the files is not complete";
                    return Err(LinkError::DoesNotFit(why.to_owned()));
                };
                applier.end_copy(&part[16..])?;
                return Ok(EntryId { index, term });
            }
            applier.apply(files.part())?;
            applier.take_changed().sync()?;
        }
    }
}
