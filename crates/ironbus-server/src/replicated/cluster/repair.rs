// SPDX-License-Identifier: MIT OR Apache-2.0
//! Each node looks for damage in its files, and gets the good bytes from the others.
//!
//! A disk can lose or change something without a word. The files are the same on all nodes, so another one still has what is gone. But
//! nobody reads most of the files: the broker runs on one node only, and only reads what clients want. So each node has a thread that
//! reads all of its files, from time to time and slowly ([`LogCheck`]). If it finds damage, it asks the other nodes one after the other.
//! The first one whose own bytes are good sends them ([`good_bytes`]), and they take the place of the damaged ones
//! ([`Node::repair`](super::super::node::Node::repair)). Nothing else changes, and whoever uses the files does not notice it.
//!
//! The files of the other node must have all changes that those of this one have. Otherwise, there could be nothing yet where this one has
//! damaged messages, and it would take that for good.
//!
//! A long message gets to a node in several pieces. So the last one may only be half there when a check looks at it. If the leader fails in
//! this moment, it stays like that, until the next leader removes it. That is no damage, so a check waits before it asks anybody
//! ([`Shared::certain_damage`]).
//!
//! If no node can help now, this one tries it again later.
//!
//! The broker reads all files when it starts, and what clients want after that. If it finds damage, it ends, and there is no time to lose:
//! perhaps no other node has all files that a broker needs, and this one could only start with what there is. So the check does not rest
//! then, and tells the node how it has ended ([`Node::files_were_checked`](super::super::node::Node::files_were_checked)).

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ironbus_core::clock::Clock;
use ironbus_storage::check::{good_bytes, Damage, Extent, LogCheck, Step};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::naming::segment_file_name;
use ironbus_storage::offline::find_logs;
use ironbus_storage::replicated::dir_at;
use ironbus_storage::segment::StorageError;

use super::super::link::{Link, LinkError, Needs};
use super::super::node::{Checked, Files, FILES_DIR};
use super::{is_new, lock, Fit, Input, Repair, Shared, FULL_TIME};

/// How many bytes a check reads before it rests.
const WORK_BYTES: u64 = 1 << 20;

/// How much longer it rests than it has worked. So the disk has seven eighths of its time for others.
const REST: u32 = 7;

/// A check does not rest longer than for so much work, even if that has taken longer.
const MOST_WORK: Duration = Duration::from_secs(1);

/// How often a node asks for good bytes for the same segment, if it still finds something there after that.
const MOST_TRIES: u32 = 3;

/// For how many ticks a node waits for changes that the one that asks it for good bytes already has. After the same time, the last message
/// of a log should be there completely.
const WAIT_TICKS: u32 = 50;

/// For how many ticks a node with damaged files tries to get good bytes. Another node may only be gone for a moment, or start again. If this
/// one leads, nobody serves the clients meanwhile.
const REPAIR_TICKS: u32 = 100;

/// What the checks of the files of this node have found since its start.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Checks {
    /// When the last complete one has ended, in seconds since 1970.
    pub ended: Option<u64>,
    /// How many damaged places have got the good bytes of another node.
    pub repaired: u64,
    /// How many files are still damaged, because no other node has good bytes for them.
    pub damaged: u64,
}

/// A segment, by the directory of its log and its id.
type Segment = (String, u64);

/// A segment that is damaged, and that nobody could repair yet.
#[derive(Default)]
struct Left {
    /// How often somebody has tried it.
    tries: u32,
    /// Whether nobody knows which bytes are wrong. Then only a complete check can find out whether it is good again.
    is_unclear: bool,
    /// Whether this is certainly damage. Otherwise, it can also be half of a message that the last leader has left behind.
    is_certain: bool,
}

fn path_of(log: &str, segment_id: u64) -> String {
    let name = segment_file_name(segment_id);
    if log.is_empty() {
        name
    } else {
        format!("{log}/{name}")
    }
}

fn not_now<T>(why: &str) -> Result<T, LinkError> {
    Err(LinkError::DoesNotFit(why.to_owned()))
}

/// The node that looks for damage.
impl<F: Filesystem + Clone + 'static> Shared<F> {
    /// Checks all files, and does it again and again until this node stops.
    pub(super) fn keep_files_good(self: &Arc<Self>, clock: &impl Clock) {
        let day = self.settings.check_time;
        let (minute, hour) = (day / (24 * 60), day / 24);
        let mut left = BTreeMap::new();
        let mut version = None;
        let (mut next_check, mut next_try, mut pause) = (Instant::now(), Instant::now(), minute);
        let mut next_copy = Instant::now();
        // The broker can find something in the moment before a check repairs it. So what a check has done that did not end counts, too.
        let mut told = 0;
        let (mut has_read_all, mut gives_up_at) = (false, Instant::now());
        let last_problem = Mutex::default();
        while !self.is_stopped() {
            std::thread::sleep(self.settings.tick);
            let Some(files) = self.good_files() else {
                continue;
            };
            if version.replace(files.version) != Some(files.version) {
                left.clear();
                lock(&self.checks).damaged = 0;
                next_check = Instant::now();
            }
            let is_complete = Instant::now() >= next_check;
            let step = self.step(files);
            let result = if is_complete {
                self.check_all(files.version, &step, &mut left)
            } else if !left.is_empty() && Instant::now() >= next_try {
                self.try_again(files.version, &step, &mut left)
            } else {
                continue;
            };
            if self.is_other(files.version) {
                continue;
            }
            let now = Instant::now();
            if is_complete {
                gives_up_at = now + self.settings.tick * REPAIR_TICKS;
            }
            has_read_all = result.is_ok() && (is_complete || has_read_all);
            let damaged = left.values().filter(|it| it.is_certain).count() as u64;
            lock(&self.checks).damaged = damaged;
            let needs_all = left.values().any(|it| it.is_unclear);
            let is_hopeful = files.is_in_repair && now < gives_up_at;
            let is_waiting = is_hopeful && !left.is_empty() && !needs_all;
            if !is_waiting {
                let repaired = lock(&self.checks).repaired;
                let has_repaired = std::mem::replace(&mut told, repaired) < repaired;
                // If the files of the other node are not better, it does not help to get them again and again.
                let is_leader = self.leader.load(Ordering::SeqCst) == self.settings.node;
                let checked = if needs_all && !is_leader && now >= next_copy {
                    next_copy = now + day;
                    Checked::NeedsAll
                } else if has_read_all && has_repaired && damaged == 0 {
                    Checked::Repaired
                } else {
                    Checked::Other
                };
                let _ = self.inputs.send(Input::WereChecked(files.version, checked));
            }
            match result {
                Ok(()) if is_complete => {
                    lock(&self.checks).ended = Some(clock.now_unix_millis() / 1000);
                    *lock(&last_problem) = None;
                    (next_check, pause) = (now + day, minute);
                }
                Ok(()) => pause = hour.min(pause * 2),
                Err(error) => {
                    let problem = error.to_string();
                    if is_new(&problem, &last_problem) {
                        tracing::warn!(problem, "cannot check the files of this node for damage");
                    }
                    (next_check, pause) = (next_check.max(now + hour), hour);
                }
            }
            next_try = now
                + if is_waiting {
                    self.settings.tick
                } else {
                    pause
                };
        }
    }

    /// The files of this node, if somebody can look for damage in them.
    pub(super) fn good_files(&self) -> Option<Files> {
        let files = lock(&self.figures).files;
        files.filter(|files| !self.is_other(files.version))
    }

    /// Whether the files do not have this version any more, or this node stops.
    fn is_other(&self, version: u64) -> bool {
        self.is_stopped() || self.version.load(Ordering::SeqCst) != version
    }

    /// Lets a check of these `files` take its time, unless they need a repair. The check ends when there are other ones.
    pub(super) fn step(self: &Arc<Self>, files: Files) -> Step {
        let at = Arc::clone(self);
        let work = Mutex::new((Instant::now(), 0));
        let (version, rest) = (files.version, if files.is_in_repair { 0 } else { REST });
        Arc::new(move |bytes| {
            let (since, done) = &mut *lock(&work);
            *done += bytes;
            if *done < WORK_BYTES {
                return at.rest(version, Duration::ZERO);
            }
            at.rest(version, since.elapsed().min(MOST_WORK) * rest)?;
            (*since, *done) = (Instant::now(), 0);
            Ok(())
        })
    }

    /// Waits for this long, but only as long as the files have this version.
    fn rest(&self, version: u64, time: Duration) -> io::Result<()> {
        let start = Instant::now();
        loop {
            if self.is_other(version) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let left = time.saturating_sub(start.elapsed());
            if left.is_zero() {
                return Ok(());
            }
            std::thread::sleep(left.min(self.settings.tick));
        }
    }

    /// Looks at all files once, and repairs what it can. The rest is in `left` after that.
    fn check_all(
        &self,
        version: u64,
        step: &Step,
        left: &mut BTreeMap<Segment, Left>,
    ) -> Result<(), StorageError> {
        let mut found = BTreeSet::new();
        let mut result = Ok(());
        for (path, dir) in find_logs(self.dir.subdir(FILES_DIR)?)? {
            let log = LogCheck::new(dir, Arc::clone(step));
            let checked = log.and_then(|log| self.check_log(version, &path, log, left, &mut found));
            if self.is_other(version) {
                return checked;
            }
            // The other logs may be fine.
            result = result.and(checked);
        }
        result?;
        left.retain(|segment, _| found.contains(segment));
        Ok(())
    }

    /// Looks at all files of one log, and repairs what it can. All segments with damage are in `found` after that.
    fn check_log(
        &self,
        version: u64,
        path: &str,
        mut log: LogCheck<F>,
        left: &mut BTreeMap<Segment, Left>,
        found: &mut BTreeSet<Segment>,
    ) -> Result<(), StorageError> {
        loop {
            let damage = log.next_damage()?;
            let Some(segment_id) = damage.first().map(|it| it.segment_id) else {
                return Ok(());
            };
            let segment = (path.to_owned(), segment_id);
            let is_good = self.repair_segment(version, &segment, &mut log, damage, left)?;
            // It has to fit to the one before it, too.
            if found.insert(segment) && is_good {
                log.again();
            }
        }
    }

    /// Looks once more at the segments that nobody could repair yet.
    fn try_again(
        &self,
        version: u64,
        step: &Step,
        left: &mut BTreeMap<Segment, Left>,
    ) -> Result<(), StorageError> {
        let root = self.dir.subdir(FILES_DIR)?;
        let segments = left.iter().filter(|(_, it)| !it.is_unclear);
        let segments: Vec<Segment> = segments.map(|(segment, _)| segment.clone()).collect();
        for segment in segments {
            let Some(dir) = dir_at(&root, &segment.0)? else {
                left.remove(&segment);
                continue;
            };
            let mut log = LogCheck::new(dir, Arc::clone(step))?;
            let damage = log.damage_in(segment.1)?;
            self.repair_segment(version, &segment, &mut log, damage, left)?;
        }
        Ok(())
    }

    /// Gets good bytes for the `damage` in a segment, if there is any. Returns whether it is good now. If not, it is in `left`.
    fn repair_segment(
        &self,
        version: u64,
        segment: &Segment,
        log: &mut LogCheck<F>,
        mut damage: Vec<Damage>,
        left: &mut BTreeMap<Segment, Left>,
    ) -> Result<bool, StorageError> {
        let mut problem = "it is still damaged with the bytes of other nodes".to_owned();
        let mut tries = 0;
        loop {
            damage = self.certain_damage(version, log, damage)?;
            if damage.is_empty() {
                left.remove(segment);
                return Ok(true);
            }
            if tries == MOST_TRIES {
                break;
            }
            tries += 1;
            let mut has_problem = false;
            damage.retain(|it| match self.repair(version, &segment.0, it) {
                Ok(()) => false,
                Err(why) => {
                    (problem, has_problem) = (why, true);
                    true
                }
            });
            if has_problem {
                break;
            }
            damage = log.damage_in(segment.1)?;
        }
        let file = path_of(&segment.0, segment.1);
        let what: Vec<&str> = damage.iter().map(|it| it.what.as_str()).collect();
        let what = what.join(", ");
        let it = left.entry(segment.clone()).or_default();
        let was_certain = it.is_certain;
        // Only a leader can complete or remove the message that the last one has left behind.
        it.tries += u32::from(self.leader.load(Ordering::SeqCst) != 0);
        it.is_unclear = damage.iter().any(|it| it.extent.is_none());
        it.is_certain = it.tries > 1 || !damage.iter().all(Damage::can_be_unfinished);
        if !it.is_certain {
            tracing::info!(
                file,
                what,
                problem,
                "a file of this node may be damaged, so this node looks at it again soon"
            );
        } else if !was_certain {
            tracing::error!(
                file,
                what,
                problem,
                "a file of this node is damaged, and no other node has good bytes for it now"
            );
        }
        Ok(false)
    }

    /// What is certainly damaged of all this in one segment. The rest can be a message that is only half there yet, so this waits for it.
    fn certain_damage(
        &self,
        version: u64,
        log: &mut LogCheck<F>,
        damage: Vec<Damage>,
    ) -> Result<Vec<Damage>, StorageError> {
        let Some(last) = damage.iter().find(|it| it.can_be_unfinished()) else {
            return Ok(damage);
        };
        self.rest(version, self.settings.tick * WAIT_TICKS)?;
        let mut now = log.damage_in(last.segment_id)?;
        now.retain(|it| !it.can_be_unfinished() || it == last);
        Ok(now)
    }

    /// Gets good bytes for this damage from the first node that has them. Otherwise, returns why nobody has helped.
    fn repair(&self, version: u64, log: &str, damage: &Damage) -> Result<(), String> {
        let Some(extent) = damage.extent else {
            return Err("nobody can say which bytes are wrong".to_owned());
        };
        let leader = self.leader.load(Ordering::SeqCst);
        let mut others = self.others();
        // It has the latest changes.
        others.sort_by_key(|(node, _)| *node != leader);
        let mut problems = Vec::new();
        for (node, line) in others {
            // To call one that is gone can take seconds, and there can be much damage.
            let is_there = line.is_some_and(|line| lock(&line.queue).is_some());
            let result = if is_there {
                self.repair_with(node, version, log, damage, extent)
            } else {
                not_now("there is no connection to it")
            };
            match result {
                Ok(true) => {
                    lock(&self.checks).repaired += 1;
                    tracing::warn!(
                        file = path_of(log, damage.segment_id),
                        what = damage.what,
                        node,
                        "damaged bytes in a file of this node were replaced by the good ones of another node"
                    );
                    return Ok(());
                }
                Ok(false) => return Ok(()),
                Err(error) => problems.push(format!("node {node}: {error}")),
            }
        }
        if problems.is_empty() {
            return Err("there is no other node".to_owned());
        }
        Err(problems.join("; "))
    }

    /// Gets good bytes for this damage from another node, and puts them into the file. Returns `false` if there is something else in this
    /// place by now.
    fn repair_with(
        &self,
        node: u64,
        version: u64,
        log: &str,
        damage: &Damage,
        extent: Extent,
    ) -> Result<bool, LinkError> {
        const STOPS: &str = "this node stops";
        // The damage was there before this.
        let (answer, all_answers) = channel();
        let _ = self.inputs.send(Input::FilesWereRead(answer));
        let Ok((_, last_change)) = all_answers.recv() else {
            return not_now(STOPS);
        };
        let (mut link, _, fit) = self.call(node)?;
        if fit != Fit::Together {
            return not_now("it does not belong to the cluster yet");
        }
        link.ask_for(&Needs {
            log: log.to_owned(),
            segment_id: damage.segment_id,
            extent,
            last_change: last_change.index,
        })?;
        let header = link.next_files()?;
        if header.is_last || !damage.is_same_segment(header.part()) {
            return not_now("it has another segment there");
        }
        for index in 0.. {
            let good = link.next_files()?;
            if good.is_last {
                break;
            }
            let Some(part) = damage.part(index) else {
                return not_now("it has sent too much");
            };
            let (answer, all_answers) = channel();
            let _ = self.inputs.send(Input::Repair(Repair {
                version,
                path: path_of(log, damage.segment_id),
                part,
                good: good.part().to_vec(),
                answer,
            }));
            let Ok(is_done) = all_answers.recv() else {
                return not_now(STOPS);
            };
            if !is_done? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The node that has the good bytes.
impl<F: Filesystem + Clone + 'static> Shared<F> {
    /// Gives another node the bytes that it needs.
    pub(super) fn give_bytes(self: &Arc<Self>, link: Link, needs: &Needs) {
        // The other node hears from time to time that this one is there, also while this reads the segment.
        let link = Arc::new(Mutex::new(link));
        if let Err(error) = self.try_to_give(&link, needs) {
            tracing::debug!(%error, "cannot give another node the bytes that it needs");
            let _ = lock(&link).refuse(&error.to_string());
        }
    }

    fn try_to_give(
        self: &Arc<Self>,
        link: &Arc<Mutex<Link>>,
        needs: &Needs,
    ) -> Result<(), LinkError> {
        let Files { version, .. } = self.wait_for_change(needs.last_change, link)?;
        let root = self.dir.subdir(FILES_DIR)?;
        let Some(dir) = dir_at(&root, &needs.log)? else {
            return not_now("it does not have this log");
        };
        let step: Step = {
            let (at, link) = (Arc::clone(self), Arc::clone(link));
            Arc::new(move |_| {
                if at.is_other(version) {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                lock(&link).show_life()
            })
        };
        let good = good_bytes(&dir, needs.segment_id, needs.extent, step);
        let good = match good.map_err(io::Error::other)? {
            Ok(good) => good,
            Err(why) => return not_now(why),
        };
        let link = &mut *lock(link);
        let mut send = |bytes: &[u8], is_last: bool| {
            link.wait_until_ready()?;
            // If the files are still the same, they were good when this has read the bytes.
            if self.is_other(version) {
                return not_now("its own files are others now");
            }
            Ok(link.send_files(bytes, is_last)?)
        };
        send(&good.header()?, false)?;
        for index in 0.. {
            let Some(bytes) = good.part(index)? else {
                break;
            };
            send(&bytes, false)?;
        }
        send(&[], true)
    }

    /// Waits until the files of this node have the changes of all entries up to this one.
    fn wait_for_change(&self, last: u64, link: &Mutex<Link>) -> Result<Files, LinkError> {
        let end = Instant::now() + self.settings.tick * WAIT_TICKS;
        loop {
            if let Some(files) = self.good_files().filter(|files| files.applied >= last) {
                return Ok(files);
            }
            if self.is_stopped() || Instant::now() > end {
                return not_now("it does not have all changes itself yet");
            }
            lock(link).show_life()?;
            std::thread::sleep(FULL_TIME);
        }
    }
}
