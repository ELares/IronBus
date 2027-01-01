// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which nodes belong to a cluster.
//!
//! A node must not forget what it has promised to the others. If its files are gone, it has forgotten it, and messages that were
//! confirmed could get lost. So the number of a node is not enough to be a member. Each data directory gets an id at its first start,
//! and a cluster has a list of the ids that belong to it ([`Members`]).
//!
//! The node with the lowest number makes the first list. It waits until it has heard from all others that they are new, and the others
//! get the list from whoever has it. A node joins only one cluster in its life.
//!
//! One of the nodes can have files from before, for example those of a broker without a cluster ([`Wish::Share`]). Then this one makes
//! the list. At first, only it counts for a majority, and the others get its files.
//!
//! If a node has lost its files for good, it comes back with a new directory, and asks for the place of the one before
//! ([`Wish::Join`]). The others agree on that with an entry in the log of Raft, and then have a new list. From this entry on, nobody
//! counts on what the one before has promised, and nobody listens to it any more. The new one does not count for a majority until it
//! has everything. One more node becomes a member in the same way. The settings of all others have to say where it is before that, so
//! they can have more nodes than the list.

use std::collections::BTreeMap;
use std::fmt;

use ironbus_storage::checkpoint::{RecoveredCheckpoint, SlotCheckpoint};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::layout::{mark_node_of_a_cluster, owner, Owner};
use ironbus_storage::segment::StorageError;

/// The file with all this, in the data directory of a node.
pub(super) const FILE: &str = "node.ckpt";

/// How many nodes a cluster can have. More of them would only make it slower.
pub const MOST_NODES: usize = 31;

/// The version of the file and of a [`Card`].
const VERSION: u8 = 2;
const NUMBER_BYTES: usize = 8;
const ID_BYTES: usize = 16;
/// The id of the cluster, the number of the entry, how many nodes there are, and those.
const MEMBERS_BYTES: usize =
    ID_BYTES + NUMBER_BYTES + 1 + MOST_NODES * (NUMBER_BYTES + ID_BYTES + 1);
/// The version, the number, the id, what the node wants, and the two lists.
const CARD_BYTES: usize =
    1 + NUMBER_BYTES + ID_BYTES + 1 + MEMBERS_BYTES + 1 + MOST_NODES * NUMBER_BYTES;

/// The id of a data directory. It is made at random.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct DataId([u8; ID_BYTES]);

impl DataId {
    /// The bytes that [`DataId::from_bytes`] reads.
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        self.0.to_vec()
    }

    /// Reads an id. Returns `None` if this is none.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<DataId> {
        bytes.try_into().ok().map(DataId)
    }
}

impl fmt::Debug for DataId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// A member of a cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Member {
    /// The id of its data directory.
    pub data: DataId,
    /// Whether it counts for a majority. One that has to get all files does not, until it has everything.
    pub counts: bool,
}

/// The members of a cluster. All nodes agree on each change of this list, as they do on everything else.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Members {
    /// The id of the cluster: that of the data directory of the node that has made the first list.
    pub cluster: DataId,
    /// The index of the entry that has made this list out of the one before. It is 0 for the first one. If the lists of two nodes differ,
    /// the one with the higher number counts.
    pub since: u64,
    /// The nodes. There are none if this is no cluster yet.
    pub nodes: BTreeMap<u64, Member>,
}

impl Members {
    /// The bytes that [`Members::from_bytes`] reads.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = self.cluster.0.to_vec();
        bytes.extend_from_slice(&self.since.to_le_bytes());
        // There are at most `MOST_NODES`.
        bytes.push(u8::try_from(self.nodes.len()).unwrap_or(u8::MAX));
        for (node, member) in &self.nodes {
            bytes.extend_from_slice(&node.to_le_bytes());
            bytes.extend_from_slice(&member.data.0);
            bytes.push(u8::from(member.counts));
        }
        bytes
    }

    /// Reads a list. Returns `None` if this is none.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Members> {
        let mut rest = Rest(bytes);
        let members = rest.members()?;
        rest.0.is_empty().then_some(members)
    }

    /// Whether `node` is a member with these files.
    #[must_use]
    pub fn has(&self, node: u64, data: DataId) -> bool {
        self.nodes
            .get(&node)
            .is_some_and(|member| member.data == data)
    }

    /// Whether this can be the first list of a cluster that begins with the files of `node`. Then only that one counts, and nobody has
    /// agreed on anything yet. An empty list can become such a one.
    pub(super) fn begin_with_files_of(&self, node: u64) -> bool {
        let mut nodes = self.nodes.iter();
        self.since == 0 && nodes.all(|(other, member)| member.counts == (*other == node))
    }

    /// The numbers of all nodes, for somebody who reads them.
    pub(super) fn numbers(&self) -> String {
        list(&self.nodes.keys().copied().collect::<Vec<_>>())
    }
}

/// What a node wants as long as it does not belong to a cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wish {
    /// To begin a cluster with the others, which are new, too.
    Begin = 0,
    /// To get a place in a cluster that is there already. Its settings say so.
    Join = 1,
    /// To begin a cluster with the others, and all of them get its files. See [`super::restore`].
    Share = 2,
}

/// What a node says about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Card {
    /// Its number.
    pub node: u64,
    /// The id of its data directory.
    pub data: DataId,
    /// What it wants if it does not belong to a cluster yet.
    pub wish: Wish,
    /// The members of its cluster. There are none if it does not belong to one yet.
    pub members: Members,
    /// The nodes in its settings. It knows where they are. The members decide who belongs to the cluster, and not this.
    pub settings: Vec<u64>,
}

/// What two nodes have in common.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fit {
    /// Both belong to the same cluster.
    Together,
    /// The cluster of the other one is waiting for this node.
    CanJoin,
    /// The other one can join the cluster of this node.
    IsJoining,
    /// One of them is new, and wants to be a member of the cluster of the other one. The cluster has to agree on that first.
    WantsPlace,
    /// There is no cluster yet.
    BothNew,
}

impl Card {
    /// The bytes that [`Card::from_bytes`] reads.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = vec![VERSION];
        bytes.extend_from_slice(&self.node.to_le_bytes());
        bytes.extend_from_slice(&self.data.0);
        bytes.push(self.wish as u8);
        bytes.extend(self.members.to_bytes());
        // There are at most `MOST_NODES`.
        bytes.push(u8::try_from(self.settings.len()).unwrap_or(u8::MAX));
        for node in &self.settings {
            bytes.extend_from_slice(&node.to_le_bytes());
        }
        bytes
    }

    /// Reads a card. Returns `None` if this is none, or one of another version.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Option<Card> {
        let mut rest = Rest(bytes);
        if rest.take::<1>()? != [VERSION] {
            return None;
        }
        let node = rest.number()?;
        let data = DataId(rest.take()?);
        let wish = match rest.take()? {
            [0] => Wish::Begin,
            [1] => Wish::Join,
            [2] => Wish::Share,
            _ => return None,
        };
        let members = rest.members()?;
        let count = rest.take::<1>()?[0];
        let settings = (0..count)
            .map(|_| rest.number())
            .collect::<Option<Vec<_>>>()?;
        let is_all = rest.0.is_empty() && settings.len() <= MOST_NODES;
        is_all.then_some(Card {
            node,
            data,
            wish,
            members,
            settings,
        })
    }

    /// Whether this node does not belong to a cluster yet.
    #[must_use]
    pub fn is_new(&self) -> bool {
        self.members.nodes.is_empty()
    }

    /// Whether these two nodes can work together, and how. If not, the text says why. Both of them come to the same result.
    ///
    /// # Errors
    /// A text for the operator.
    pub fn fit(&self, other: &Card) -> Result<Fit, String> {
        match (self.is_new(), other.is_new()) {
            (true, true) if self.settings != other.settings => Err(format!(
                "their settings do not fit: node {} has the nodes {}, and node {} has {}",
                self.node,
                list(&self.settings),
                other.node,
                list(&other.settings),
            )),
            (true, true) if [self.wish, other.wish] == [Wish::Share; 2] => Err(format!(
                "nodes {} and {} both have files with which a cluster can begin, but it can only begin with those of one node",
                self.node, other.node
            )),
            (true, true) => Ok(Fit::BothNew),
            (true, false) if other.has_place_for(self)? => Ok(Fit::CanJoin),
            (false, true) if self.has_place_for(other)? => Ok(Fit::IsJoining),
            (true, false) | (false, true) => Ok(Fit::WantsPlace),
            (false, false) => {
                let (ours, theirs) = (&self.members, &other.members);
                if ours.cluster != theirs.cluster {
                    return Err("they belong to different clusters".to_owned());
                }
                // The other list is only older. Whoever has it gets the newer one from the other node.
                let newest = if theirs.since > ours.since {
                    theirs
                } else {
                    ours
                };
                let is_member = |card: &&Card| newest.has(card.node, card.data);
                match [self, other].into_iter().find(|card| !is_member(card)) {
                    None => Ok(Fit::Together),
                    Some(Card { node, .. }) if newest.nodes.contains_key(node) => Err(format!(
                        "another node has taken the place of node {node} in the cluster"
                    )),
                    Some(Card { node, .. }) => Err(format!(
                        "node {node} was removed from the cluster. If it is to come back, it needs an empty data directory and \
                         --cluster-join"
                    )),
                }
            }
        }
    }

    /// Whether the cluster of this node has a place for `other`, which does not belong to one yet. If it only wants one, this is `false`.
    fn has_place_for(&self, other: &Card) -> Result<bool, String> {
        let (node, numbers) = (other.node, self.members.numbers());
        let is_member = self.members.nodes.contains_key(&node);
        let has_place = self.members.has(node, other.data);
        if !has_place && other.wish == Wish::Share {
            return Err(format!(
                "node {node} has files with which a new cluster can begin, but node {} belongs to one already, and would need an \
                 empty data directory for that",
                self.node
            ));
        }
        if !has_place && other.wish == Wish::Begin && is_member {
            return Err(format!(
                "node {node} does not have the files with which it became a member of the cluster. Without them, it does not know \
                 what it has promised to the other nodes. If they are lost for good, start it with --cluster-join"
            ));
        }
        if !has_place && other.wish == Wish::Begin {
            return Err(format!(
                "the cluster has the nodes {numbers}, and not {node}. If it is to be one more of them, start it with --cluster-join"
            ));
        }
        if !self.settings.contains(&node) {
            return Err(format!(
                "the settings of node {} do not say where node {node} is, only the nodes {}",
                self.node,
                list(&self.settings)
            ));
        }
        let mut nodes = self.members.nodes.keys();
        if !nodes.all(|node| other.settings.contains(node)) {
            return Err(format!(
                "the cluster has the nodes {numbers}, but the settings of node {node} say {}",
                list(&other.settings)
            ));
        }
        Ok(has_place)
    }
}

/// Numbers for a text: `1, 2, 3`.
#[must_use]
pub fn list(numbers: &[u64]) -> String {
    let numbers: Vec<String> = numbers.iter().map(u64::to_string).collect();
    numbers.join(", ")
}

/// Bytes that are being read from the front.
struct Rest<'a>(&'a [u8]);

impl Rest<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (first, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*first)
    }

    fn number(&mut self) -> Option<u64> {
        self.take().map(u64::from_le_bytes)
    }

    fn is_true(&mut self) -> Option<bool> {
        match self.take()? {
            [0] => Some(false),
            [1] => Some(true),
            _ => None,
        }
    }

    fn members(&mut self) -> Option<Members> {
        let mut members = Members {
            cluster: DataId(self.take()?),
            since: self.number()?,
            nodes: BTreeMap::new(),
        };
        let count = usize::from(self.take::<1>()?[0]);
        for _ in 0..count {
            let node = self.number()?;
            let member = Member {
                data: DataId(self.take()?),
                counts: self.is_true()?,
            };
            members.nodes.insert(node, member);
        }
        let is_right = members.nodes.len() == count && count <= MOST_NODES;
        is_right.then_some(members)
    }
}

/// Why a node cannot start with its data directory.
#[derive(Debug)]
pub enum IdentityError {
    /// The file cannot be read or written.
    Storage(StorageError),
    /// The system has no random numbers.
    Random(String),
    /// The directory does not fit, for the reason in the text.
    DoesNotFit(String),
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IdentityError::Storage(error) => write!(f, "cannot use the file {FILE}: {error}"),
            IdentityError::Random(error) => write!(f, "cannot make a new id: {error}"),
            IdentityError::DoesNotFit(text) => f.write_str(text),
        }
    }
}

impl std::error::Error for IdentityError {}

impl From<StorageError> for IdentityError {
    fn from(error: StorageError) -> IdentityError {
        IdentityError::Storage(error)
    }
}

/// What the node with the data directory `dir` says about itself. `None` if that cannot be read. Nothing changes.
pub(super) fn read_card<F: Filesystem>(dir: &F) -> Option<Card> {
    let (_, found) = SlotCheckpoint::<_, CARD_BYTES>::open(dir.open(FILE).ok()?).ok()?;
    match found {
        RecoveredCheckpoint::Valid(bytes) => Card::from_bytes(&bytes),
        RecoveredCheckpoint::Empty | RecoveredCheckpoint::Damaged => None,
    }
}

/// Who a node is, stored in its data directory.
pub struct Identity<F: Filesystem> {
    file: SlotCheckpoint<F::File, CARD_BYTES>,
    card: Card,
}

impl<F: Filesystem> Identity<F> {
    /// Makes `dir` the data directory of the node `node`, which begins a cluster with the files that are there. All of them have to be
    /// safe already, because nothing looks incomplete after this. See [`super::restore`].
    pub(super) fn prepare(dir: &F, node: u64) -> Result<(), IdentityError> {
        let file = dir.create_new(FILE).map_err(StorageError::Io)?;
        let (file, _) = SlotCheckpoint::open(file)?;
        Self::create(dir, file, node, Wish::Share, Vec::new()).map(|_| ())
    }

    /// Makes a new id for the directory `dir`, and stores it in this `file`.
    fn create(
        dir: &F,
        file: SlotCheckpoint<F::File, CARD_BYTES>,
        node: u64,
        wish: Wish,
        settings: Vec<u64>,
    ) -> Result<Identity<F>, IdentityError> {
        let mut id = [0; ID_BYTES];
        let random = getrandom::getrandom(&mut id);
        random.map_err(|error| IdentityError::Random(error.to_string()))?;
        let card = Card {
            node,
            data: DataId(id),
            wish,
            members: Members::default(),
            settings,
        };
        let mut this = Identity { file, card };
        this.store()?;
        dir.sync_dir().map_err(StorageError::Io)?;
        Ok(this)
    }

    /// Reads who the node with the data directory `dir` is. If the directory is new, it gets an id. The settings say that it is
    /// `node`, and that these `settings` are the numbers of all nodes, this one included, in ascending order. If it `joins`, a new
    /// directory is for a cluster that is there already.
    ///
    /// # Errors
    /// If the directory belongs to a broker without a cluster, or to another node or cluster, or if the file is damaged.
    pub fn open(
        dir: &F,
        node: u64,
        settings: Vec<u64>,
        joins: bool,
    ) -> Result<Identity<F>, IdentityError> {
        match owner(dir)? {
            Owner::Node => {}
            Owner::Nobody => mark_node_of_a_cluster(dir)?,
            Owner::Broker => {
                let text = "it has the messages of a broker without a cluster, and a node needs a directory of its own";
                return Err(IdentityError::DoesNotFit(text.to_owned()));
            }
        }
        let is_there = dir.exists(FILE).map_err(StorageError::Io)?;
        let has_files = [super::node::RAFT_DIR, super::node::FILES_DIR]
            .iter()
            .any(|name| dir.subdir_exists(name).unwrap_or(true));
        if !is_there && has_files {
            let text = format!(
                "the file {FILE} is missing, which says who this node is. If a restore was interrupted, run it again with --force"
            );
            return Err(IdentityError::DoesNotFit(text));
        }
        let file = if is_there {
            dir.open(FILE)
        } else {
            dir.create_new(FILE)
        };
        let file = file.map_err(StorageError::Io)?;
        // The start before can have been killed before it had synced what is there. Others get to know this id now, so it has to stay.
        let synced = file.sync_all().and_then(|()| dir.sync_dir());
        synced.map_err(StorageError::Io)?;
        let (file, found) = SlotCheckpoint::open(file)?;
        let wish = if joins { Wish::Join } else { Wish::Begin };
        let card = match found {
            RecoveredCheckpoint::Valid(bytes) => Card::from_bytes(&bytes),
            RecoveredCheckpoint::Empty if !has_files => {
                return Self::create(dir, file, node, wish, settings);
            }
            RecoveredCheckpoint::Empty | RecoveredCheckpoint::Damaged => None,
        };
        let Some(mut card) = card else {
            let text = format!("the file {FILE} is damaged, or comes from another version");
            return Err(IdentityError::DoesNotFit(text));
        };
        if card.node != node {
            let text = format!(
                "this is the directory of node {}, not of node {node}",
                card.node
            );
            return Err(IdentityError::DoesNotFit(text));
        }
        if card.wish != Wish::Share {
            card.wish = wish;
        } else if joins && card.is_new() {
            let text =
                "it has files with which a new cluster can begin, so --cluster-join does not fit";
            return Err(IdentityError::DoesNotFit(text.to_owned()));
        }
        card.settings = settings;
        Ok(Identity { file, card })
    }

    /// What this node says about itself.
    #[must_use]
    pub fn card(&self) -> &Card {
        &self.card
    }

    /// This node belongs to a cluster with these members from now on, and for ever.
    ///
    /// # Errors
    /// If it belongs to one already, if the list is without this node, or if it cannot be stored.
    pub fn join(&mut self, members: Members) -> Result<(), IdentityError> {
        let is_member = members.has(self.card.node, self.card.data);
        if !self.card.is_new() || !is_member || members.nodes.len() > MOST_NODES {
            let text = "this node cannot join the cluster".to_owned();
            return Err(IdentityError::DoesNotFit(text));
        }
        self.card.members = members;
        let stored = self.store();
        if stored.is_err() {
            // Nobody knows what is in the file.
            self.card.members = Members::default();
        }
        stored
    }

    /// The nodes of the cluster have agreed on these members. Returns `false` if this node knows it already.
    ///
    /// # Errors
    /// If it cannot be stored.
    pub fn learn(&mut self, members: &Members) -> Result<bool, IdentityError> {
        if self.card.members.since >= members.since {
            return Ok(false);
        }
        self.card.members = members.clone();
        self.store().map(|()| true)
    }

    /// Writes what is in the file already. Only the next start reads it, and is refused if the disk has lost it by then.
    ///
    /// # Errors
    /// If it cannot be stored.
    pub(super) fn store_again(&mut self) -> Result<(), IdentityError> {
        self.store()
    }

    fn store(&mut self) -> Result<(), IdentityError> {
        Ok(self.file.write(&self.card.to_bytes())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_storage::fault::FaultFs;
    use ironbus_storage::fs::InMemoryFs;

    /// A list of nodes, each with its number and the bytes of its id. All of them count.
    fn members(since: u64, nodes: &[(u64, u8)]) -> Members {
        let nodes = nodes.iter().map(|(node, data)| {
            let data = DataId([*data; ID_BYTES]);
            (*node, Member { data, counts: true })
        });
        Members {
            cluster: DataId([11; ID_BYTES]),
            since,
            nodes: nodes.collect(),
        }
    }

    fn new(node: u64, data: u8) -> Card {
        Card {
            node,
            data: DataId([data; ID_BYTES]),
            wish: Wish::Begin,
            members: Members::default(),
            settings: vec![1, 2, 3],
        }
    }

    fn member(node: u64, data: u8, members: &Members) -> Card {
        Card {
            members: members.clone(),
            ..new(node, data)
        }
    }

    /// Both nodes say that they do not fit, and why.
    fn do_not_fit(one: &Card, two: &Card, text: &str) {
        for (one, two) in [(one, two), (two, one)] {
            let found = one.fit(two).unwrap_err();
            assert!(found.contains(text), "{found}");
        }
    }

    #[test]
    fn two_nodes_agree_on_what_they_have_in_common() {
        let all = members(0, &[(1, 11), (2, 22), (3, 33)]);
        let (one, two) = (member(1, 11, &all), member(2, 22, &all));
        assert_eq!(one.fit(&two), Ok(Fit::Together));
        assert_eq!(two.fit(&one), Ok(Fit::Together));
        // One of them does not have the list yet.
        assert_eq!(one.fit(&new(2, 22)), Ok(Fit::IsJoining));
        assert_eq!(new(2, 22).fit(&one), Ok(Fit::CanJoin));
        assert_eq!(new(3, 33).fit(&new(2, 22)), Ok(Fit::BothNew));

        let is_missing = "node 2 does not have the files with which it became a member";
        do_not_fit(&one, &new(2, 23), is_missing);
        let not_4 = "the cluster has the nodes 1, 2, 3, and not 4. If it is to be one more of them";
        do_not_fit(&one, &new(4, 44), not_4);
        let mut other = all.clone();
        other.cluster = DataId([12; ID_BYTES]);
        let different = "they belong to different clusters";
        do_not_fit(&one, &member(2, 22, &other), different);
        // Before there is a cluster, its nodes come from the settings, so these have to be the same.
        let with = |settings: &[u64], card: Card| Card {
            settings: settings.to_vec(),
            ..card
        };
        let with_4 = with(&[1, 2, 3, 4], new(2, 22));
        let found = new(1, 11).fit(&with_4).unwrap_err();
        assert!(found.contains("node 2 has 1, 2, 3, 4"), "{found}");
        // After that, they only say where the nodes are.
        assert_eq!(one.fit(&with_4), Ok(Fit::IsJoining));
        assert_eq!(with(&[1, 2], one.clone()).fit(&two), Ok(Fit::Together));
        let settings = "has the nodes 1, 2, 3, but the settings of node 2 say 1, 2";
        do_not_fit(&one, &with(&[1, 2], new(2, 22)), settings);
    }

    #[test]
    fn a_cluster_can_begin_with_the_files_of_one_node() {
        let [one, two] = [1, 2].map(|node| Card {
            wish: Wish::Share,
            ..new(node, 11)
        });
        assert_eq!(one.fit(&new(2, 22)), Ok(Fit::BothNew));
        assert_eq!(new(2, 22).fit(&one), Ok(Fit::BothNew));
        do_not_fit(&one, &two, "both have files with which a cluster can begin");
        // The others have not waited for it.
        let all = members(0, &[(1, 10), (2, 22), (3, 33)]);
        let text = "node 1 has files with which a new cluster can begin, but node 2 belongs to one";
        do_not_fit(&member(2, 22, &all), &one, text);
        // It makes the list itself, and the others get it from there.
        let all = members(0, &[(1, 11), (2, 22), (3, 33)]);
        assert_eq!(member(2, 22, &all).fit(&one), Ok(Fit::IsJoining));

        // What it has does not get lost by a flag.
        let dir = InMemoryFs::new();
        mark_node_of_a_cluster(&dir).unwrap();
        Identity::prepare(&dir, 2).unwrap();
        dir.simulate_power_loss();
        let settings = vec![1, 2, 3];
        let Err(error) = Identity::open(&dir, 2, settings.clone(), true) else {
            panic!("it joins a cluster that is there already");
        };
        assert!(error.to_string().contains("--cluster-join"), "{error}");
        let node = Identity::open(&dir, 2, settings.clone(), false).unwrap();
        let card = node.card();
        assert!(card.is_new() && card.wish == Wish::Share, "{card:?}");
        assert_eq!((card.node, &card.settings), (2, &settings));
        assert!(Identity::prepare(&dir, 2).is_err());
    }

    #[test]
    fn a_node_can_take_the_place_of_another_one() {
        let before = members(0, &[(1, 11), (2, 22), (3, 33)]);
        let after = members(9, &[(1, 11), (2, 22), (3, 34)]);
        let next = Card {
            wish: Wish::Join,
            ..new(3, 34)
        };
        // The others have to agree on that first.
        let one = member(1, 11, &before);
        assert_eq!(one.fit(&next), Ok(Fit::WantsPlace));
        assert_eq!(next.fit(&one), Ok(Fit::WantsPlace));
        for (card, text) in [
            (
                Card {
                    settings: vec![1, 3],
                    ..next.clone()
                },
                "the settings of node 3 say 1, 3",
            ),
            (
                Card {
                    node: 4,
                    settings: vec![1, 2, 3, 4],
                    ..next.clone()
                },
                "the settings of node 1 do not say where node 4 is, only the nodes 1, 2, 3",
            ),
        ] {
            do_not_fit(&one, &card, text);
        }

        // Now they do. Not all of them know it yet.
        let one = member(1, 11, &after);
        assert_eq!(one.fit(&next), Ok(Fit::IsJoining));
        assert_eq!(next.fit(&one), Ok(Fit::CanJoin));
        let next = member(3, 34, &after);
        for late in [member(2, 22, &before), member(2, 22, &after)] {
            for other in [&one, &next] {
                assert_eq!(late.fit(other), Ok(Fit::Together));
                assert_eq!(other.fit(&late), Ok(Fit::Together));
            }
        }
        // The files are there again.
        let taken = "another node has taken the place of node 3 in the cluster";
        do_not_fit(&one, &member(3, 33, &before), taken);
        do_not_fit(&next, &member(3, 33, &before), taken);
        do_not_fit(&one, &new(3, 33), "node 3 does not have the files");
    }

    /// The settings of those that are there already have to say where it is.
    #[test]
    fn a_cluster_can_get_one_more_node() {
        let settings = vec![1, 2, 3, 4];
        let before = members(0, &[(1, 11), (2, 22), (3, 33)]);
        let one = Card {
            settings: settings.clone(),
            ..member(1, 11, &before)
        };
        let next = Card {
            wish: Wish::Join,
            settings: settings.clone(),
            ..new(4, 44)
        };
        assert_eq!(one.fit(&next), Ok(Fit::WantsPlace));
        assert_eq!(next.fit(&one), Ok(Fit::WantsPlace));
        // It has to reach all of them.
        let not_2 = Card {
            settings: vec![1, 3, 4],
            ..next.clone()
        };
        do_not_fit(&one, &not_2, "the settings of node 4 say 1, 3, 4");
        // They do not have to know another one that is no member either.
        let with_5 = Card {
            settings: vec![1, 2, 3, 4, 5],
            ..next.clone()
        };
        assert_eq!(one.fit(&with_5), Ok(Fit::WantsPlace));

        let after = members(9, &[(1, 11), (2, 22), (3, 33), (4, 44)]);
        let one = Card {
            members: after.clone(),
            ..one
        };
        assert_eq!(one.fit(&next), Ok(Fit::IsJoining));
        let next = Card {
            members: after,
            ..next
        };
        // This one has not heard of it yet.
        let two = Card {
            settings,
            ..member(2, 22, &before)
        };
        assert_eq!(two.fit(&next), Ok(Fit::Together));
        assert_eq!(next.fit(&two), Ok(Fit::Together));
    }

    #[test]
    fn a_node_stays_who_it_is() {
        let dir = InMemoryFs::new();
        let settings = vec![1, 2];
        let mut one = Identity::open(&dir, 1, settings.clone(), false).unwrap();
        let first = one.card().clone();
        assert!(first.is_new());
        // It has an id from now on, also after a power failure.
        dir.simulate_power_loss();
        drop(one);
        one = Identity::open(&dir, 1, settings.clone(), false).unwrap();
        assert_eq!(*one.card(), first);
        let other = Identity::open(&InMemoryFs::new(), 2, settings.clone(), false).unwrap();
        assert_ne!(other.card().data, first.data);

        // It joins only one cluster, and only one that knows it.
        let mut list = members(0, &[(1, 1), (2, 2)]);
        assert!(one.join(list.clone()).is_err());
        list.nodes.get_mut(&1).unwrap().data = first.data;
        one.join(list.clone()).unwrap();
        assert!(one.join(list.clone()).is_err());
        dir.simulate_power_loss();
        drop(one);
        one = Identity::open(&dir, 1, settings.clone(), true).unwrap();
        assert_eq!(one.card().members, list);
        assert_eq!(one.card().wish, Wish::Join);

        // The list changes.
        let mut newer = list.clone();
        newer.since = 5;
        newer.nodes.get_mut(&2).unwrap().counts = false;
        assert!(one.learn(&newer).unwrap());
        assert!(!one.learn(&newer).unwrap());
        assert!(!one.learn(&list).unwrap());
        dir.simulate_power_loss();
        drop(one);
        one = Identity::open(&dir, 1, settings.clone(), false).unwrap();
        assert_eq!(one.card().members, newer);

        // The settings can change, but not the number.
        drop(one);
        one = Identity::open(&dir, 1, vec![1, 2, 3], false).unwrap();
        assert_eq!(one.card().members, newer);
        assert_eq!(one.card().settings, [1, 2, 3]);
        let Err(error) = Identity::open(&dir, 2, settings, false) else {
            panic!("it is another node");
        };
        let text = "this is the directory of node 1, not of node 2";
        assert!(error.to_string().contains(text), "{error}");
    }

    /// A node can be killed while it gets its id. If the next start finds one, others get to know it.
    #[test]
    fn an_id_that_a_start_has_found_stays() {
        let open = |dir: &FaultFs<InMemoryFs>| Identity::open(dir, 1, vec![1, 2], false);
        for changes in 0..12 {
            let disk = InMemoryFs::new();
            let (killed, control) = FaultFs::new(disk.clone());
            control.stop_after(changes);
            let _ = open(&killed);
            let id_now = || open(&FaultFs::new(disk.clone()).0).unwrap().card().data;
            let id = id_now();
            disk.simulate_power_loss();
            assert_eq!(id_now(), id, "{changes}");
        }
    }

    #[test]
    fn a_directory_belongs_to_a_node_or_to_a_broker() {
        let of_a_broker = InMemoryFs::new();
        ironbus_storage::layout::open_or_upgrade(&of_a_broker).unwrap();
        let Err(error) = Identity::open(&of_a_broker, 1, vec![1], false) else {
            panic!("a node has the directory of a broker");
        };
        let text = error.to_string();
        assert!(text.contains("a broker without a cluster"), "{text}");
        assert!(!of_a_broker.exists(FILE).unwrap());

        // After a crash, the marker can be all that is there.
        let of_a_node = InMemoryFs::new();
        mark_node_of_a_cluster(&of_a_node).unwrap();
        drop(Identity::open(&of_a_node, 1, vec![1], false).unwrap());
        of_a_node.simulate_power_loss();
        assert!(ironbus_storage::layout::open_or_upgrade(&of_a_node).is_err());
        drop(Identity::open(&of_a_node, 1, vec![1], false).unwrap());
    }

    /// Without the file, the node would take itself for a new one, and forget what it has promised.
    #[test]
    fn a_node_that_has_lost_its_file_does_not_start() {
        let dir = InMemoryFs::new();
        drop(Identity::open(&dir, 1, vec![1], false).unwrap());
        dir.subdir("raft").unwrap().create_new("log").unwrap();
        drop(Identity::open(&dir, 1, vec![1], false).unwrap());
        let file = dir.open(FILE).unwrap();
        ironbus_storage::io::RandomAccessFile::write_all_at(&file, &[1; 2000], 0).unwrap();
        for what in ["damaged", "empty", "missing"] {
            let result = Identity::open(&dir, 1, vec![1], false);
            assert!(result.is_err(), "{what}");
            match what {
                "damaged" => ironbus_storage::io::RandomAccessFile::set_len(&file, 0).unwrap(),
                _ => {
                    let _ = dir.remove(FILE);
                }
            }
        }
    }

    #[test]
    fn a_card_can_be_sent() {
        let list: Vec<(u64, u8)> = (1..=31).map(|node| (node, 7)).collect();
        let mut list = members(1 << 40, &list);
        list.nodes.get_mut(&9).unwrap().counts = false;
        assert_eq!(Members::from_bytes(&list.to_bytes()).as_ref(), Some(&list));
        let mut card = member(5, 7, &list);
        card.settings = (1..=31).collect();
        for wish in [Wish::Begin, Wish::Join, Wish::Share] {
            card.wish = wish;
            assert_eq!(Card::from_bytes(&card.to_bytes()).as_ref(), Some(&card));
        }
        let mut bytes = card.to_bytes();
        assert_eq!(bytes.len(), CARD_BYTES);
        bytes[1 + NUMBER_BYTES + ID_BYTES] = 3;
        assert_eq!(Card::from_bytes(&bytes), None);
        bytes[1 + NUMBER_BYTES + ID_BYTES] = 2;
        for len in 0..bytes.len() {
            assert_eq!(Card::from_bytes(&bytes[..len]), None);
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert_eq!(Card::from_bytes(&longer), None);
        let mut newer = bytes;
        newer[0] += 1;
        assert_eq!(Card::from_bytes(&newer), None);

        // The same node twice, more nodes than there can be, and a yes that is none.
        let two = members(0, &[(1, 1), (2, 2)]).to_bytes();
        let (first, count) = (ID_BYTES + NUMBER_BYTES + 1, ID_BYTES + NUMBER_BYTES);
        let many: Vec<(u64, u8)> = (1..=32).map(|node| (node, 7)).collect();
        assert_eq!(Members::from_bytes(&members(0, &many).to_bytes()), None);
        for (at, byte) in [(first + 25, 1), (two.len() - 1, 2), (count, 1), (count, 3)] {
            let mut bytes = two.clone();
            bytes[at] = byte;
            assert_eq!(Members::from_bytes(&bytes), None, "{at}");
        }
    }
}
