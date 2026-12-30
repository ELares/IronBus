// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which nodes belong to a cluster.
//!
//! A node must not forget what it has promised to the others. If its files are gone, it has forgotten it, and messages that were
//! confirmed could get lost. So the number of a node is not enough to be a member. Each data directory gets an id at its first start,
//! and a cluster has a list of the ids that belong to it.
//!
//! The list is made only once. The node with the lowest number waits until it has heard from all others that they are new. Then it
//! stores the list, and the others get it from whoever has it. A node takes only one list in its life.

use std::collections::BTreeMap;
use std::fmt;

use ironbus_storage::checkpoint::{RecoveredCheckpoint, SlotCheckpoint};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::layout::{mark_node_of_a_cluster, owner, Owner};
use ironbus_storage::segment::StorageError;

/// The file with all this, in the data directory of a node.
const FILE: &str = "node.ckpt";

/// How many nodes a cluster can have. More of them would only make it slower.
pub const MOST_NODES: usize = 31;

/// The version of the file and of a [`Card`].
const VERSION: u8 = 1;
const NUMBER_BYTES: usize = 8;
const ID_BYTES: usize = 16;
/// The version, the number, the id, two lengths, and both lists.
const CARD_BYTES: usize =
    1 + NUMBER_BYTES + ID_BYTES + 2 + MOST_NODES * (2 * NUMBER_BYTES + ID_BYTES);

/// The id of a data directory. It is made at random.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct DataId([u8; ID_BYTES]);

impl fmt::Debug for DataId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// What a node says about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Card {
    /// Its number.
    pub node: u64,
    /// The id of its data directory.
    pub data: DataId,
    /// The nodes of its cluster. There are none if it does not belong to one yet.
    pub members: BTreeMap<u64, DataId>,
    /// The nodes in its settings.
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
        // There are at most `MOST_NODES`.
        bytes.push(u8::try_from(self.members.len()).unwrap_or(u8::MAX));
        for (node, data) in &self.members {
            bytes.extend_from_slice(&node.to_le_bytes());
            bytes.extend_from_slice(&data.0);
        }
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
        let count = rest.take::<1>()?[0];
        let mut members = BTreeMap::new();
        for _ in 0..count {
            members.insert(rest.number()?, DataId(rest.take()?));
        }
        let count = rest.take::<1>()?[0];
        let settings = (0..count)
            .map(|_| rest.number())
            .collect::<Option<Vec<_>>>()?;
        let is_all = rest.0.is_empty() && members.len().max(settings.len()) <= MOST_NODES;
        is_all.then_some(Card {
            node,
            data,
            members,
            settings,
        })
    }

    /// Whether these two nodes can work together, and how. If not, the text says why. Both of them come to the same result.
    ///
    /// # Errors
    /// A text for the operator.
    pub fn fit(&self, other: &Card) -> Result<Fit, String> {
        match (self.members.is_empty(), other.members.is_empty()) {
            (true, true) if self.settings == other.settings => Ok(Fit::BothNew),
            (true, true) => Err(format!(
                "their settings do not fit: node {} has the nodes {}, and node {} has {}",
                self.node,
                list(&self.settings),
                other.node,
                list(&other.settings),
            )),
            (true, false) => other.check_newcomer(self).map(|()| Fit::CanJoin),
            (false, true) => self.check_newcomer(other).map(|()| Fit::IsJoining),
            (false, false) => {
                self.check_member(other)?;
                other.check_member(self)?;
                if self.members != other.members {
                    return Err("they belong to different clusters".to_owned());
                }
                Ok(Fit::Together)
            }
        }
    }

    /// Whether `other`, which does not belong to a cluster yet, can join the one of this node.
    fn check_newcomer(&self, other: &Card) -> Result<(), String> {
        self.check_member(other)?;
        // Otherwise, it would take fewer nodes for a majority, for example.
        if other.settings.iter().eq(self.members.keys()) {
            return Ok(());
        }
        let members: Vec<u64> = self.members.keys().copied().collect();
        Err(format!(
            "the cluster has the nodes {}, but the settings of node {} say {}",
            list(&members),
            other.node,
            list(&other.settings)
        ))
    }

    /// Whether `other` is in the list of this node.
    fn check_member(&self, other: &Card) -> Result<(), String> {
        let node = other.node;
        match self.members.get(&node) {
            Some(data) if *data == other.data => Ok(()),
            Some(_) => Err(format!(
                "node {node} does not have the files with which it became a member of the cluster. Without them, it does not know \
                 what it has promised to the other nodes"
            )),
            None => {
                let members: Vec<u64> = self.members.keys().copied().collect();
                Err(format!("the cluster has the nodes {}, and not {node}", list(&members)))
            }
        }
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
            IdentityError::Storage(error) => write!(f, "cannot read who this node is: {error}"),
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

/// Who a node is, stored in its data directory.
pub struct Identity<F: Filesystem> {
    file: SlotCheckpoint<F::File, CARD_BYTES>,
    card: Card,
}

impl<F: Filesystem> Identity<F> {
    /// Reads who the node with the data directory `dir` is. If the directory is new, it gets an id. The settings say that it is
    /// `node`, and that these `settings` are the numbers of all nodes, this one included, in ascending order.
    ///
    /// # Errors
    /// If the directory belongs to a broker without a cluster, or to another node or cluster, or if the file is damaged.
    pub fn open(dir: &F, node: u64, settings: Vec<u64>) -> Result<Identity<F>, IdentityError> {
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
            let text = format!("the file {FILE} is missing, which says who this node is");
            return Err(IdentityError::DoesNotFit(text));
        }
        let file = if is_there {
            dir.open(FILE)
        } else {
            dir.create_new(FILE)
        };
        let (file, found) = SlotCheckpoint::open(file.map_err(StorageError::Io)?)?;
        let card = match found {
            RecoveredCheckpoint::Valid(bytes) => Card::from_bytes(&bytes),
            RecoveredCheckpoint::Empty if !has_files => {
                let mut id = [0; ID_BYTES];
                let random = getrandom::getrandom(&mut id);
                random.map_err(|error| IdentityError::Random(error.to_string()))?;
                let card = Card {
                    node,
                    data: DataId(id),
                    members: BTreeMap::new(),
                    settings: settings.clone(),
                };
                let mut this = Identity { file, card };
                this.store()?;
                dir.sync_dir().map_err(StorageError::Io)?;
                return Ok(this);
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
        let members: Vec<u64> = card.members.keys().copied().collect();
        if !members.is_empty() && members != settings {
            let text = format!(
                "the cluster has the nodes {}, but the settings say {}",
                list(&members),
                list(&settings)
            );
            return Err(IdentityError::DoesNotFit(text));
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
    pub fn join(&mut self, members: BTreeMap<u64, DataId>) -> Result<(), IdentityError> {
        let is_member = members.get(&self.card.node) == Some(&self.card.data);
        if !self.card.members.is_empty() || !is_member || members.len() > MOST_NODES {
            let text = "this node cannot join the cluster".to_owned();
            return Err(IdentityError::DoesNotFit(text));
        }
        self.card.members = members;
        let stored = self.store();
        if stored.is_err() {
            // Nobody knows what is in the file.
            self.card.members.clear();
        }
        stored
    }

    fn store(&mut self) -> Result<(), IdentityError> {
        Ok(self.file.write(&self.card.to_bytes())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_storage::fs::InMemoryFs;

    fn card(node: u64, data: u8, members: &[(u64, u8)]) -> Card {
        Card {
            node,
            data: DataId([data; 16]),
            members: members
                .iter()
                .map(|(node, data)| (*node, DataId([*data; 16])))
                .collect(),
            settings: vec![1, 2, 3],
        }
    }

    #[test]
    fn two_nodes_agree_on_what_they_have_in_common() {
        let list = [(1, 11), (2, 22), (3, 33)];
        let (one, two) = (card(1, 11, &list), card(2, 22, &list));
        assert_eq!(one.fit(&two), Ok(Fit::Together));
        assert_eq!(two.fit(&one), Ok(Fit::Together));
        // One of them does not have the list yet.
        let new = card(2, 22, &[]);
        assert_eq!(one.fit(&new), Ok(Fit::IsJoining));
        assert_eq!(new.fit(&one), Ok(Fit::CanJoin));
        assert_eq!(card(3, 33, &[]).fit(&new), Ok(Fit::BothNew));
        let other_list = [(1, 11), (2, 22), (3, 34)];
        let other_settings = Card {
            settings: vec![1, 2, 3, 4],
            ..new.clone()
        };
        for (one, two, text) in [
            // Its disk was replaced.
            (&one, &card(2, 23, &[]), "node 2 does not have the files"),
            (
                &one,
                &card(2, 23, &[(1, 11), (2, 23)]),
                "node 2 does not have the files",
            ),
            (
                &one,
                &card(4, 44, &[]),
                "the cluster has the nodes 1, 2, 3, and not 4",
            ),
            (
                &one,
                &card(2, 22, &other_list),
                "they belong to different clusters",
            ),
            (&card(1, 11, &[]), &other_settings, "node 2 has 1, 2, 3, 4"),
            (
                &one,
                &other_settings,
                "has the nodes 1, 2, 3, but the settings of node 2 say 1, 2, 3, 4",
            ),
        ] {
            let found = one.fit(two).unwrap_err();
            assert!(found.contains(text), "{found}");
            let found = two.fit(one).unwrap_err();
            assert!(found.contains(text) || one.members.is_empty(), "{found}");
        }
    }

    #[test]
    fn a_node_stays_who_it_is() {
        let dir = InMemoryFs::new();
        let settings = vec![1, 2];
        let mut one = Identity::open(&dir, 1, settings.clone()).unwrap();
        let first = one.card().clone();
        assert_eq!(first.members.len(), 0);
        // It has an id from now on, also after a power failure.
        dir.simulate_power_loss();
        drop(one);
        one = Identity::open(&dir, 1, settings.clone()).unwrap();
        assert_eq!(*one.card(), first);
        let other = Identity::open(&InMemoryFs::new(), 2, settings.clone()).unwrap();
        assert_ne!(other.card().data, first.data);

        // It joins only one cluster, and only one that knows it.
        let without = BTreeMap::from([(1, other.card().data), (2, other.card().data)]);
        assert!(one.join(without.clone()).is_err());
        let members = BTreeMap::from([(1, first.data), (2, other.card().data)]);
        one.join(members.clone()).unwrap();
        assert!(one.join(members.clone()).is_err());
        dir.simulate_power_loss();
        drop(one);
        one = Identity::open(&dir, 1, settings.clone()).unwrap();
        assert_eq!(one.card().members, members);

        for (node, settings, text) in [
            (
                2,
                vec![1, 2],
                "this is the directory of node 1, not of node 2",
            ),
            (
                1,
                vec![1, 2, 3],
                "has the nodes 1, 2, but the settings say 1, 2, 3",
            ),
        ] {
            let Err(error) = Identity::open(&dir, node, settings) else {
                panic!("{text}");
            };
            assert!(error.to_string().contains(text), "{error}");
        }
    }

    #[test]
    fn a_directory_belongs_to_a_node_or_to_a_broker() {
        let of_a_broker = InMemoryFs::new();
        ironbus_storage::layout::open_or_upgrade(&of_a_broker).unwrap();
        let Err(error) = Identity::open(&of_a_broker, 1, vec![1]) else {
            panic!("a node has the directory of a broker");
        };
        let text = error.to_string();
        assert!(text.contains("a broker without a cluster"), "{text}");
        assert!(!of_a_broker.exists(FILE).unwrap());

        // After a crash, the marker can be all that is there.
        let of_a_node = InMemoryFs::new();
        mark_node_of_a_cluster(&of_a_node).unwrap();
        drop(Identity::open(&of_a_node, 1, vec![1]).unwrap());
        of_a_node.simulate_power_loss();
        assert!(ironbus_storage::layout::open_or_upgrade(&of_a_node).is_err());
        drop(Identity::open(&of_a_node, 1, vec![1]).unwrap());
    }

    /// Without the file, the node would take itself for a new one, and forget what it has promised.
    #[test]
    fn a_node_that_has_lost_its_file_does_not_start() {
        let dir = InMemoryFs::new();
        drop(Identity::open(&dir, 1, vec![1]).unwrap());
        dir.subdir("raft").unwrap().create_new("log").unwrap();
        drop(Identity::open(&dir, 1, vec![1]).unwrap());
        let file = dir.open(FILE).unwrap();
        ironbus_storage::io::RandomAccessFile::write_all_at(&file, &[1; 2000], 0).unwrap();
        for what in ["damaged", "empty", "missing"] {
            assert!(Identity::open(&dir, 1, vec![1]).is_err(), "{what}");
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
        let mut card = card(5, 7, &list);
        card.settings = (1..=31).collect();
        let bytes = card.to_bytes();
        assert_eq!(bytes.len(), CARD_BYTES);
        assert_eq!(Card::from_bytes(&bytes), Some(card));
        for len in 0..bytes.len() {
            assert_eq!(Card::from_bytes(&bytes[..len]), None);
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert_eq!(Card::from_bytes(&longer), None);
        let mut newer = bytes;
        newer[0] += 1;
        assert_eq!(Card::from_bytes(&newer), None);
    }
}
