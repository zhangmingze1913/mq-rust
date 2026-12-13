//! Raft log/vote primitives used by the controller quorum.
//! controller quorum 使用的 Raft 日志/投票原语。
//!
//! This module implements the safety-critical state machine (term, vote, log
//! matching, commit index) without a network transport; the HTTP service can
//! drive it once a peer transport is added.
//! 本模块实现 term、投票、日志匹配与 commit index 等安全性状态机，暂不含网络传输。

use serde::{Deserialize, Serialize};

/// One replicated log entry. 一条复制日志。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    pub command: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// Raft node state. Raft 节点状态。
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RaftNode {
    pub id: String,
    pub term: u64,
    pub voted_for: Option<String>,
    pub log: Vec<LogEntry>,
    pub commit: u64,
    pub role: Role,
    pub leader: Option<String>,
}

impl Default for RaftNode {
    fn default() -> Self {
        Self::new("")
    }
}

impl RaftNode {
    pub fn new(id: &str) -> Self {
        Self {
            id: id.to_string(),
            term: 0,
            voted_for: None,
            log: Vec::new(),
            commit: 0,
            role: Role::Follower,
            leader: None,
        }
    }

    pub fn last_index(&self) -> u64 {
        self.log.last().map(|entry| entry.index).unwrap_or(0)
    }

    pub fn last_term(&self) -> u64 {
        self.log.last().map(|entry| entry.term).unwrap_or(0)
    }

    pub fn entry(&self, index: u64) -> Option<&LogEntry> {
        self.log.iter().find(|entry| entry.index == index)
    }

    /// RequestVote RPC. Returns (current term, granted).
    /// 处理 RequestVote，返回（当前 term，是否授予）。
    pub fn request_vote(
        &mut self,
        term: u64,
        candidate: &str,
        last_log_index: u64,
        last_log_term: u64,
    ) -> (u64, bool) {
        if term < self.term {
            return (self.term, false);
        }
        if term > self.term {
            self.term = term;
            self.voted_for = None;
            self.role = Role::Follower;
            self.leader = None;
        }
        let up_to_date = last_log_term > self.last_term()
            || (last_log_term == self.last_term() && last_log_index >= self.last_index());
        let can_vote = self.voted_for.is_none() || self.voted_for.as_deref() == Some(candidate);
        if can_vote && up_to_date {
            self.voted_for = Some(candidate.to_string());
            (self.term, true)
        } else {
            (self.term, false)
        }
    }

    /// AppendEntries RPC. Returns (current term, success, match index).
    /// 处理 AppendEntries，返回（当前 term，是否成功，匹配位点）。
    pub fn append_entries(
        &mut self,
        term: u64,
        leader: &str,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    ) -> (u64, bool, u64) {
        if term < self.term {
            return (self.term, false, 0);
        }
        if term > self.term || self.role != Role::Follower {
            self.term = term;
            self.voted_for = None;
            self.role = Role::Follower;
        }
        self.leader = Some(leader.to_string());

        if prev_index > 0 {
            match self.entry(prev_index) {
                Some(entry) if entry.term == prev_term => {}
                _ => return (self.term, false, 0),
            }
        }
        for entry in entries {
            match self.entry(entry.index) {
                Some(existing) if existing.term != entry.term => {
                    self.log.retain(|candidate| candidate.index < entry.index);
                    self.log.push(entry);
                }
                Some(_) => {}
                None => self.log.push(entry),
            }
        }
        self.log.sort_by_key(|entry| entry.index);
        if leader_commit > self.commit {
            self.commit = leader_commit.min(self.last_index());
        }
        (self.term, true, self.last_index())
    }

    /// Start an election: increment the term, vote for self and become a
    /// candidate. Returns (term, candidate id, last log index, last log term).
    /// 开始选举：term+1、自投、转为 candidate；返回投票请求所需信息。
    pub fn start_election(&mut self) -> (u64, String, u64, u64) {
        if self.role == Role::Leader {
            return (
                self.term,
                self.id.clone(),
                self.last_index(),
                self.last_term(),
            );
        }
        self.term += 1;
        self.voted_for = Some(self.id.clone());
        self.role = Role::Candidate;
        self.leader = None;
        (
            self.term,
            self.id.clone(),
            self.last_index(),
            self.last_term(),
        )
    }

    /// Promote the candidate to leader when it has a quorum of votes.
    /// 获得多数票后转为 leader。
    pub fn become_leader(&mut self, cluster_size: usize, votes: usize) -> bool {
        if self.role != Role::Candidate || votes < cluster_size / 2 + 1 {
            return false;
        }
        self.role = Role::Leader;
        self.leader = Some(self.id.clone());
        true
    }

    /// Leader-side append; returns the new entry index. Leader 追加日志。
    pub fn propose(&mut self, command: impl Into<String>) -> u64 {
        let index = self.last_index() + 1;
        self.log.push(LogEntry {
            index,
            term: self.term,
            command: command.into(),
        });
        self.role = Role::Leader;
        self.leader = Some(self.id.clone());
        index
    }

    /// Advance the commit index using follower match indexes plus the leader's
    /// own last index; only entries from the current term are committed.
    /// 依据 follower 匹配位点与 leader 自身位点推进 commit；仅提交当前 term 条目。
    pub fn advance_commit(&mut self, peer_match: &[u64], cluster_size: usize) -> u64 {
        let mut matches = peer_match.to_vec();
        matches.push(self.last_index());
        matches.sort_unstable();
        let majority = matches[matches.len() - (cluster_size / 2 + 1)];
        if majority > self.commit {
            if let Some(entry) = self.entry(majority) {
                if entry.term == self.term {
                    self.commit = majority;
                }
            }
        }
        self.commit
    }

    /// Committed entries in index order. 已提交条目。
    pub fn committed(&self) -> impl Iterator<Item = &LogEntry> {
        self.log
            .iter()
            .filter(move |entry| entry.index <= self.commit)
    }
}

#[cfg(test)]
mod tests {
    use super::{LogEntry, RaftNode, Role};

    #[test]
    fn vote_is_granted_once_per_term_and_requires_up_to_date_log() {
        let mut node = RaftNode::new("n1");
        assert_eq!(node.request_vote(1, "c1", 0, 0), (1, true));
        assert_eq!(node.request_vote(1, "c2", 0, 0), (1, false));
        assert_eq!(node.request_vote(2, "c2", 0, 0), (2, true));
        assert_eq!(node.request_vote(1, "c3", 0, 0), (2, false));

        let mut node = RaftNode::new("n1");
        node.propose("a");
        assert_eq!(node.request_vote(3, "stale", 0, 0), (3, false));
    }

    #[test]
    fn append_entries_replicates_and_truncates_conflicts() {
        let mut leader = RaftNode::new("leader");
        leader.term = 1;
        leader.propose("a");
        leader.propose("b");
        let entries = leader.log.clone();

        let mut follower = RaftNode::new("f1");
        let (term, ok, matched) = follower.append_entries(1, "leader", 0, 0, entries.clone(), 0);
        assert_eq!((term, ok, matched), (1, true, 2));
        assert_eq!(follower.log, entries);

        // Divergent entry at index 2 is replaced.
        follower.log[1] = LogEntry {
            index: 2,
            term: 0,
            command: "conflict".into(),
        };
        let (_, ok, matched) = follower.append_entries(1, "leader", 1, 1, entries, 2);
        assert!(ok);
        assert_eq!(matched, 2);
        assert_eq!(follower.log[1].command, "b");
        assert_eq!(follower.commit, 2);
        assert_eq!(follower.committed().count(), 2);
    }

    #[test]
    fn election_needs_a_quorum_and_increments_term() {
        let mut node = RaftNode::new("n1");
        let (term, candidate, last_index, last_term) = node.start_election();
        assert_eq!(
            (term, candidate.as_str(), last_index, last_term),
            (1, "n1", 0, 0)
        );
        assert_eq!(node.role, Role::Candidate);
        assert_eq!(node.voted_for.as_deref(), Some("n1"));
        assert!(!node.become_leader(3, 1));
        assert!(node.become_leader(3, 2));
        assert_eq!(node.role, Role::Leader);
        assert_eq!(node.leader.as_deref(), Some("n1"));

        let mut follower = RaftNode::new("n2");
        let (term, _, _, _) = follower.start_election();
        assert_eq!(term, 1);
        assert!(!follower.become_leader(3, 1));
        assert_eq!(follower.role, Role::Candidate);
    }

    #[test]
    fn commit_requires_a_majority_and_current_term() {
        let mut leader = RaftNode::new("leader");
        leader.term = 1;
        leader.propose("a");
        assert_eq!(leader.advance_commit(&[1], 3), 1);
        leader.propose("b");
        assert_eq!(leader.advance_commit(&[1], 3), 1);
        assert_eq!(leader.advance_commit(&[2], 3), 2);
        assert_eq!(leader.role, Role::Leader);
    }
}
