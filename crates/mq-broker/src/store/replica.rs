//! Replica links, sync-flush switches and replica acknowledgements.

use super::*;

impl BrokerStore {
    pub fn set_replica_writer(&self, tx: Sender<ReplicaCmd>) {
        *self.replica_tx.lock().unwrap() = Some(tx);
    }

    pub fn add_replica(&self, mut stream: std::net::TcpStream) {
        self.replica_active.store(true, Ordering::Relaxed);
        let _ = stream.set_nodelay(true);
        let _ = stream.set_write_timeout(Some(Duration::from_millis(200)));
        // The replica announces the physical offset it already has, so a
        // reconnect resumes instead of replaying the whole log again.
        let resume_from = read_replica_position(&mut stream).unwrap_or(0);
        // Handshake done: acks may arrive minutes apart, so blocking reads.
        let _ = stream.set_read_timeout(None);
        self.replay_to(&mut stream, resume_from);
        let slot = Arc::new(AtomicI64::new(resume_from));
        self.replica_ack_slots
            .lock()
            .unwrap()
            .push(Arc::clone(&slot));
        if let Ok(mut reader) = stream.try_clone() {
            let acked = Arc::clone(&self.replica_acked);
            let ack_events = Arc::clone(&self.replica_ack_events);
            std::thread::spawn(move || {
                use std::io::Read;
                loop {
                    let mut buf = [0u8; 8];
                    if reader.read_exact(&mut buf).is_err() {
                        break;
                    }
                    let position = u64::from_be_bytes(buf) as i64;
                    slot.store(position, Ordering::Relaxed);
                    acked.fetch_max(position, Ordering::Relaxed);
                    ack_events.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        if let Some(tx) = self.replica_tx.lock().unwrap().as_ref() {
            let _ = tx.send(ReplicaCmd::Add(stream));
            return;
        }
        self.replicas.lock().unwrap().push(stream);
    }

    pub fn set_cq_segment_entries(&self, entries: u64) {
        self.cq_segment_entries
            .store(entries.max(1), Ordering::Relaxed);
    }

    pub fn set_sync_replicate(&self, enabled: bool, timeout_ms: u64) {
        self.sync_replicate.store(enabled, Ordering::Relaxed);
        self.replica_timeout_ms
            .store(timeout_ms.max(1), Ordering::Relaxed);
    }

    pub fn set_sync_flush(&self, enabled: bool) {
        self.sync_flush.store(enabled, Ordering::Relaxed);
    }

    pub fn sync_flush(&self) -> bool {
        self.sync_flush.load(Ordering::Relaxed)
    }

    pub fn set_replica_quorum(&self, quorum: usize) {
        self.replica_quorum.store(quorum.max(1), Ordering::Relaxed);
    }

    pub fn replica_acked(&self) -> i64 {
        self.replica_acked.load(Ordering::Relaxed)
    }

    pub(super) fn replay_to(&self, stream: &mut std::net::TcpStream, from_offset: i64) {
        use std::io::Write;
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        for topic in topics {
            let topic = topic.read().unwrap();
            for queue in &topic.queues {
                let messages = queue.read().unwrap().messages.clone();
                for msg in messages {
                    if msg.physical_offset < from_offset {
                        continue;
                    }
                    let payload = msg.encode();
                    let mut frame = Vec::with_capacity(4 + payload.len());
                    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    frame.extend_from_slice(&payload);
                    if stream.write_all(&frame).is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// Number of attached replicas whose acked physical offset covers `target`.
    pub fn acked_replicas(&self, target: i64) -> usize {
        self.replica_ack_slots
            .lock()
            .unwrap()
            .iter()
            .filter(|slot| slot.load(Ordering::Relaxed) >= target)
            .count()
    }

    /// Physical position this broker has persisted; a replica sends it when it
    /// (re)connects so the master can resume from there.
    pub fn replica_position(&self) -> i64 {
        let mut max = 0i64;
        for log in &self.logs {
            let log = log.lock().unwrap();
            max = max.max(log.len() as i64);
        }
        max
    }

    pub(super) fn broadcast_replica(&self, payload: &[u8]) {
        if let Some(tx) = self.replica_tx.lock().unwrap().as_ref() {
            let _ = tx.send(ReplicaCmd::Frame(payload.to_vec()));
            return;
        }
        let mut replicas = self.replicas.lock().unwrap();
        if replicas.is_empty() {
            return;
        }
        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        replicas.retain_mut(|stream| {
            use std::io::Write;
            stream.write_all(&frame).is_ok()
        });
    }
}
