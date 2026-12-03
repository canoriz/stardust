use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::Instant;

use tracing::debug;

use super::{NodeAddr, NodeID};
const BUCKET_MAX: usize = 160;
const K: usize = 8;
const BACKUP_MAX: usize = K;

pub struct Dist {
    pub dist: NodeID,
    pub addr: NodeAddr,
}
impl core::cmp::Ord for Dist {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.dist.cmp(&other.dist)
    }
}
impl core::cmp::PartialOrd for Dist {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.dist.partial_cmp(&other.dist)
    }
}
impl core::cmp::PartialEq for Dist {
    fn eq(&self, other: &Self) -> bool {
        self.dist == other.dist
    }
}
impl core::cmp::Eq for Dist {}

pub struct RoutingTable {
    /// ID of our own
    id: NodeID,

    /// bucket[i] stores nodes that have i common leading bits with self.id
    /// [160] is not used, since it's the Node ID of self.
    bucket: [Bucket; BUCKET_MAX + 1],
}

struct NodeEntry {
    addr: SocketAddr,
    last_seen: Instant,
    /// True once this node has replied to one of our outgoing requests.
    reachable: bool,
}

/// Per-bucket state.
///
/// Backup lists are separate for reachable and unreachable nodes so that
/// when a slot opens up we always promote a reachable node first.
#[derive(Default)]
struct Bucket {
    inuse: HashMap<NodeID, NodeEntry>,
    // reachable_backup is for nodes that have replied to us,
    reachable_backup: VecDeque<(NodeID, SocketAddr, Instant)>,
    // unreachable_backup is for nodes that have never replied to us,
    // maybe they are unreachable, or maybe we never requested them
    unreachable_backup: VecDeque<(NodeID, SocketAddr, Instant)>,
}

impl RoutingTable {
    pub fn new(id: NodeID) -> Self {
        Self {
            id,
            bucket: core::array::from_fn(|_| Bucket::default()),
        }
    }

    /// Collect every node currently tracked (inuse + both backup queues).
    /// Returns `(node_id, socket_addr)` pairs; all will be added as unreachable
    /// on restore so the DHT re-probes them.
    pub fn all_nodes(&self) -> Vec<(NodeID, SocketAddr)> {
        let mut out = Vec::new();
        for bucket in &self.bucket {
            for (id, entry) in &bucket.inuse {
                out.push((*id, entry.addr));
            }
            for (id, addr, _) in &bucket.reachable_backup {
                out.push((*id, *addr));
            }
            for (id, addr, _) in &bucket.unreachable_backup {
                out.push((*id, *addr));
            }
        }
        out
    }

    /// Nodes in routing table.
    pub fn inuse_count(&self) -> usize {
        self.bucket.iter().map(|b| b.inuse.len()).sum()
    }

    /// Backup nodes in routing table.
    pub fn backup_count(&self) -> usize {
        self.bucket.iter().map(|b| b.reachable_backup.len()).sum()
    }

    pub fn add_route(&mut self, addr: NodeAddr, reachable: bool) {
        let prefix = common_bits(&self.id, &addr.id) as usize;
        let bucket = &mut self.bucket[prefix];

        // Already in inuse: refresh, never downgrade reachability.
        if let Some(e) = bucket.inuse.get_mut(&addr.id) {
            e.addr = addr.addr;
            e.last_seen = Instant::now();
            e.reachable |= reachable;
            return;
        }

        // Slot available: insert directly.
        if bucket.inuse.len() < K {
            bucket.inuse.insert(
                addr.id,
                NodeEntry {
                    addr: addr.addr,
                    last_seen: Instant::now(),
                    reachable,
                },
            );
            debug!("dht routing: add route to bucket {:?}", addr);
            return;
        }

        if reachable {
            let replace = bucket.inuse.iter().filter(|(_, v)| !v.reachable).next();
            if let Some((ur, _)) = replace {
                let ur = ur.clone();
                bucket.inuse.remove(&ur);
                bucket.inuse.insert(
                    addr.id,
                    NodeEntry {
                        addr: addr.addr,
                        last_seen: Instant::now(),
                        reachable,
                    },
                );
                debug!("dht routing: add route to bucket {:?}", addr);
            }
        }

        // Bucket full: upsert in backup, never downgrading reachability.
        // Removing the old entry first prevents duplicates and merges the upgrade path.
        let was_reachable = Self::backup_remove(bucket, &addr.id);
        let effective = reachable || was_reachable.unwrap_or(false);
        let queue = if effective {
            &mut bucket.reachable_backup
        } else {
            &mut bucket.unreachable_backup
        };
        if queue.len() >= BACKUP_MAX {
            queue.pop_front();
        }
        queue.push_back((addr.id, addr.addr, Instant::now()));
        debug!(
            "dht routing: add route to backup {:?} reachable={}",
            addr, effective
        );
    }

    /// Remove a node from the backup queues.
    /// Returns `Some(true)` if it was in `reachable_backup`,
    /// `Some(false)` if in `unreachable_backup`, `None` if absent.
    fn backup_remove(bucket: &mut Bucket, id: &NodeID) -> Option<bool> {
        if let Some(pos) = bucket
            .unreachable_backup
            .iter()
            .position(|(nid, _, _)| nid == id)
        {
            bucket.unreachable_backup.remove(pos);
            return Some(false);
        }
        if let Some(pos) = bucket
            .reachable_backup
            .iter()
            .position(|(nid, _, _)| nid == id)
        {
            bucket.reachable_backup.remove(pos);
            return Some(true);
        }
        None
    }

    pub fn remove_route(&mut self, id: &NodeID) {
        // TODO: give node some limit of times to fail?
        debug!("dht routing: remove route to {:?}", id);
        let prefix = common_bits(&self.id, id) as usize;
        let bucket = &mut self.bucket[prefix];
        bucket.inuse.remove(id);
        if bucket.inuse.len() < K {
            // Prefer a previously-reachable node over an untested one.
            if let Some((node, addr, ts)) = bucket.reachable_backup.pop_back() {
                bucket.inuse.insert(
                    node,
                    NodeEntry {
                        addr,
                        last_seen: ts,
                        reachable: true,
                    },
                );
                debug!("dht routing: promoted reachable backup {:?}", node);
            } else if let Some((node, addr, ts)) = bucket.unreachable_backup.pop_back() {
                bucket.inuse.insert(
                    node,
                    NodeEntry {
                        addr,
                        last_seen: ts,
                        reachable: false,
                    },
                );
                debug!("dht routing: promoted unreachable backup {:?}", node);
            }
        }
    }

    /// get closest nodes to NodeID, append K closest nodes to nodes vector
    /// The appended nodes are not guaranteed to be ordered by distance.
    pub fn get_k_closest_nodes(&self, id: &NodeID, k: usize, nodes: &mut Vec<NodeAddr>) {
        if k == 0 {
            return;
        }

        // Explanation of the optimized algorithm
        //
        // First, for bucket i, the possible range of dist(node in bucket i, target)
        // can be calculated in advance.
        //
        // For every node N in bucket i, N and our id have i common leading bits.
        // target ^ N.id = (target ^ self.id) ^ (self.id ^ N.id)
        // Because N is in bucket i, (self.id ^ N.id) has i leading 0 bits
        // the possible range of (target ^ N.id) can be determined
        // t = (target ^ self.id)
        // target ^ N.id = t ^ (self.id ^ N.id) will range in
        // (all bit indices are 0-based from MSB)
        // bit:  0     1    ..  i-1      i        i+1  i+2  ..  159
        // -------------------------------------------------------
        // min:  t[0]  t[1] .. t[i-1]   t[i]^1    0    0   ..  0
        // -------------------------------------------------------
        // max:  t[0]  t[1] .. t[i-1]   t[i]^1    1    1   ..  1
        //
        // t[0..i-1] are fixed (same as in t) because d[0..i-1]=0.
        // t[i]^1 is fixed because we are at bucket[i], all node in bucket[i]
        // must have d[i]=1 (the first differing bit), otherwise they would not be in this bucket.
        // bits i+1..159 are free (d[i+1..159] can be anything).
        //
        // Second, the distance ranges of different buckets don't overlap. Because
        // for every bucket i and j, let's say i < j
        // for all nodes Nj in bucket j, dist(Nj.id, target)[i] will be t[i]
        // and for all nodes Ni in bucket i, dist(Ni.id, target)[i] will be t[i]^1
        // so their [i] bits are different, so they don't overlap.
        //
        // Third, traverse buckets by the order of their lower bound of distances.
        // Luckily, we don't have to sort; the order lies in the structure itself.
        // For any bucket i and bucket j, i != j. If t[i] == 1 and t[j] == 0,
        // the lower bound of the range of bucket i is strictly lower than that of bucket j.
        // This is because bucket i has lower_bound[p]=0 while bucket j has
        // lower_bound[p]=1, where p=min(i,j) is their first differing bit.
        //
        // for all j, where t[j] == 1, traverse them in j ascending order.
        // for all j, where t[j] == 0, traverse them in j descending order.
        let t = dist(id, &self.id);
        let mut remaining = k;
        let bit_is_one = |i: usize| t[i / 8] & (0x80u8 >> (i % 8)) != 0;

        // t[i] == 1: ascending indices; t[i] == 0: descending indices.
        let order = (0..BUCKET_MAX)
            .filter(|&i| bit_is_one(i))
            .chain((0..BUCKET_MAX).rev().filter(|&i| !bit_is_one(i)));
        for i in order {
            let bucket = &self.bucket[i].inuse;
            if bucket.is_empty() {
                continue;
            }

            let start = nodes.len();
            nodes.extend(bucket.iter().map(|(nid, entry)| NodeAddr {
                id: *nid,
                addr: entry.addr,
            }));
            if bucket.len() == remaining {
                break;
            }
            if bucket.len() > remaining {
                // Earlier buckets are entirely closer; only this bucket needs partitioning.
                nodes[start..].select_nth_unstable_by_key(remaining, |node| dist(id, &node.id));
                nodes.truncate(start + remaining);
                break;
            }
            remaining -= bucket.len();
        }
    }
}

pub(crate) fn dist(a: &NodeID, b: &NodeID) -> [u8; 20] {
    let mut ret = [0u8; 20];
    for (i, r) in ret.iter_mut().enumerate() {
        *r = a[i] ^ b[i];
    }
    ret
}

fn common_bits(a: &NodeID, b: &NodeID) -> u32 {
    let d = dist(a, b);
    let mut r = 0;
    for i in d {
        let l = i.leading_zeros();
        r += l;
        if l < u8::BITS {
            break;
        }
    }
    r
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_common_bits() {
        let a = [
            0x12, 0x34, 0x56, 0x78, 0x87, 0b00100100, 0x00, // all same from here
            0x21, 0x12, 0x34, 0x56, 0x78, 0x87, 0x65, 0x43, 0x21, 0x12, 0x34, 0x56, 0x78,
        ];
        let b = [
            0x12, 0x34, 0x56, 0x78, 0x87, 0b01100100, 0x00, // all same from here
            0x21, 0x12, 0x34, 0x56, 0x78, 0x87, 0x65, 0x43, 0x21, 0x12, 0x34, 0x56, 0x78,
        ];
        assert_eq!(common_bits(&a, &b), 41);

        let a = [0; 20];
        let b = [0xff; 20];
        assert_eq!(common_bits(&a, &b), 0);
    }

    fn u32_to_id(a: [u32; 5]) -> NodeID {
        let mut ret = [0u8; 20];
        for i in 0..5 {
            let b = a[i].to_be_bytes();
            ret[i * 4] = b[0];
            ret[i * 4 + 1] = b[1];
            ret[i * 4 + 2] = b[2];
            ret[i * 4 + 3] = b[3];
        }
        ret
    }

    #[test]
    fn u32_id() {
        let r = u32_to_id([0x12345678, 0x87654321, 0x12345678, 0x87654321, 0x12345678]);
        let exp = [
            0x12, 0x34, 0x56, 0x78, 0x87, 0x65, 0x43, 0x21, 0x12, 0x34, 0x56, 0x78, 0x87, 0x65,
            0x43, 0x21, 0x12, 0x34, 0x56, 0x78,
        ];
        assert_eq!(r, exp);
    }

    fn node_id(id: u32) -> NodeID {
        u32_to_id([0, 0, 0, 0, id])
    }

    fn node_addr(id: NodeID) -> NodeAddr {
        let fixed_sock = "0.0.0.0:0".parse().unwrap();
        NodeAddr {
            id,
            addr: fixed_sock,
        }
    }

    /// test route table in a 8bit(256) range
    #[test]
    fn test_get_k_route() {
        let id = node_id(73);
        let mut rt = RoutingTable::new(id);
        for i in (0..=255).filter(|x| *x != 73) {
            rt.add_route(node_addr(node_id(i)), false);
        }

        fn k_closest(rt: &mut RoutingTable, target: &NodeID, k: usize) -> Vec<u32> {
            let mut ret = vec![];
            rt.get_k_closest_nodes(&target, k, &mut ret);
            ret.into_iter()
                .map(|x| u32::from_be_bytes([x.id[16], x.id[17], x.id[18], x.id[19]]))
                .collect()
        }

        let mut test_f = |target: u32, k: usize, exp: Vec<u32>| {
            let mut v = k_closest(&mut rt, &node_id(target), k);
            let mut exp = exp;
            v.sort_unstable();
            exp.sort_unstable();
            assert_eq!(v, exp, "self 73, target {target} k {k}");
        };
        let tcase = [
            (9, 3, vec![1, 0, 3]),
            (9, 9, vec![1, 0, 3, 2, 5, 4, 7, 6, 72]),
            (5, 9, vec![5, 4, 7, 6, 1, 0, 3, 2, 69]),
        ];
        for (t, k, exp) in tcase {
            test_f(t, k, exp);
        }
    }

    #[test]
    fn test_get_k_route_matches_brute_force() {
        let inputs = [
            (0..=255).filter(|&id| id != 73).collect::<Vec<_>>(),
            vec![0, 1, 2, 4, 8, 16, 32, 64, 72, 74, 80, 96, 128, 192, 255],
            vec![],
        ];
        for input in inputs {
            let mut rt = RoutingTable::new(node_id(73));
            for id in input {
                rt.add_route(node_addr(node_id(id)), false);
            }
            let inuse: Vec<_> = rt.bucket[..BUCKET_MAX]
                .iter()
                .flat_map(|bucket| bucket.inuse.keys().copied())
                .collect();
            let targets = (0..=255)
                .map(node_id)
                .chain([[0x55; 20], [0xaa; 20], [0xff; 20]]);
            for target in targets {
                let mut closest = inuse.clone();
                closest.sort_by_key(|id| dist(&target, id));
                for k in [0, 1, K, K + 1, 32, inuse.len() + 1] {
                    let existing = node_id(0x1_0000);
                    let mut nodes = vec![node_addr(existing)];
                    rt.get_k_closest_nodes(&target, k, &mut nodes);
                    assert_eq!(nodes[0].id, existing);
                    let mut actual: Vec<_> = nodes[1..].iter().map(|node| node.id).collect();
                    let mut expected: Vec<_> = closest.iter().copied().take(k).collect();
                    actual.sort_unstable();
                    expected.sort_unstable();
                    assert_eq!(actual, expected, "target {target:?}, k {k}");
                }
            }
        }
    }

    #[test]
    fn test_remove_route() {
        let id = node_id(113);
        let mut rt = RoutingTable::new(id);
        let node_ids = [
            38, 39, 40, 41, 42, 43, 44, 45, // <- in bucket
            46, 47, // <- in backup
            95, 77, 194, 166,
        ]
        .map(|i| node_id(i));
        for id in &node_ids {
            rt.add_route(node_addr(*id), false);
        }

        {
            let mut r: Vec<_> = rt.bucket[160 - 8 + 1].inuse.keys().map(|x| *x).collect();
            r.sort();
            assert_eq!(
                r,
                vec![38, 39, 40, 41, 42, 43, 44, 45]
                    .into_iter()
                    .map(|x| node_id(x))
                    .collect::<Vec<_>>()
            )
        }

        rt.remove_route(&node_id(41));
        {
            let mut r: Vec<_> = rt.bucket[160 - 8 + 1].inuse.keys().map(|x| *x).collect();
            r.sort();
            assert_eq!(
                r,
                vec![38, 39, 40, 42, 43, 44, 45, 47]
                    .into_iter()
                    .map(|x| node_id(x))
                    .collect::<Vec<_>>()
            )
        }

        rt.remove_route(&node_id(39));
        {
            let mut r: Vec<_> = rt.bucket[160 - 8 + 1].inuse.keys().map(|x| *x).collect();
            r.sort();
            assert_eq!(
                r,
                vec![38, 40, 42, 43, 44, 45, 46, 47]
                    .into_iter()
                    .map(|x| node_id(x))
                    .collect::<Vec<_>>()
            )
        }

        rt.remove_route(&node_id(42));
        {
            let mut r: Vec<_> = rt.bucket[160 - 8 + 1].inuse.keys().map(|x| *x).collect();
            r.sort();
            assert_eq!(
                r,
                vec![38, 40, 43, 44, 45, 46, 47]
                    .into_iter()
                    .map(|x| node_id(x))
                    .collect::<Vec<_>>()
            )
        }
    }
}
