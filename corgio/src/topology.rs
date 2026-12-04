//! Reads the machine's CPU layout (NUMA nodes and physical cores) and decides the order of CPUs that automatic
//! placement ([`Placement::Auto`](crate::Placement::Auto)) gives to threads.
//!
//! The candidate CPU set can be read only through OS system calls (`sched_getaffinity` on Linux,
//! `GetProcessAffinityMask` on Windows), and Windows cores and NUMA nodes only through
//! `GetLogicalProcessorInformationEx`. Neither the standard library nor `mio` has safe wrappers for them, so this
//! module, like [`affinity`](crate::affinity), uses `unsafe` (only for OS calls; buffers the OS fills are read
//! as bytes). It exposes only the safe functions [`allowed`] and [`ordered`].

#![allow(unsafe_code)]

use crate::builder::Numa;
#[cfg(any(target_os = "linux", windows, test))]
use std::collections::BTreeMap;
use std::io;

/// Where one logical CPU sits.
#[cfg(any(target_os = "linux", windows, test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cpu {
    /// The logical CPU number. How it is numbered is described in [`Placement`](crate::Placement).
    cpu: usize,
    /// The NUMA node number.
    node: usize,
    /// A value identifying the physical core this CPU is in: the smallest number among that core's logical CPUs
    /// (hyperthreads). It differs for every core across the machine, and the order of cores is the order of this
    /// value.
    core: usize,
}

/// Reads the CPUs this process may run on and arranges them according to [`Numa`]. Thread i gets the ith CPU.
/// `allowed` is the list [`allowed`] returned, and the returned list holds each of those CPUs exactly once.
///
/// If the CPU layout cannot be read (a file is missing, or this OS does not support it), returns that error.
#[cfg(any(target_os = "linux", windows))]
pub(crate) fn ordered(allowed: &[usize], numa: Numa) -> io::Result<Vec<usize>> {
    Ok(order(&read(allowed)?, allowed, numa))
}

/// Picks only the CPUs of `topology` that are in `allowed` (ascending) and arranges them.
///
/// Within a node, one CPU per physical core (the smallest number in the core, cores ascending) comes first, and
/// the remaining hyperthreads follow in the same way. [`Numa::Fill`] fills the nodes one at a time in ascending
/// order, and [`Numa::Interleave`] takes one CPU from each node in turn, skipping nodes that are used up.
#[cfg(any(target_os = "linux", windows, test))]
fn order(topology: &[Cpu], allowed: &[usize], numa: Numa) -> Vec<usize> {
    let mut nodes: BTreeMap<usize, Vec<Cpu>> = BTreeMap::new();
    for cpu in topology {
        if allowed.binary_search(&cpu.cpu).is_ok() {
            nodes.entry(cpu.node).or_default().push(*cpu);
        }
    }
    let lists: Vec<Vec<usize>> = nodes.into_values().map(order_node).collect();
    match numa {
        Numa::Fill => lists.concat(),
        Numa::Interleave => {
            let mut lists: Vec<_> = lists.into_iter().map(Vec::into_iter).collect();
            let mut cpus = Vec::with_capacity(allowed.len());
            loop {
                let before = cpus.len();
                cpus.extend(lists.iter_mut().filter_map(Iterator::next));
                if cpus.len() == before {
                    return cpus;
                }
            }
        }
    }
}

// Arranges one node's CPUs in order of (which hyperthread within the core it is, core).
#[cfg(any(target_os = "linux", windows, test))]
fn order_node(mut cpus: Vec<Cpu>) -> Vec<usize> {
    cpus.sort_unstable_by_key(|cpu| (cpu.core, cpu.cpu));
    let mut ranked: Vec<(usize, usize, usize)> = Vec::with_capacity(cpus.len());
    for (index, cpu) in cpus.iter().enumerate() {
        let rank = match index.checked_sub(1) {
            Some(previous) if cpus[previous].core == cpu.core => ranked[previous].0 + 1,
            _ => 0,
        };
        ranked.push((rank, cpu.core, cpu.cpu));
    }
    ranked.sort_unstable();
    ranked.into_iter().map(|(_, _, cpu)| cpu).collect()
}

/// The CPUs the calling thread may run on, ascending. Follows the set narrowed by `taskset` and the cgroup's
/// cpuset. A thread not pinned separately inherits the process's set as is.
#[cfg(target_os = "linux")]
pub(crate) fn allowed() -> io::Result<Vec<usize>> {
    // A set smaller than the number of CPUs the kernel handles gives EINVAL, so this starts at the size of
    // cpu_set_t (1024 CPUs) and doubles. If that is still not enough, returns that EINVAL.
    const MAX_CPUS: usize = 1 << 16;
    const WORD_BITS: usize = libc::c_ulong::BITS as usize;
    let mut cpus = libc::CPU_SETSIZE as usize;
    loop {
        let mut set: Vec<libc::c_ulong> = vec![0; cpus / WORD_BITS];
        // SAFETY: set is a live buffer of the size (in bytes) passed, and the kernel only writes to it. The CPU
        // set is bits of a c_ulong array, so the alignment is right too. pid 0 is the calling thread.
        let result = unsafe {
            libc::sched_getaffinity(
                0,
                std::mem::size_of_val(set.as_slice()),
                set.as_mut_ptr().cast(),
            )
        };
        if result == 0 {
            return Ok((0..cpus)
                .filter(|cpu| set[cpu / WORD_BITS] >> (cpu % WORD_BITS) & 1 != 0)
                .collect());
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EINVAL) || cpus >= MAX_CPUS {
            return Err(error);
        }
        cpus *= 2;
    }
}

// Reads the node and core of each CPU in `allowed` from sysfs.
#[cfg(target_os = "linux")]
fn read(allowed: &[usize]) -> io::Result<Vec<Cpu>> {
    read_sysfs(std::path::Path::new("/sys/devices/system"), allowed)
}

/// Reads the node and core of each CPU in `allowed` from sysfs files under `root` (usually `/sys/devices/system`).
///
/// Nodes are read from `node/node*/cpulist`; without a `node` directory (a kernel built without NUMA) everything
/// is node 0. The core is the smallest number among the CPUs of the same core listed in
/// `cpu/cpuN/topology/core_cpus_list` (or the old name `thread_siblings_list` if that is missing).
#[cfg(any(target_os = "linux", test))]
fn read_sysfs(root: &std::path::Path, allowed: &[usize]) -> io::Result<Vec<Cpu>> {
    use std::fs;

    // CPU number -> node number. None on a kernel without NUMA nodes.
    let nodes = match fs::read_dir(root.join("node")) {
        Ok(entries) => {
            let mut nodes = BTreeMap::new();
            for entry in entries {
                let entry = entry?;
                let name = entry.file_name();
                let Some(node) = name
                    .to_str()
                    .and_then(|name| name.strip_prefix("node"))
                    .and_then(|number| number.parse::<usize>().ok())
                else {
                    continue;
                };
                for cpu in parse_list(&read_file(&entry.path().join("cpulist"))?)? {
                    nodes.insert(cpu, node);
                }
            }
            Some(nodes)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    allowed
        .iter()
        .map(|&cpu| {
            let node = match &nodes {
                Some(nodes) => *nodes.get(&cpu).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("cpu {cpu} is in no NUMA node"),
                    )
                })?,
                None => 0,
            };
            let topology = root.join(format!("cpu/cpu{cpu}/topology"));
            let siblings = match read_file(&topology.join("core_cpus_list")) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    read_file(&topology.join("thread_siblings_list"))
                }
                read => read,
            }?;
            let core = parse_list(&siblings)?.into_iter().min().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: no cpus", topology.display()),
                )
            })?;
            Ok(Cpu { cpu, node, core })
        })
        .collect()
}

// Reads a file. Errors get the path attached.
#[cfg(any(target_os = "linux", test))]
fn read_file(path: &std::path::Path) -> io::Result<String> {
    std::fs::read_to_string(path)
        .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))
}

// Parses a sysfs CPU list (of the form `0-3,8-11`, possibly empty) into CPU numbers.
#[cfg(any(target_os = "linux", test))]
fn parse_list(list: &str) -> io::Result<Vec<usize>> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("cannot parse the cpu list {list:?}"),
        )
    };
    let number = |text: &str| text.parse::<usize>().map_err(|_| invalid());
    let mut cpus = Vec::new();
    for part in list.trim().split(',').filter(|part| !part.is_empty()) {
        match part.split_once('-') {
            Some((first, last)) => cpus.extend(number(first)?..=number(last)?),
            None => cpus.push(number(part)?),
        }
    }
    Ok(cpus)
}

/// The candidate CPUs, ascending. With one processor group this follows the process's affinity mask; with
/// several, it is the active processors of all groups (because the process's mask represents only one group).
#[cfg(windows)]
pub(crate) fn allowed() -> io::Result<Vec<usize>> {
    use windows_sys::Win32::System::Threading::{
        GetActiveProcessorGroupCount, GetCurrentProcess, GetProcessAffinityMask,
    };

    // SAFETY: the function takes no arguments and only returns a value.
    let groups = unsafe { GetActiveProcessorGroupCount() };
    if groups == 1 {
        let (mut process, mut system) = (0, 0);
        // SAFETY: GetCurrentProcess returns a pseudo handle to this process that need not be closed. The two
        // masks are writable usizes that live for the duration of this call.
        let ok = unsafe { GetProcessAffinityMask(GetCurrentProcess(), &mut process, &mut system) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        return Ok(bits(process as u64).collect());
    }
    let total = group_offsets().last().copied().unwrap_or(0);
    Ok((0..total).collect())
}

// The number of each group's first processor (the sum of the active processor counts of the preceding groups).
// The last value is the number of all active processors.
#[cfg(windows)]
fn group_offsets() -> Vec<usize> {
    use windows_sys::Win32::System::Threading::{
        GetActiveProcessorCount, GetActiveProcessorGroupCount,
    };

    // SAFETY: the function takes no arguments and only returns a value.
    let groups = unsafe { GetActiveProcessorGroupCount() };
    let mut offsets = vec![0];
    for group in 0..groups {
        // SAFETY: the function only returns a value. For a group that does not exist it returns 0.
        let count = unsafe { GetActiveProcessorCount(group) } as usize;
        offsets.push(offsets[offsets.len() - 1] + count);
    }
    offsets
}

// The indices of the bits set in the mask.
#[cfg(any(windows, test))]
fn bits(mask: u64) -> impl Iterator<Item = usize> {
    (0..u64::BITS as usize).filter(move |bit| mask >> bit & 1 != 0)
}

// Reads the node and core of each CPU in `allowed` with GetLogicalProcessorInformationEx.
#[cfg(windows)]
fn read(allowed: &[usize]) -> io::Result<Vec<Cpu>> {
    use std::ptr;
    use windows_sys::Win32::Foundation::ERROR_INSUFFICIENT_BUFFER;
    use windows_sys::Win32::System::SystemInformation::{
        GetLogicalProcessorInformationEx, RelationAll,
    };

    let mut length = 0u32;
    // SAFETY: called with no buffer and length 0, it only writes the needed length to length and fails with
    // ERROR_INSUFFICIENT_BUFFER.
    let ok = unsafe { GetLogicalProcessorInformationEx(RelationAll, ptr::null_mut(), &mut length) };
    let error = io::Error::last_os_error();
    if ok != 0 || error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
        return Err(error);
    }
    // Allocated as u64 so that the GROUP_AFFINITY inside each record sits on an 8-byte boundary.
    let mut buffer = vec![0u64; (length as usize).div_ceil(8)];
    // SAFETY: buffer is at least length bytes and lives for the duration of this call.
    let ok = unsafe {
        GetLogicalProcessorInformationEx(RelationAll, buffer.as_mut_ptr().cast(), &mut length)
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // Copies the u64 words into bytes exactly as they lie in memory.
    let records: Vec<u8> = buffer.iter().flat_map(|word| word.to_ne_bytes()).collect();
    let length = (length as usize).min(records.len());
    parse_records(&records[..length], &group_offsets(), allowed)
}

// The layout (byte offsets) of a SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX record on 64-bit Windows. The buffer
// the OS fills is not viewed as structs but read as bytes at these offsets. On Windows the const assertions below
// check at compile time that they match the definitions in windows-sys.
#[cfg(any(windows, test))]
mod layout {
    /// `Relationship` value: one physical core.
    pub(super) const RELATION_PROCESSOR_CORE: i32 = 0;
    /// `Relationship` value: one NUMA node.
    pub(super) const RELATION_NUMA_NODE: i32 = 1;
    /// `Relationship` value: one NUMA node (the form that holds the masks of all groups).
    pub(super) const RELATION_NUMA_NODE_EX: i32 = 6;
    /// The alignment of a record. A record's size is a multiple of this value.
    pub(super) const ALIGN: usize = 8;
    /// The size of a record's header (`Relationship: i32`, `Size: u32`). A body that differs per relationship
    /// follows it.
    pub(super) const HEADER: usize = 8;
    /// The offset of `NUMA_NODE_RELATIONSHIP::NodeNumber` (u32).
    pub(super) const NODE_NUMBER: usize = HEADER;
    /// The offset of `GroupCount` (u16) in `PROCESSOR_RELATIONSHIP` and `NUMA_NODE_RELATIONSHIP`.
    pub(super) const GROUP_COUNT: usize = HEADER + 22;
    /// The offset where the `GROUP_AFFINITY` array of both structs starts.
    pub(super) const GROUP_MASKS: usize = HEADER + 24;
    /// The size of `GROUP_AFFINITY` (`Mask: u64`, `Group: u16`, `Reserved: [u16; 3]`).
    pub(super) const GROUP_AFFINITY_SIZE: usize = 16;
    /// The offset of `GROUP_AFFINITY::Group`.
    pub(super) const GROUP: usize = 8;
}

#[cfg(windows)]
const _: () = {
    use layout::*;
    use std::mem::{align_of, offset_of, size_of};
    use windows_sys::Win32::System::SystemInformation::{
        RelationNumaNode, RelationNumaNodeEx, RelationProcessorCore, GROUP_AFFINITY,
        NUMA_NODE_RELATIONSHIP, PROCESSOR_RELATIONSHIP, SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX,
    };
    assert!(RelationProcessorCore == RELATION_PROCESSOR_CORE);
    assert!(RelationNumaNode == RELATION_NUMA_NODE);
    assert!(RelationNumaNodeEx == RELATION_NUMA_NODE_EX);
    assert!(align_of::<SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>() == ALIGN);
    assert!(offset_of!(SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX, Anonymous) == HEADER);
    assert!(offset_of!(NUMA_NODE_RELATIONSHIP, NodeNumber) == NODE_NUMBER - HEADER);
    assert!(offset_of!(NUMA_NODE_RELATIONSHIP, GroupCount) == GROUP_COUNT - HEADER);
    assert!(offset_of!(NUMA_NODE_RELATIONSHIP, Anonymous) == GROUP_MASKS - HEADER);
    assert!(offset_of!(PROCESSOR_RELATIONSHIP, GroupCount) == GROUP_COUNT - HEADER);
    assert!(offset_of!(PROCESSOR_RELATIONSHIP, GroupMask) == GROUP_MASKS - HEADER);
    assert!(size_of::<GROUP_AFFINITY>() == GROUP_AFFINITY_SIZE);
    assert!(offset_of!(GROUP_AFFINITY, Group) == GROUP);
};

/// Reads the records filled by `GetLogicalProcessorInformationEx(RelationAll)` (`records`, up to the length
/// returned) and determines the node and core of each CPU in `allowed`. `offsets[g]` is the number of the first
/// processor of group `g`.
///
/// Only core records and node records are used; other relationships are skipped. If a node record's
/// `GroupCount` is 0 (an OS older than Windows 10 20H2), it is taken to have one mask. If a record is cut off,
/// its size is not a multiple of the alignment, the mask array runs past the record, or a CPU in `allowed` is in
/// no core or no node, the result is `InvalidData`.
#[cfg(any(windows, test))]
fn parse_records(records: &[u8], offsets: &[usize], allowed: &[usize]) -> io::Result<Vec<Cpu>> {
    use layout::*;

    let invalid = |what: &str, offset: usize| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("GetLogicalProcessorInformationEx returned {what} at byte {offset}"),
        )
    };
    let u16_at = |bytes: &[u8], at: usize| u16::from_le_bytes([bytes[at], bytes[at + 1]]);
    let u32_at = |bytes: &[u8], at: usize| {
        u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
    };
    // CPU number -> core, CPU number -> node.
    let mut cores = BTreeMap::new();
    let mut nodes = BTreeMap::new();
    let mut offset = 0;
    while offset < records.len() {
        let rest = &records[offset..];
        if rest.len() < HEADER {
            return Err(invalid("a truncated record", offset));
        }
        let relationship = u32_at(rest, 0) as i32;
        let size = u32_at(rest, 4) as usize;
        if size < HEADER || !size.is_multiple_of(ALIGN) || size > rest.len() {
            return Err(invalid(&format!("a record of {size} bytes"), offset));
        }
        let record = &rest[..size];
        let start = offset;
        offset += size;
        let is_node = match relationship {
            RELATION_PROCESSOR_CORE => false,
            RELATION_NUMA_NODE | RELATION_NUMA_NODE_EX => true,
            _ => continue,
        };
        if record.len() < GROUP_MASKS {
            return Err(invalid("a record too short for its relationship", start));
        }
        let count = usize::from(u16_at(record, GROUP_COUNT)).max(1);
        let end = GROUP_MASKS + count * GROUP_AFFINITY_SIZE;
        if end > record.len() {
            return Err(invalid("group masks beyond the record", start));
        }
        let mut cpus = Vec::new();
        let (masks, _) = record[GROUP_MASKS..end].as_chunks::<GROUP_AFFINITY_SIZE>();
        for mask in masks {
            let bits_set = u64::from_le_bytes(mask[..8].try_into().expect("8 bytes"));
            if let Some(&first) = offsets.get(usize::from(u16_at(&mask[..], GROUP))) {
                cpus.extend(bits(bits_set).map(|bit| first + bit));
            }
        }
        if is_node {
            let node = u32_at(record, NODE_NUMBER) as usize;
            nodes.extend(cpus.iter().map(|&cpu| (cpu, node)));
        } else if let Some(&core) = cpus.iter().min() {
            cores.extend(cpus.iter().map(|&cpu| (cpu, core)));
        }
    }
    allowed
        .iter()
        .map(|&cpu| match (nodes.get(&cpu), cores.get(&cpu)) {
            (Some(&node), Some(&core)) => Ok(Cpu { cpu, node, core }),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("cpu {cpu} is missing from GetLogicalProcessorInformationEx"),
            )),
        })
        .collect()
}

/// An OS whose CPU layout cannot be read. Always returns `Unsupported`.
#[cfg(not(any(target_os = "linux", windows)))]
pub(crate) fn allowed() -> io::Result<Vec<usize>> {
    Err(unsupported())
}

#[cfg(not(any(target_os = "linux", windows)))]
pub(crate) fn ordered(_allowed: &[usize], _numa: Numa) -> io::Result<Vec<usize>> {
    Err(unsupported())
}

#[cfg(not(any(target_os = "linux", windows)))]
fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "reading the CPU topology is not supported on this OS",
    )
}

#[cfg(test)]
mod tests {
    use super::layout::*;
    use super::{order, parse_list, parse_records, read_sysfs, Cpu};
    use crate::builder::Numa;
    use std::fs;
    use std::io;
    use std::path::{Path, PathBuf};

    fn cpu(cpu: usize, node: usize, core: usize) -> Cpu {
        Cpu { cpu, node, core }
    }

    // Builds one GetLogicalProcessorInformationEx record in the 64-bit Windows layout. `masks` are (group, mask)
    // pairs, and `group_count` is the GroupCount to write into the record.
    fn record(relationship: i32, node: u32, group_count: u16, masks: &[(u16, u64)]) -> Vec<u8> {
        let mut bytes = vec![0; GROUP_MASKS + masks.len() * GROUP_AFFINITY_SIZE];
        let size = bytes.len() as u32;
        bytes[..4].copy_from_slice(&relationship.to_le_bytes());
        bytes[4..8].copy_from_slice(&size.to_le_bytes());
        bytes[NODE_NUMBER..NODE_NUMBER + 4].copy_from_slice(&node.to_le_bytes());
        bytes[GROUP_COUNT..GROUP_COUNT + 2].copy_from_slice(&group_count.to_le_bytes());
        for (index, &(group, mask)) in masks.iter().enumerate() {
            let at = GROUP_MASKS + index * GROUP_AFFINITY_SIZE;
            bytes[at..at + 8].copy_from_slice(&mask.to_le_bytes());
            bytes[at + GROUP..at + GROUP + 2].copy_from_slice(&group.to_le_bytes());
        }
        bytes
    }

    fn core(group: u16, mask: u64) -> Vec<u8> {
        record(RELATION_PROCESSOR_CORE, 0, 1, &[(group, mask)])
    }

    // Two groups (4 processors each), two processors per core.
    fn two_group_cores() -> Vec<u8> {
        [
            core(0, 0b0011),
            core(0, 0b1100),
            core(1, 0b0011),
            core(1, 0b1100),
        ]
        .concat()
    }

    fn assert_invalid(result: io::Result<Vec<Cpu>>) {
        let error = result.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    }

    #[test]
    fn windows_records_with_a_node_over_two_groups_are_read() {
        let records = [
            two_group_cores(),
            // Node 0 is all of group 0 and the first two of group 1; node 1 is the last two of group 1.
            record(RELATION_NUMA_NODE, 0, 2, &[(0, 0b1111), (1, 0b0011)]),
            record(RELATION_NUMA_NODE, 1, 1, &[(1, 0b1100)]),
            // Caches (2) and unknown relationships are skipped.
            record(2, 0, 1, &[(0, 0b1111)]),
            record(99, 7, 1, &[(1, 0b1111)]),
        ]
        .concat();
        let read = parse_records(&records, &[0, 4, 8], &[0, 1, 2, 3, 4, 5, 6, 7]).unwrap();
        assert_eq!(
            read,
            [
                cpu(0, 0, 0),
                cpu(1, 0, 0),
                cpu(2, 0, 2),
                cpu(3, 0, 2),
                cpu(4, 0, 4),
                cpu(5, 0, 4),
                cpu(6, 1, 6),
                cpu(7, 1, 6),
            ]
        );
    }

    #[test]
    fn windows_node_with_group_count_zero_has_one_mask() {
        let records = [
            core(0, 0b11),
            record(RELATION_NUMA_NODE, 3, 0, &[(0, 0b11)]),
        ]
        .concat();
        assert_eq!(
            parse_records(&records, &[0, 2], &[0, 1]).unwrap(),
            [cpu(0, 3, 0), cpu(1, 3, 0)]
        );
    }

    #[test]
    fn malformed_windows_records_are_rejected() {
        let node = record(RELATION_NUMA_NODE, 0, 2, &[(0, 0b1111), (1, 0b1111)]);
        let records = [two_group_cores(), node.clone()].concat();
        let allowed = [0, 1, 2, 3, 4, 5, 6, 7];
        let offsets = [0, 4, 8];
        assert!(parse_records(&records, &offsets, &allowed).is_ok());
        // Cut-off records: only the header of the last record remains, or it is shorter than Size.
        let cut = records.len() - node.len();
        assert_invalid(parse_records(&records[..cut + 4], &offsets, &allowed));
        assert_invalid(parse_records(
            &records[..records.len() - 8],
            &offsets,
            &allowed,
        ));
        // The size is not a multiple of the alignment (8).
        let mut odd = records.clone();
        odd[cut + 4..cut + 8].copy_from_slice(&(node.len() as u32 - 4).to_le_bytes());
        assert_invalid(parse_records(&odd[..records.len() - 4], &offsets, &allowed));
        // GroupCount is larger than the number of masks in the record.
        let mut over = records.clone();
        over[cut + GROUP_COUNT..cut + GROUP_COUNT + 2].copy_from_slice(&3u16.to_le_bytes());
        assert_invalid(parse_records(&over, &offsets, &allowed));
        // A CPU in no node or no core.
        assert_invalid(parse_records(&records, &offsets, &[0, 8]));
        assert_invalid(parse_records(&two_group_cores(), &offsets, &[0]));
    }

    // Number of nodes × cores per node × 2 hyperthreads per core. As on Linux, the first hyperthreads are
    // numbered first: the CPUs of core c are c and c + the total number of cores.
    fn two_way(nodes: usize, cores_per_node: usize) -> Vec<Cpu> {
        let cores = nodes * cores_per_node;
        (0..cores)
            .flat_map(|core| [core, core + cores])
            .map(|number| cpu(number, (number % cores) / cores_per_node, number % cores))
            .collect()
    }

    fn all(topology: &[Cpu]) -> Vec<usize> {
        let mut cpus: Vec<usize> = topology.iter().map(|cpu| cpu.cpu).collect();
        cpus.sort_unstable();
        cpus
    }

    #[test]
    fn one_node_without_hyperthreads_is_in_cpu_order() {
        let topology = [cpu(2, 0, 2), cpu(0, 0, 0), cpu(3, 0, 3), cpu(1, 0, 1)];
        for numa in [Numa::Fill, Numa::Interleave] {
            assert_eq!(order(&topology, &all(&topology), numa), [0, 1, 2, 3]);
        }
    }

    #[test]
    fn hyperthread_siblings_come_after_one_cpu_per_core() {
        // A machine where the hyperthreads of one core get adjacent numbers, as on Windows.
        let topology: Vec<Cpu> = (0..6)
            .map(|number| cpu(number, 0, number / 2 * 2))
            .collect();
        for numa in [Numa::Fill, Numa::Interleave] {
            assert_eq!(order(&topology, &all(&topology), numa), [0, 2, 4, 1, 3, 5]);
        }
    }

    #[test]
    fn fill_uses_nodes_one_after_another() {
        let topology = two_way(2, 4);
        assert_eq!(
            order(&topology, &all(&topology), Numa::Fill),
            [0, 1, 2, 3, 8, 9, 10, 11, 4, 5, 6, 7, 12, 13, 14, 15]
        );
    }

    #[test]
    fn interleave_takes_one_cpu_from_each_node_in_turn() {
        let topology = two_way(2, 4);
        assert_eq!(
            order(&topology, &all(&topology), Numa::Interleave),
            [0, 4, 1, 5, 2, 6, 3, 7, 8, 12, 9, 13, 10, 14, 11, 15]
        );
    }

    #[test]
    fn interleave_skips_an_exhausted_node() {
        let topology = [
            cpu(0, 0, 0),
            cpu(1, 0, 1),
            cpu(2, 0, 2),
            cpu(3, 0, 3),
            cpu(4, 1, 4),
            cpu(5, 1, 5),
        ];
        let allowed = all(&topology);
        assert_eq!(
            order(&topology, &allowed, Numa::Interleave),
            [0, 4, 1, 5, 2, 3]
        );
        assert_eq!(order(&topology, &allowed, Numa::Fill), [0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn cpus_outside_the_allowed_set_are_never_picked() {
        // Cores 0..4; the CPUs of core c are c and c + 4. Cores 0 and 3 lack their first hyperthread, and core 2
        // lacks its second.
        let topology = two_way(1, 4);
        let allowed = [1, 2, 4, 5, 7];
        // The smallest remaining CPU of each core (4, 1, 2, 7 in core order), then the remaining hyperthread 5.
        assert_eq!(order(&topology, &allowed, Numa::Fill), [4, 1, 2, 7, 5]);
        assert_eq!(
            order(&topology, &allowed, Numa::Interleave),
            [4, 1, 2, 7, 5]
        );
        // If another node is left out entirely, that node is as good as absent.
        let topology = two_way(2, 2);
        assert_eq!(
            order(&topology, &[0, 1, 4, 5], Numa::Interleave),
            [0, 1, 4, 5]
        );
    }

    #[test]
    fn cpu_lists_are_parsed() {
        assert_eq!(parse_list("0-3,8-9,12\n").unwrap(), [0, 1, 2, 3, 8, 9, 12]);
        assert_eq!(parse_list("5").unwrap(), [5]);
        assert_eq!(parse_list("\n").unwrap(), Vec::<usize>::new());
        assert!(parse_list("0-x").is_err());
    }

    // A temporary directory of its own for each test. Removed when dropped.
    struct Root(PathBuf);

    impl Root {
        fn new(name: &str) -> Root {
            let path = std::env::temp_dir().join(format!("corgio-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            Root(path)
        }

        fn write(&self, file: &str, contents: &str) {
            let path = self.0.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, contents).unwrap();
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn sysfs_nodes_and_cores_are_read() {
        let root = Root::new("sysfs-numa");
        // Node 0: cores 0, 1 (CPUs 0, 1, 4, 5). Node 1: cores 2, 3 (CPUs 2, 3, 6, 7). The CPUs of core c are c and
        // c + 4.
        root.write("node/node0/cpulist", "0-1,4-5\n");
        root.write("node/node1/cpulist", "2-3,6-7\n");
        root.write("node/online", "0-1\n");
        root.write("node/power/autosuspend_delay_ms", "0\n");
        for number in 0..8 {
            let core = number % 4;
            let file = if number == 6 {
                // Old kernels have only thread_siblings_list instead of core_cpus_list.
                "thread_siblings_list"
            } else {
                "core_cpus_list"
            };
            root.write(
                &format!("cpu/cpu{number}/topology/{file}"),
                &format!("{core},{}\n", core + 4),
            );
        }
        let read = read_sysfs(root.path(), &[0, 1, 2, 3, 5, 6]).unwrap();
        assert_eq!(
            read,
            [
                cpu(0, 0, 0),
                cpu(1, 0, 1),
                cpu(2, 1, 2),
                cpu(3, 1, 3),
                cpu(5, 0, 1),
                cpu(6, 1, 2),
            ]
        );
    }

    #[test]
    fn sysfs_without_nodes_puts_every_cpu_in_node_zero() {
        let root = Root::new("sysfs-flat");
        root.write("cpu/cpu0/topology/core_cpus_list", "0-1\n");
        root.write("cpu/cpu1/topology/core_cpus_list", "0-1\n");
        assert_eq!(
            read_sysfs(root.path(), &[0, 1]).unwrap(),
            [cpu(0, 0, 0), cpu(1, 0, 0)]
        );
        // A CPU with no file to read is an error.
        let error = read_sysfs(root.path(), &[0, 2]).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
    }
}
