//! 장비의 CPU 배치(NUMA 노드와 물리 코어)를 읽고, 자동 배치([`Placement::Auto`](crate::Placement::Auto))가
//! 스레드에 줄 CPU의 순서를 정한다.
//!
//! 후보 CPU 집합은 OS의 시스템 콜(Linux의 `sched_getaffinity`, Windows의 `GetProcessAffinityMask`)로,
//! Windows의 코어와 NUMA 노드는 `GetLogicalProcessorInformationEx`로만 읽을 수 있다. 표준 라이브러리에도
//! `mio`에도 그 안전한 감싸개가 없어 이 모듈도 [`affinity`](crate::affinity)처럼 `unsafe`를 쓴다(OS 호출에만
//! 쓰고, OS가 채운 버퍼는 바이트로 읽는다). 밖으로는 안전한 함수 [`allowed`]와 [`ordered`]만 내놓는다.

#![allow(unsafe_code)]

use crate::builder::Numa;
#[cfg(any(target_os = "linux", windows, test))]
use std::collections::BTreeMap;
use std::io;

/// 논리 CPU 하나가 놓인 자리.
#[cfg(any(target_os = "linux", windows, test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cpu {
    /// 논리 CPU 번호. 매기는 법은 [`Placement`](crate::Placement)에 적혀 있다.
    cpu: usize,
    /// NUMA 노드 번호.
    node: usize,
    /// 이 CPU가 든 물리 코어를 가리키는 값: 그 코어의 논리 CPU(하이퍼스레드) 가운데 가장 작은 번호.
    /// 장비 전체에서 코어마다 다르고, 코어의 순서도 이 값의 순서다.
    core: usize,
}

/// 이 프로세스가 돌 수 있는 CPU를 읽어 [`Numa`]에 따라 늘어놓는다. i번 스레드는 i번째 CPU를 받는다.
/// `allowed`는 [`allowed`]가 돌려준 목록이고, 돌려주는 목록은 그 CPU들을 하나씩 모두 담는다.
///
/// CPU 배치를 읽지 못하면(파일이 없거나, 이 OS가 지원하지 않으면) 그 오류를 돌려준다.
#[cfg(any(target_os = "linux", windows))]
pub(crate) fn ordered(allowed: &[usize], numa: Numa) -> io::Result<Vec<usize>> {
    Ok(order(&read(allowed)?, allowed, numa))
}

/// `topology`에서 `allowed`(오름차순)에 든 CPU만 골라 늘어놓는다.
///
/// 노드 안에서는 물리 코어마다 CPU를 하나씩(코어에서 가장 작은 번호, 코어는 오름차순) 먼저 놓고, 남은
/// 하이퍼스레드를 그 뒤에 같은 방식으로 놓는다. [`Numa::Fill`]은 노드를 오름차순으로 하나씩 다 채우고,
/// [`Numa::Interleave`]는 노드를 돌아가며 하나씩 꺼내되 다 쓴 노드는 건너뛴다.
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

// 한 노드의 CPU를 (코어 안에서 몇 번째 하이퍼스레드인가, 코어) 순으로 늘어놓는다.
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

/// 부른 스레드가 돌 수 있는 CPU들, 오름차순. `taskset`과 cgroup의 cpuset이 줄인 집합을 따른다. 따로
/// 고정하지 않은 스레드는 프로세스의 것을 그대로 물려받는다.
#[cfg(target_os = "linux")]
pub(crate) fn allowed() -> io::Result<Vec<usize>> {
    // 커널이 다루는 CPU 수보다 작은 집합을 주면 EINVAL이므로, cpu_set_t의 크기(1024개)에서 시작해 두
    // 배씩 키운다. 그래도 모자라면 그 EINVAL을 돌려준다.
    const MAX_CPUS: usize = 1 << 16;
    const WORD_BITS: usize = libc::c_ulong::BITS as usize;
    let mut cpus = libc::CPU_SETSIZE as usize;
    loop {
        let mut set: Vec<libc::c_ulong> = vec![0; cpus / WORD_BITS];
        // SAFETY: set은 넘기는 크기(바이트)만큼 살아 있는 버퍼이고, 커널은 거기에 쓰기만 한다. CPU 집합은
        // c_ulong 배열의 비트이므로 정렬도 맞다. pid 0은 부른 스레드다.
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

// `allowed`의 CPU마다 sysfs에서 노드와 코어를 읽는다.
#[cfg(target_os = "linux")]
fn read(allowed: &[usize]) -> io::Result<Vec<Cpu>> {
    read_sysfs(std::path::Path::new("/sys/devices/system"), allowed)
}

/// `root`(보통 `/sys/devices/system`) 밑의 sysfs 파일에서 `allowed`의 CPU마다 노드와 코어를 읽는다.
///
/// 노드는 `node/node*/cpulist`에서 읽고, `node` 디렉터리가 없으면(NUMA를 끄고 빌드한 커널) 모두 노드
/// 0이다. 코어는 `cpu/cpuN/topology/core_cpus_list`(없으면 옛 이름 `thread_siblings_list`)에 적힌 같은 코어의
/// CPU들 가운데 가장 작은 번호다.
#[cfg(any(target_os = "linux", test))]
fn read_sysfs(root: &std::path::Path, allowed: &[usize]) -> io::Result<Vec<Cpu>> {
    use std::fs;

    // CPU 번호 -> 노드 번호. NUMA 노드가 없는 커널이면 None.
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

// 파일을 읽는다. 오류에는 그 경로를 붙인다.
#[cfg(any(target_os = "linux", test))]
fn read_file(path: &std::path::Path) -> io::Result<String> {
    std::fs::read_to_string(path)
        .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))
}

// sysfs의 CPU 목록(`0-3,8-11` 꼴, 비어 있을 수 있다)을 CPU 번호들로 푼다.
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

/// 후보 CPU들, 오름차순. 프로세서 그룹이 하나면 프로세스의 친화도 마스크를 따르고, 여럿이면 모든 그룹의
/// 활성 프로세서다(프로세스의 마스크는 그룹 하나만 나타내기 때문이다).
#[cfg(windows)]
pub(crate) fn allowed() -> io::Result<Vec<usize>> {
    use windows_sys::Win32::System::Threading::{
        GetActiveProcessorGroupCount, GetCurrentProcess, GetProcessAffinityMask,
    };

    // SAFETY: 인자가 없고 값만 돌려주는 함수다.
    let groups = unsafe { GetActiveProcessorGroupCount() };
    if groups == 1 {
        let (mut process, mut system) = (0, 0);
        // SAFETY: GetCurrentProcess는 이 프로세스를 가리키는 의사 핸들을 돌려주고 닫을 필요가 없다. 두
        // 마스크는 이 호출 동안 살아 있는 쓸 수 있는 usize다.
        let ok = unsafe { GetProcessAffinityMask(GetCurrentProcess(), &mut process, &mut system) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        return Ok(bits(process as u64).collect());
    }
    let total = group_offsets().last().copied().unwrap_or(0);
    Ok((0..total).collect())
}

// 그룹마다 첫 프로세서의 번호(앞선 그룹들의 활성 프로세서 수의 합). 마지막 값은 모든 활성 프로세서의 수다.
#[cfg(windows)]
fn group_offsets() -> Vec<usize> {
    use windows_sys::Win32::System::Threading::{
        GetActiveProcessorCount, GetActiveProcessorGroupCount,
    };

    // SAFETY: 인자가 없고 값만 돌려주는 함수다.
    let groups = unsafe { GetActiveProcessorGroupCount() };
    let mut offsets = vec![0];
    for group in 0..groups {
        // SAFETY: 값만 돌려주는 함수다. 없는 그룹이면 0을 돌려준다.
        let count = unsafe { GetActiveProcessorCount(group) } as usize;
        offsets.push(offsets[offsets.len() - 1] + count);
    }
    offsets
}

// 마스크에서 켜진 비트의 번호들.
#[cfg(any(windows, test))]
fn bits(mask: u64) -> impl Iterator<Item = usize> {
    (0..u64::BITS as usize).filter(move |bit| mask >> bit & 1 != 0)
}

// `allowed`의 CPU마다 GetLogicalProcessorInformationEx로 노드와 코어를 읽는다.
#[cfg(windows)]
fn read(allowed: &[usize]) -> io::Result<Vec<Cpu>> {
    use std::ptr;
    use windows_sys::Win32::Foundation::ERROR_INSUFFICIENT_BUFFER;
    use windows_sys::Win32::System::SystemInformation::{
        GetLogicalProcessorInformationEx, RelationAll,
    };

    let mut length = 0u32;
    // SAFETY: 버퍼 없이 길이 0으로 부르면 필요한 길이만 length에 적고 ERROR_INSUFFICIENT_BUFFER로 실패한다.
    let ok = unsafe { GetLogicalProcessorInformationEx(RelationAll, ptr::null_mut(), &mut length) };
    let error = io::Error::last_os_error();
    if ok != 0 || error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
        return Err(error);
    }
    // 기록 안의 GROUP_AFFINITY가 8바이트 경계에 놓이도록 u64로 잡는다.
    let mut buffer = vec![0u64; (length as usize).div_ceil(8)];
    // SAFETY: buffer는 length바이트 이상이고 이 호출 동안 살아 있다.
    let ok = unsafe {
        GetLogicalProcessorInformationEx(RelationAll, buffer.as_mut_ptr().cast(), &mut length)
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    // u64 낱말들을 메모리에 놓인 그대로의 바이트로 옮긴다.
    let records: Vec<u8> = buffer.iter().flat_map(|word| word.to_ne_bytes()).collect();
    let length = (length as usize).min(records.len());
    parse_records(&records[..length], &group_offsets(), allowed)
}

// 64비트 Windows에서 SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX 기록의 배치(바이트 자리). OS가 채운 버퍼를
// 구조체로 보지 않고 이 자리에서 바이트로 읽는다. Windows에서는 아래 const 단언이 windows-sys의 정의와
// 맞는지 컴파일할 때 확인한다.
#[cfg(any(windows, test))]
mod layout {
    /// `Relationship` 값: 물리 코어 하나.
    pub(super) const RELATION_PROCESSOR_CORE: i32 = 0;
    /// `Relationship` 값: NUMA 노드 하나.
    pub(super) const RELATION_NUMA_NODE: i32 = 1;
    /// `Relationship` 값: NUMA 노드 하나(모든 그룹의 마스크를 담는 형식).
    pub(super) const RELATION_NUMA_NODE_EX: i32 = 6;
    /// 기록의 정렬. 기록의 크기는 이 값의 배수다.
    pub(super) const ALIGN: usize = 8;
    /// 기록의 머리(`Relationship: i32`, `Size: u32`)의 크기. 그 뒤에 관계마다 다른 몸이 온다.
    pub(super) const HEADER: usize = 8;
    /// `NUMA_NODE_RELATIONSHIP::NodeNumber`(u32)의 자리.
    pub(super) const NODE_NUMBER: usize = HEADER;
    /// `PROCESSOR_RELATIONSHIP`과 `NUMA_NODE_RELATIONSHIP`의 `GroupCount`(u16)의 자리.
    pub(super) const GROUP_COUNT: usize = HEADER + 22;
    /// 두 구조체의 `GROUP_AFFINITY` 배열이 시작하는 자리.
    pub(super) const GROUP_MASKS: usize = HEADER + 24;
    /// `GROUP_AFFINITY`(`Mask: u64`, `Group: u16`, `Reserved: [u16; 3]`)의 크기.
    pub(super) const GROUP_AFFINITY_SIZE: usize = 16;
    /// `GROUP_AFFINITY::Group`의 자리.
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

/// `GetLogicalProcessorInformationEx(RelationAll)`이 채운 기록들(`records`, 받은 길이만큼)을 읽어 `allowed`의
/// CPU마다 노드와 코어를 정한다. `offsets[g]`는 그룹 `g`의 첫 프로세서 번호다.
///
/// 코어 기록과 노드 기록만 쓰고 다른 관계는 건너뛴다. 노드 기록의 `GroupCount`가 0이면(Windows 10
/// 20H2보다 오래된 OS) 마스크가 하나 있는 것으로 본다. 기록이 잘렸거나, 크기가 정렬의 배수가 아니거나,
/// 마스크 배열이 기록을 넘거나, `allowed`의 CPU가 코어나 노드에 없으면 `InvalidData`다.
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
    // CPU 번호 -> 코어, CPU 번호 -> 노드.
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

/// CPU 배치를 읽지 못하는 OS. 언제나 `Unsupported`를 돌려준다.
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

    // GetLogicalProcessorInformationEx의 기록 하나를 64비트 Windows의 배치대로 만든다. `masks`는 (그룹,
    // 마스크)들이고, `group_count`는 기록에 적을 GroupCount다.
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

    // 그룹 두 개(각 4개 프로세서), 코어는 프로세서 둘씩.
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
            // 노드 0은 그룹 0 전체와 그룹 1의 앞 둘, 노드 1은 그룹 1의 뒤 둘.
            record(RELATION_NUMA_NODE, 0, 2, &[(0, 0b1111), (1, 0b0011)]),
            record(RELATION_NUMA_NODE, 1, 1, &[(1, 0b1100)]),
            // 캐시(2)와 알 수 없는 관계는 건너뛴다.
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
        // 잘린 기록: 마지막 기록의 머리만 남았거나, Size보다 짧다.
        let cut = records.len() - node.len();
        assert_invalid(parse_records(&records[..cut + 4], &offsets, &allowed));
        assert_invalid(parse_records(
            &records[..records.len() - 8],
            &offsets,
            &allowed,
        ));
        // 크기가 정렬(8)의 배수가 아니다.
        let mut odd = records.clone();
        odd[cut + 4..cut + 8].copy_from_slice(&(node.len() as u32 - 4).to_le_bytes());
        assert_invalid(parse_records(&odd[..records.len() - 4], &offsets, &allowed));
        // GroupCount가 기록에 든 마스크보다 많다.
        let mut over = records.clone();
        over[cut + GROUP_COUNT..cut + GROUP_COUNT + 2].copy_from_slice(&3u16.to_le_bytes());
        assert_invalid(parse_records(&over, &offsets, &allowed));
        // 노드나 코어에 없는 CPU.
        assert_invalid(parse_records(&records, &offsets, &[0, 8]));
        assert_invalid(parse_records(&two_group_cores(), &offsets, &[0]));
    }

    // 노드 수 × 노드마다 코어 수 × 코어마다 하이퍼스레드 2개. Linux처럼 첫 하이퍼스레드들에 먼저 번호를
    // 매긴다: 코어 c의 CPU는 c와 c + 코어 총수다.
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
        // Windows처럼 한 코어의 하이퍼스레드가 이웃한 번호를 받는 장비.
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
        // 코어 0..4, 코어 c의 CPU는 c와 c + 4. 코어 0과 코어 3은 첫 하이퍼스레드가, 코어 2는 둘째가 빠졌다.
        let topology = two_way(1, 4);
        let allowed = [1, 2, 4, 5, 7];
        // 코어마다 남은 가장 작은 CPU(코어 순서로 4, 1, 2, 7) 다음에 남은 하이퍼스레드 5.
        assert_eq!(order(&topology, &allowed, Numa::Fill), [4, 1, 2, 7, 5]);
        assert_eq!(
            order(&topology, &allowed, Numa::Interleave),
            [4, 1, 2, 7, 5]
        );
        // 다른 노드가 통째로 빠지면 그 노드는 없는 셈이다.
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

    // 테스트마다 따로 쓰는 임시 디렉터리. 버릴 때 지운다.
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
        // 노드 0: 코어 0, 1(CPU 0, 1, 4, 5). 노드 1: 코어 2, 3(CPU 2, 3, 6, 7). 코어 c의 CPU는 c와 c + 4.
        root.write("node/node0/cpulist", "0-1,4-5\n");
        root.write("node/node1/cpulist", "2-3,6-7\n");
        root.write("node/online", "0-1\n");
        root.write("node/power/autosuspend_delay_ms", "0\n");
        for number in 0..8 {
            let core = number % 4;
            let file = if number == 6 {
                // 옛 커널은 core_cpus_list 대신 thread_siblings_list만 둔다.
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
        // 읽을 파일이 없는 CPU가 있으면 오류다.
        let error = read_sysfs(root.path(), &[0, 2]).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
    }
}
