//! 태스크의 그룹과 몫.

use crate::rt::executor;
use std::io;

/// 스레드의 시간을 몫에 따라 나눠 갖는 태스크의 묶음을 가리키는 번호.
///
/// `corgio`의 그룹([`Group`](crate::Group))을 태스크에 쓰는 것이다. [`create_group`]으로 몫을 주어 만들고,
/// [`spawn_in`](crate::rt::spawn_in)으로 태스크를 그 그룹에 넣는다. 그 태스크가
/// [`spawn`](crate::rt::spawn)으로 만든 태스크도 같은 그룹에 든다. 태스크가 도는 시간과, 그 태스크가
/// 기다리는 소켓의 준비 이벤트를 받는 시간이 그 그룹의 것으로 셈해진다. 여러 그룹에 돌 태스크가 있으면
/// 스레드의 시간이 몫에 비례해 나뉘고, 돌 태스크가 있는 그룹이 하나뿐이면 그 그룹이 다 쓴다. 무엇을
/// 약속하는지는 [`Group`](crate::Group)에 적혀 있다.
///
/// # 스레드마다 따로 만든다
///
/// 그룹은 그것을 만든 스레드의 것이다. 여러 스레드에서 같은 몫으로 나누려면 스레드마다(시작 함수가
/// 스레드마다 불릴 때) 따로 만든다. 다른 스레드에서 만든 그룹을 [`spawn_in`](crate::rt::spawn_in)에 주면
/// 패닉한다. 기본 그룹([`Group::default`])만은 모든 스레드에서 같은 번호다.
///
/// # 기본 그룹
///
/// [`Group::default`]는 스레드마다 처음부터 있는 그룹이고 몫은 [`DEFAULT_SHARE`](crate::DEFAULT_SHARE)다. 스레드의
/// 시작 함수가 돌려준 태스크와, 그룹을 정하지 않고 만든 태스크가 여기에 든다.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Group {
    pub(crate) index: u32,
    // 이 그룹을 만든 실행기의 번호. 기본 그룹은 어느 스레드에서나 같으므로 0이다.
    pub(crate) executor: u64,
}

impl Default for Group {
    /// 기본 그룹.
    fn default() -> Group {
        Group {
            index: 0,
            executor: 0,
        }
    }
}

/// 몫이 `share`인 그룹을 이 스레드에 만든다. 몫은 1부터 [`MAX_SHARE`](crate::MAX_SHARE)까지의 정수이고, 다른
/// 그룹의 몫과 견준 비율만 뜻이 있다([`Context::create_group`](crate::Context::create_group)).
///
/// 그룹은 이 스레드에서만 쓸 수 있다([`Group`]). 이 층에는 그룹을 없애거나 몫을 바꾸는 길이 아직
/// 없으므로, 연결마다가 아니라 스레드가 시작할 때 필요한 만큼만 만든다.
///
/// # Errors
///
/// 몫이 범위 밖이면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려주고 그룹을 만들지 않는다.
///
/// # Panics
///
/// 런타임의 스레드가 아닌 곳에서 부르면 패닉한다.
pub fn create_group(share: u32) -> io::Result<Group> {
    executor::current().create_group(share)
}
