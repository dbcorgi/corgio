//! 등록한 소스가 받을 준비 이벤트의 종류: [`Interest`].

use std::ops::BitOr;

/// 등록한 소스가 받을 준비 이벤트의 종류. [`Context::register`](crate::Context::register)에 준다.
///
/// 읽기([`READABLE`](Interest::READABLE)), 쓰기([`WRITABLE`](Interest::WRITABLE)), 또는 둘을 `|`로 합친
/// 것이다. 아무 방향도 없는 값은 만들 수 없다.
///
/// ```
/// use corgio::Interest;
///
/// let both = Interest::READABLE | Interest::WRITABLE;
/// assert!(both.is_readable() && both.is_writable());
/// assert!(!Interest::READABLE.is_writable());
/// ```
// `mio`의 값을 감싼다. `mio`를 공개 API에 드러내지 않으려는 것이다(tokio의 `Interest`와 같다).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interest(mio::Interest);

impl Interest {
    /// 읽기 이벤트를 받는다.
    pub const READABLE: Interest = Interest(mio::Interest::READABLE);

    /// 쓰기 이벤트를 받는다.
    pub const WRITABLE: Interest = Interest(mio::Interest::WRITABLE);

    /// 읽기 이벤트를 받는다.
    pub const fn is_readable(self) -> bool {
        self.0.is_readable()
    }

    /// 쓰기 이벤트를 받는다.
    pub const fn is_writable(self) -> bool {
        self.0.is_writable()
    }

    /// `mio`의 값. 크레이트 안에서만 쓴다.
    pub(crate) fn to_mio(self) -> mio::Interest {
        self.0
    }
}

impl BitOr for Interest {
    type Output = Interest;

    /// 두 종류를 합친다.
    fn bitor(self, other: Interest) -> Interest {
        Interest(self.0 | other.0)
    }
}
