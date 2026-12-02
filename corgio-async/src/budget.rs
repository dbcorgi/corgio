//! 협조 예산: 태스크 하나가 한 번의 poll에서 소켓으로 옮길 수 있는 바이트 수.
//!
//! 실행기는 태스크를 poll하기 직전에 예산을 `corgio`의 차례 예산
//! ([`Builder::turn_budget`](corgio::Builder::turn_budget))으로 다시 채운다. 소켓 연산은 읽거나 쓴
//! 바이트만큼 예산을 깎고, 예산이 0이면 시스템 콜을 하지 않고 자기 태스크를 깨운 뒤 `Pending`을
//! 돌려준다. 그래서 읽을 것이 끊이지 않는 태스크도 예산만큼 옮기고 나면 같은 스레드의 다른 태스크에
//! 차례를 넘긴다. tokio의 협조 예산(연산 128번)과 같은 구실이고, 단위만 바이트다.
//!
//! 값은 스레드마다 하나다. 태스크는 한 스레드에서 한 번에 하나만 돌기 때문이다.
//!
//! 태스크를 poll하는 동안이 아니면 예산은 없다(한도가 없다). 그래서 런타임의 태스크 밖에서 poll되는
//! future(예: 다른 실행기에서 기다리는 채널의 `recv`)는 차례를 넘기려다 영영 기다리지 않는다.

use std::cell::Cell;

thread_local! {
    // 지금 poll하는 태스크에 남은 예산. 태스크를 poll하는 동안이 아니면 `None`이다.
    static BUDGET: Cell<Option<usize>> = const { Cell::new(None) };
}

/// 다음 태스크가 쓸 예산을 채운다. 실행기가 태스크를 poll하기 직전에 부른다.
pub(crate) fn refill(bytes: usize) {
    BUDGET.set(Some(bytes));
}

/// 태스크의 poll이 끝났다. 이 뒤로는 한도가 없다.
pub(crate) fn clear() {
    BUDGET.set(None);
}

/// 지금 도는 태스크에 남은 예산. 태스크를 poll하는 동안이 아니면 `usize::MAX`다.
pub(crate) fn remaining() -> usize {
    BUDGET.get().unwrap_or(usize::MAX)
}

/// 옮긴 바이트만큼 예산을 깎는다.
pub(crate) fn charge(bytes: usize) {
    if let Some(left) = BUDGET.get() {
        BUDGET.set(Some(left.saturating_sub(bytes)));
    }
}
