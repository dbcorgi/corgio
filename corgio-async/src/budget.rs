//! 협조 예산: 태스크 하나가 한 번의 poll에서 소켓으로 옮길 수 있는 바이트 수.
//!
//! 실행기는 태스크를 poll하기 직전에 예산을 `corgio`의 차례 예산
//! ([`Builder::turn_budget`](corgio::Builder::turn_budget))으로 다시 채운다. 소켓 연산은 읽거나 쓴
//! 바이트만큼 예산을 깎고, 예산이 0이면 시스템 콜을 하지 않고 자기 태스크를 깨운 뒤 `Pending`을
//! 돌려준다. 그래서 읽을 것이 끊이지 않는 태스크도 예산만큼 옮기고 나면 같은 스레드의 다른 태스크에
//! 차례를 넘긴다. tokio의 협조 예산(연산 128번)과 같은 구실이고, 단위만 바이트다.
//!
//! 값은 스레드마다 하나다. 태스크는 한 스레드에서 한 번에 하나만 돌기 때문이다.

use std::cell::Cell;

thread_local! {
    static BUDGET: Cell<usize> = const { Cell::new(0) };
}

/// 다음 태스크가 쓸 예산을 채운다.
pub(crate) fn refill(bytes: usize) {
    BUDGET.set(bytes);
}

/// 지금 도는 태스크에 남은 예산.
pub(crate) fn remaining() -> usize {
    BUDGET.get()
}

/// 옮긴 바이트만큼 예산을 깎는다.
pub(crate) fn charge(bytes: usize) {
    BUDGET.set(BUDGET.get().saturating_sub(bytes));
}
