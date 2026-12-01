// 그룹의 연결 표. mio 토큰으로 연결을 찾는다. 토큰에는 포인터가 아니라 자리 번호와 세대만 실리므로,
// 닫힌 연결의 토큰이 뒤늦게 와도 세대가 맞지 않아 아무 연결도 찾지 못한다.
use crate::conn::Conn;
use std::sync::Arc;

// 토큰 = 세대(위 32비트) | 자리 번호(31비트) | 쪽(맨 아래 1비트). 열쇠는 쪽이 0인 토큰이다.
const _: () = assert!(usize::BITS == 64);

fn index(token: usize) -> usize {
    (token as u32 >> 1) as usize
}

fn generation(token: usize) -> u32 {
    (token >> 32) as u32
}

struct Slot {
    gen: u32,
    conn: Option<Arc<Conn>>,
}

#[derive(Default)]
pub struct Slab {
    slots: Vec<Slot>,
    // 비어 있는 자리 번호.
    free: Vec<usize>,
}

impl Slab {
    // 빈 자리를 하나 잡아 그 열쇠를 돌려준다. 부른 쪽은 insert로 채우거나 remove로 되돌린다.
    pub fn vacant(&mut self) -> usize {
        let idx = self.free.pop().unwrap_or_else(|| {
            self.slots.push(Slot { gen: 0, conn: None });
            self.slots.len() - 1
        });
        (self.slots[idx].gen as usize) << 32 | idx << 1
    }

    pub fn insert(&mut self, key: usize, conn: Arc<Conn>) {
        self.slots[index(key)].conn = Some(conn);
    }

    // 토큰이 가리키는 연결과 쪽 번호. 그 자리의 세대가 토큰과 다르면 이미 닫힌 연결의 토큰이다.
    pub fn get(&self, token: usize) -> Option<(&Arc<Conn>, usize)> {
        let slot = &self.slots[index(token)];
        if slot.gen != generation(token) {
            return None;
        }
        slot.conn.as_ref().map(|conn| (conn, token & 1))
    }

    // 자리를 비우고 세대를 올려 옛 토큰이 다시는 맞지 않게 한다. 이미 비운 열쇠면 아무 일도 하지 않는다.
    pub fn remove(&mut self, key: usize) -> Option<Arc<Conn>> {
        let slot = &mut self.slots[index(key)];
        if slot.gen != generation(key) {
            return None;
        }
        slot.gen = slot.gen.wrapping_add(1);
        self.free.push(index(key));
        slot.conn.take()
    }

    // 잡혀 있는 자리 수, 곧 살아 있는 연결 수.
    pub fn len(&self) -> usize {
        self.slots.len() - self.free.len()
    }
}
