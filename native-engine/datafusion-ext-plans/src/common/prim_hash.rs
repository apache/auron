// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// Slots per group; a group is one 64-byte cache line.
pub(crate) const GROUP_SLOTS: usize = 4;

/// Fibonacci hashing multiplier.
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

/// Group index of a key: Fibonacci hash to slot group.
#[inline(always)]
pub(crate) fn entry_of(key: i64, mask: usize) -> usize {
    ((key as u64).wrapping_mul(GOLDEN) >> 32) as usize & mask
}

/// Widening of fixed-width primitive keys to the map's `i64` key space.
/// Must stay injective per type so equality matches the source type
/// (unsigned zero-extends, signed sign-extends, `u64` reinterprets).
pub(crate) trait WidenToI64 {
    fn widen(self) -> i64;
}

macro_rules! impl_widen {
    ($($t:ty),*) => {$(
        impl WidenToI64 for $t {
            #[inline(always)]
            fn widen(self) -> i64 {
                self as i64
            }
        }
    )*};
}
impl_widen!(i8, i16, i32, i64, u8, u16, u32, u64);

#[inline]
pub(crate) fn num_groups(num_items: usize) -> usize {
    (num_items.max(128) * 2 / GROUP_SLOTS).next_power_of_two()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_widen_signed_extremes() {
        macro_rules! check {
            ($($t:ty),*) => {$(
                assert_eq!(WidenToI64::widen(<$t>::MIN), <$t>::MIN as i64);
                assert_eq!(WidenToI64::widen(-1 as $t), -1);
                assert_eq!(WidenToI64::widen(0 as $t), 0);
                assert_eq!(WidenToI64::widen(<$t>::MAX), <$t>::MAX as i64);
            )*};
        }
        check!(i8, i16, i32, i64);
    }

    #[test]
    fn test_widen_unsigned_extremes() {
        assert_eq!(WidenToI64::widen(u8::MIN), 0);
        assert_eq!(WidenToI64::widen(u8::MAX), 255);
        assert_eq!(WidenToI64::widen(u16::MIN), 0);
        assert_eq!(WidenToI64::widen(u16::MAX), 65_535);
        assert_eq!(WidenToI64::widen(u32::MIN), 0);
        assert_eq!(WidenToI64::widen(u32::MAX), 4_294_967_295);
        assert_eq!(WidenToI64::widen(u64::MIN), 0);
        assert_eq!(WidenToI64::widen(i64::MAX as u64), i64::MAX);
        assert_eq!(WidenToI64::widen(1u64 << 63), i64::MIN);
        assert_eq!(WidenToI64::widen(u64::MAX), -1);
    }

    #[test]
    fn test_num_groups_equivalence() {
        for n in 0usize..=4096 {
            assert_eq!(num_groups(n), (n.max(128) * 2 / 4).next_power_of_two());
        }
        for bits in 7..usize::BITS - 1 {
            let boundary = 1usize << bits;
            for n in [boundary - 1, boundary, boundary + 1] {
                assert_eq!(num_groups(n), (n.max(128) * 2 / 4).next_power_of_two());
            }
        }
        assert_eq!(num_groups(0), 64);
        assert_eq!(num_groups(128), 64);
        assert_eq!(num_groups(129), 64);
        assert_eq!(num_groups(130), 128);
    }
}
