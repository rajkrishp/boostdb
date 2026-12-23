//! Bloom filters: small summaries of an SSTable's keys that say "definitely not here" or
//! "maybe here", so that a lookup can skip most tables without reading them.
//!
//! A filter is an array of bits. Adding a key sets a few of them, at positions computed from
//! the key's hash. If any of a key's bits is not set, the key was never added. If all are, it
//! probably was, but other keys may have set them: a false positive.
//!
//! Encoded as `| bits ... | probes: u8 |`. The positions are part of the file format. If
//! [`hash`] or [`positions`] changed, filters already on disk would deny keys that are there.

/// More bits per key than this would add size and nothing else.
const MAX_BITS_PER_KEY: usize = 64;
const MIN_BYTES: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Filter {
    /// How many bits each key sets.
    probes: u8,
    bits: Vec<u8>,
}

impl Filter {
    /// An empty filter with room for `keys` keys, or `None` if `bits_per_key` is 0. With 10
    /// bits per key, about 0.8% of lookups for keys that were not added get a "maybe".
    pub fn new(keys: u64, bits_per_key: usize) -> Option<Filter> {
        if bits_per_key == 0 {
            return None;
        }
        let bits_per_key = bits_per_key.min(MAX_BITS_PER_KEY);
        let bytes = (keys as usize).saturating_mul(bits_per_key).div_ceil(8);
        let bytes = bytes.max(MIN_BYTES);
        // Room for what `encode` and the SSTable writer append, so that neither copies it.
        let mut bits = Vec::with_capacity(bytes + 8);
        bits.resize(bytes, 0);
        Some(Filter {
            // The fewest false positives come from bits_per_key * ln(2) probes.
            probes: ((bits_per_key as f64 * std::f64::consts::LN_2).round() as u8).max(1),
            bits,
        })
    }

    pub fn add(&mut self, hash: u64) {
        for bit in positions(hash, self.probes, self.bits.len()) {
            self.bits[bit / 8] |= 1 << (bit % 8);
        }
    }

    /// `false` only if no key with this hash was added.
    pub fn may_contain(&self, hash: u64) -> bool {
        positions(hash, self.probes, self.bits.len())
            .all(|bit| self.bits[bit / 8] & (1 << (bit % 8)) != 0)
    }

    pub fn encode(self) -> Vec<u8> {
        let mut data = self.bits;
        data.push(self.probes);
        data
    }

    pub fn decode(mut data: Vec<u8>) -> Option<Filter> {
        let probes = data.pop()?;
        (probes > 0 && !data.is_empty()).then_some(Filter { probes, bits: data })
    }
}

/// The bits a key sets. One hash gives them all: it is the first position, and a second hash
/// derived from it is the distance between them.
fn positions(hash: u64, probes: u8, bytes: usize) -> impl Iterator<Item = usize> {
    let bits = bytes as u64 * 8;
    let step = mix(hash) | 1;
    (0..probes as u64).map(move |i| (hash.wrapping_add(i.wrapping_mul(step)) % bits) as usize)
}

/// FNV-1a, with a final mix because its high bits are weak on short keys. The standard
/// library's hashers won't do: they may change between Rust versions.
pub fn hash(key: &[u8]) -> u64 {
    let fnv = key.iter().fold(0xcbf2_9ce4_8422_2325, |h: u64, &byte| {
        (h ^ byte as u64).wrapping_mul(0x0000_0100_0000_01b3)
    });
    mix(fnv)
}

/// The splitmix64 finalizer: every input bit affects every output bit.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: u32) -> Vec<u8> {
        format!("key{i}").into_bytes()
    }

    fn filter(keys: u32, bits_per_key: usize) -> Filter {
        let mut filter = Filter::new(keys as u64, bits_per_key).unwrap();
        (0..keys).for_each(|i| filter.add(hash(&key(i))));
        filter
    }

    #[test]
    fn never_denies_a_key_that_was_added() {
        for keys in [0, 1, 2, 10, 1000, 20_000] {
            for bits_per_key in [1, 5, 10, 64, usize::MAX] {
                let filter = filter(keys, bits_per_key);
                let filter = Filter::decode(filter.encode()).unwrap();
                assert!((0..keys).all(|i| filter.may_contain(hash(&key(i)))));
            }
        }
    }

    #[test]
    fn false_positives_are_as_rare_as_theory_says() {
        for (bits_per_key, expected) in [(5, 0.092), (10, 0.0082), (15, 0.00073)] {
            let filter = filter(20_000, bits_per_key);
            let lookups = 1_000_000;
            let maybes = (20_000..20_000 + lookups)
                .filter(|&i| filter.may_contain(hash(&key(i))))
                .count();
            let rate = maybes as f64 / lookups as f64;
            assert!(
                (expected * 0.8..expected * 1.2).contains(&rate),
                "{bits_per_key} bits per key: {rate}"
            );
        }
    }

    /// Fails if a change to the hash or the probing would break filters already on disk.
    #[test]
    fn encoding_is_stable() {
        assert_eq!(hash(b""), 0xf52a15e9a9b5e89b);
        assert_eq!(hash(b"boostdb"), 0x89d95377b17dd430);
        assert_eq!(filter(3, 10).encode(), [96, 98, 208, 8, 141, 2, 25, 17, 7]);
    }

    #[test]
    fn no_filter_without_bits_or_from_malformed_data() {
        assert_eq!(Filter::new(100, 0), None);
        for malformed in [vec![], vec![7], vec![1, 2, 0]] {
            assert_eq!(Filter::decode(malformed), None);
        }
    }
}
