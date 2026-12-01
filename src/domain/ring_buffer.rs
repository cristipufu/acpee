use std::collections::VecDeque;

/// Trait implemented by elements stored in [`ByteBoundedRing`] so total memory stays strictly capped.
pub trait ByteSized {
    fn byte_footprint(&self) -> usize;
}

/// Provably bounded $O(1)$ ring buffer capped by both entry count and total byte footprint.
///
/// Prevents long-running agent transcripts or event histories from leaking memory over multi-day daemon runs.
#[derive(Debug, Clone)]
pub struct ByteBoundedRing<T> {
    items: VecDeque<T>,
    max_items: usize,
    max_bytes: usize,
    current_bytes: usize,
}

impl<T: ByteSized> ByteBoundedRing<T> {
    #[must_use]
    pub fn new(max_items: usize, max_bytes: usize) -> Self {
        let cap = max_items.min(256);
        Self {
            items: VecDeque::with_capacity(cap),
            max_items: max_items.max(1),
            max_bytes: max_bytes.max(1),
            current_bytes: 0,
        }
    }

    pub fn push(&mut self, item: T) {
        let item_bytes = item.byte_footprint();
        if item_bytes > self.max_bytes {
            return;
        }
        while self.items.len() >= self.max_items
            || (!self.items.is_empty()
                && self.current_bytes.saturating_add(item_bytes) > self.max_bytes)
        {
            if let Some(evicted) = self.items.pop_front() {
                self.current_bytes = self.current_bytes.saturating_sub(evicted.byte_footprint());
            }
        }
        self.current_bytes = self.current_bytes.saturating_add(item_bytes);
        self.items.push_back(item);
    }

    #[must_use]
    pub fn tail(&self, limit: usize) -> Vec<&T> {
        let skip = self.items.len().saturating_sub(limit);
        self.items.iter().skip(skip).collect()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    #[must_use]
    pub fn current_bytes(&self) -> usize {
        self.current_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    struct Chunk(String);

    impl ByteSized for Chunk {
        fn byte_footprint(&self) -> usize {
            self.0.len()
        }
    }

    #[test]
    fn evicts_oldest_by_count_and_byte_budget() {
        let mut ring = ByteBoundedRing::new(4, 10);
        ring.push(Chunk("aaaa".into())); // 4B
        ring.push(Chunk("bbbb".into())); // 8B
        ring.push(Chunk("cccc".into())); // 12B -> evicts "aaaa", now 8B
        assert_eq!(ring.len(), 2);
        assert_eq!(ring.current_bytes(), 8);
        assert_eq!(
            ring.tail(10),
            vec![&Chunk("bbbb".into()), &Chunk("cccc".into())]
        );
    }
}
