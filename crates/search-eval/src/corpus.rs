//! A synthetic corpus, standing in for a real one (an OPML export or the Podcast Index dump).

use search_core::FeedRecord;

/// Words in the synthetic vocabulary.
const VOCABULARY_SIZE: u64 = 50_000;

/// Generates `feed_count` feeds, the same ones for the same `seed`.
///
/// Words are `w<rank>`, drawn log-uniformly over ranks, which roughly follows Zipf's law: a few
/// words appear in most feeds and most words in few, as in real text. Titles have 3 to 6 words,
/// descriptions 20 to 60, and there are 0 to 3 tags. Sizes are close to real feeds: about
/// 300 bytes each.
pub fn generate_feeds(feed_count: u32, seed: u64) -> Vec<FeedRecord> {
    let mut random = Xorshift::new(seed);
    (0..feed_count)
        .map(|feed_number| {
            let mut feed_id = [0; 32];
            feed_id[..4].copy_from_slice(&feed_number.to_be_bytes());
            feed_id[4..12].copy_from_slice(&random.next_u64().to_be_bytes());
            let title_word_count = random.in_range(3, 6);
            let description_word_count = random.in_range(20, 60);
            let tag_count = random.in_range(0, 3);
            FeedRecord {
                feed_id,
                title: random.words(title_word_count),
                description: random.words(description_word_count),
                source_url: format!("https://feeds.example.com/{feed_number}.xml"),
                tags: (0..tag_count).map(|_| random.word()).collect(),
            }
        })
        .collect()
}

/// Picks `query_count` two-word queries, each made of title words of one feed, so every query
/// matches at least one feed.
pub fn pick_queries(feeds: &[FeedRecord], query_count: usize, seed: u64) -> Vec<String> {
    let mut random = Xorshift::new(seed);
    (0..query_count)
        .map(|_| {
            let feed = &feeds[random.in_range(0, feeds.len() as u64 - 1) as usize];
            feed.title.split(' ').take(2).collect::<Vec<_>>().join(" ")
        })
        .collect()
}

/// A small deterministic generator, so a corpus can be rebuilt from its seed.
struct Xorshift(u64);

impl Xorshift {
    fn new(seed: u64) -> Self {
        // Xorshift never leaves zero.
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// Uniform in `low..=high`.
    fn in_range(&mut self, low: u64, high: u64) -> u64 {
        low + self.next_u64() % (high - low + 1)
    }

    fn unit_interval(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn word(&mut self) -> String {
        let rank = (VOCABULARY_SIZE as f64).powf(self.unit_interval()) as u64;
        format!("w{rank}")
    }

    fn words(&mut self, count: u64) -> String {
        (0..count)
            .map(|_| self.word())
            .collect::<Vec<_>>()
            .join(" ")
    }
}
