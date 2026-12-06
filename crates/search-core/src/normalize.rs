use unicode_normalization::UnicodeNormalization;
use url::Url;

use crate::FeedValidationError;

/// Identifies the behavior of [`normalize_terms`]. An index records the version it was built
/// with; change this whenever the output of [`normalize_terms`] changes.
pub const TERM_NORMALIZER_VERSION: &str = "nfkc-lower-v1";

/// Splits text into index terms: NFKC normalization, lowercase, split on anything that is not
/// alphanumeric. Duplicates are kept, in order.
pub fn normalize_terms(text: &str) -> Vec<String> {
    text.nfkc()
        .collect::<String>()
        .to_lowercase()
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Canonical form of a feed's source URL, for finding feeds that were already mirrored.
///
/// Conservative on purpose: it only merges URLs that are certainly the same resource. Parsing
/// lowercases the scheme and host and drops a default port; this also drops the fragment, which
/// is never sent to the server. `http` and `https`, and paths with or without a trailing slash,
/// stay distinct.
pub fn normalize_source_url(source_url: &str) -> Result<String, FeedValidationError> {
    let mut parsed_url = Url::parse(source_url.trim()).map_err(|parse_error| {
        FeedValidationError::InvalidSourceUrl {
            source_url: source_url.to_owned(),
            parse_error,
        }
    })?;
    parsed_url.set_fragment(None);
    Ok(parsed_url.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terms_are_lowercased_and_split_on_punctuation() {
        assert_eq!(
            normalize_terms("The Rust-Hypercore Podcast: Ep. 1"),
            ["the", "rust", "hypercore", "podcast", "ep", "1"]
        );
    }

    #[test]
    fn terms_are_nfkc_normalized() {
        // Fullwidth letters and the "fi" ligature fold to plain ASCII.
        assert_eq!(normalize_terms("Ｒｕｓｔ ﬁle"), ["rust", "file"]);
    }

    #[test]
    fn terms_keep_non_ascii_letters() {
        assert_eq!(normalize_terms("Café Größe"), ["café", "größe"]);
    }

    #[test]
    fn empty_text_has_no_terms() {
        assert!(normalize_terms(" -- ").is_empty());
    }

    #[test]
    fn source_url_lowercases_host_and_drops_default_port_and_fragment() {
        assert_eq!(
            normalize_source_url(" HTTPS://Example.COM:443/Feed.xml#latest ").unwrap(),
            "https://example.com/Feed.xml"
        );
    }

    #[test]
    fn source_url_keeps_scheme_and_trailing_slash_distinct() {
        assert_ne!(
            normalize_source_url("http://example.com/feed").unwrap(),
            normalize_source_url("https://example.com/feed").unwrap()
        );
        assert_ne!(
            normalize_source_url("https://example.com/feed").unwrap(),
            normalize_source_url("https://example.com/feed/").unwrap()
        );
    }

    #[test]
    fn invalid_source_url_is_an_error() {
        assert!(normalize_source_url("not a url").is_err());
    }
}
