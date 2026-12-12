use sha2::{Digest, Sha256};

use super::wire::FINALIZER_PROVENANCE_MAX_LEN;

/// Separates the layer name from the SHA-256 hex digest in a shortened id.
const DIGEST_SEPARATOR: &str = ":sha256:";
const DIGEST_HEX_LEN: usize = 64;
const SHORTENED_LAYER_MAX_LEN: usize =
    FINALIZER_PROVENANCE_MAX_LEN - DIGEST_SEPARATOR.len() - DIGEST_HEX_LEN;

/// Identify the config layer that declared a finalizer, in at most
/// [`FINALIZER_PROVENANCE_MAX_LEN`] bytes.
///
/// The id is `<layer>`, or `<layer>:<path>` for a layer read from a file, when
/// that fits. Sealed plans compare ids exactly, so that form must not change.
/// Otherwise it is `<layer>:sha256:<digest>`. The digest covers the whole
/// unshortened id, so ids stay distinct even when the layer name is cut too.
///
/// A shortened id is for comparison only. Show people the layer and path.
pub fn finalizer_provenance_id(layer: &str, path: Option<&str>) -> String {
    let full = match path {
        Some(path) => format!("{layer}:{path}"),
        None => layer.to_string(),
    };
    if full.len() <= FINALIZER_PROVENANCE_MAX_LEN {
        return full;
    }
    let mut end = layer.len().min(SHORTENED_LAYER_MAX_LEN);
    while !layer.is_char_boundary(end) {
        end -= 1;
    }
    let digest = hex::encode(Sha256::digest(full.as_bytes()));
    format!("{}{DIGEST_SEPARATOR}{digest}", &layer[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Return a path that makes `local:<path>` exactly `id_len` bytes long.
    fn path_for_id_len(id_len: usize) -> String {
        format!("/{}", "d".repeat(id_len - "local:/".len()))
    }

    fn digest_of(full: &str) -> String {
        hex::encode(Sha256::digest(full.as_bytes()))
    }

    #[test]
    fn ids_up_to_the_limit_are_returned_unchanged() {
        assert_eq!(finalizer_provenance_id("default", None), "default");
        for id_len in [
            FINALIZER_PROVENANCE_MAX_LEN - 1,
            FINALIZER_PROVENANCE_MAX_LEN,
        ] {
            let path = path_for_id_len(id_len);
            let id = finalizer_provenance_id("local", Some(&path));
            assert_eq!(id, format!("local:{path}"));
            assert_eq!(id.len(), id_len);
        }
    }

    #[test]
    fn one_byte_over_the_limit_keeps_the_layer_and_digests_the_rest() {
        let path = path_for_id_len(FINALIZER_PROVENANCE_MAX_LEN + 1);

        assert_eq!(
            finalizer_provenance_id("local", Some(&path)),
            format!("local:sha256:{}", digest_of(&format!("local:{path}")))
        );
    }

    #[test]
    fn the_limit_counts_bytes_not_characters() {
        let path = format!("/{}/sase.yml", "é".repeat(80));
        let full = format!("local:{path}");
        assert!(full.chars().count() < FINALIZER_PROVENANCE_MAX_LEN);
        assert!(full.len() > FINALIZER_PROVENANCE_MAX_LEN);

        assert_eq!(
            finalizer_provenance_id("local", Some(&path)),
            format!("local:sha256:{}", digest_of(&full))
        );
    }

    #[test]
    fn long_paths_that_share_a_prefix_get_different_ids() {
        let prefix = format!("/{}", "d".repeat(300));

        assert_ne!(
            finalizer_provenance_id("local", Some(&format!("{prefix}/a.yml"))),
            finalizer_provenance_id("local", Some(&format!("{prefix}/b.yml")))
        );
    }

    #[test]
    fn long_layer_names_are_cut_on_a_character_boundary() {
        // Both parities, so one of them straddles the cut.
        for pad in ["", "x"] {
            let layer = format!("{pad}{}", "é".repeat(200));
            for path in [None, Some("/home/user/sase.yml")] {
                let first = finalizer_provenance_id(&format!("{layer}a"), path);
                let second =
                    finalizer_provenance_id(&format!("{layer}b"), path);

                assert!(first.len() <= FINALIZER_PROVENANCE_MAX_LEN);
                assert!(first.starts_with(&format!("{pad}é")));
                assert_ne!(first, second);
            }
        }
    }
}
