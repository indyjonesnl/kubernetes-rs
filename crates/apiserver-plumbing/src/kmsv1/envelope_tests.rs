//! Ports of `envelope/envelope_test.go`.

use super::*;
use kubernetes_rs_common::storage_value::DefaultContext;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// `testEnvelopeService`: the "encrypted" key is the key itself, tagged.
#[derive(Default)]
struct Plugin {
    disabled: AtomicBool,
    decrypts: AtomicUsize,
}

impl Plugin {
    fn check(&self) -> Result<(), Error> {
        if self.disabled.load(Ordering::SeqCst) {
            return Err(Error::new("Envelope service was disabled"));
        }
        Ok(())
    }
}

impl Service for Plugin {
    fn encrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error> {
        self.check()?;
        Ok([b"1:".as_slice(), data].concat())
    }

    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>, Error> {
        self.check()?;
        self.decrypts.fetch_add(1, Ordering::SeqCst);
        Ok(data[2..].to_vec())
    }
}

fn context() -> DefaultContext {
    DefaultContext::new(b"0123456789")
}

/// `TestEnvelopeCaching`
#[test]
fn a_cached_dek_outlives_the_plugin() {
    for (cache_size, plugin_fails, want_error) in [
        (1000, true, None),
        (0, true, Some("Envelope service was disabled")),
        (0, false, None),
        (-1, true, Some("Envelope service was disabled")),
    ] {
        let plugin = Arc::new(Plugin::default());
        let t = new_envelope_transformer(plugin.clone(), cache_size);
        let stored = t.transform_to_storage(b"value", &context()).unwrap();
        assert_eq!(
            t.transform_from_storage(&stored, &context()),
            Ok((b"value".to_vec(), false))
        );
        plugin.disabled.store(plugin_fails, Ordering::SeqCst);
        let read = t.transform_from_storage(&stored, &context());
        match want_error {
            Some(want) => assert_eq!(read.unwrap_err().message(), want),
            None => assert_eq!(read, Ok((b"value".to_vec(), false))),
        }
    }
}

/// `TestEnvelopeCacheLimit`, and the least recently used DEK goes first.
#[test]
fn the_dek_cache_evicts_the_least_recently_used() {
    let plugin = Arc::new(Plugin::default());
    let t = new_envelope_transformer(plugin.clone(), 2);
    let write = |v: &[u8]| t.transform_to_storage(v, &context()).unwrap();
    let read = |stored: &[u8]| t.transform_from_storage(stored, &context()).unwrap().0;
    let (a, b) = (write(b"a"), write(b"b"));
    assert_eq!(read(&a), b"a");
    let c = write(b"c");
    assert_eq!((read(&a), read(&c)), (b"a".to_vec(), b"c".to_vec()));
    assert_eq!(plugin.decrypts.load(Ordering::SeqCst), 0);
    assert_eq!(read(&b), b"b");
    assert_eq!(plugin.decrypts.load(Ordering::SeqCst), 1);
}

/// `TestBackwardsCompatibility` and the AES-CBC fallback of
/// `unionTransformers`: data written with CBC is read, and is stale.
#[test]
fn reads_data_written_with_aes_cbc_as_stale() {
    let key = [7u8; 32];
    let encrypted_key = Plugin::default().encrypt(&key).unwrap();
    let cbc = aescbc::new_cbc_transformer(&aes::new_cipher(&key).unwrap());
    let mut stored = vec![0, 34];
    stored.extend(&encrypted_key);
    stored.extend(cbc.transform_to_storage(b"value", &context()).unwrap());
    let t = new_envelope_transformer(Arc::new(Plugin::default()), 10);
    assert_eq!(
        t.transform_from_storage(&stored, &context()),
        Ok((b"value".to_vec(), true))
    );
}

#[test]
fn refuses_data_without_a_whole_encrypted_dek() {
    let t = new_envelope_transformer(Arc::new(Plugin::default()), 10);
    for data in [b"".as_slice(), b"\x00", b"\x00\x05abc"] {
        assert_eq!(
            t.transform_from_storage(data, &context()).unwrap_err().message(),
            "invalid data encountered by envelope transformer: failed to read uint16 length prefixed data"
        );
    }
}
