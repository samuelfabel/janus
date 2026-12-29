use std::time::{Duration, Instant};

use janus_storage::{BTreeStorageEngine, MemoryStorageEngine, StorageEngine};

fn assert_key_page_contract(engine: &mut impl StorageEngine) {
    engine.set(b"z", b"value-z");
    engine.set(b"\xff", b"value-high");
    engine.set(b"a", b"value-a");
    engine.set(b"aa", b"value-aa");
    engine.set(b"expired", b"value-expired");
    assert!(engine.expire_at(b"expired", Instant::now() - Duration::from_secs(1)));

    let first = engine.keys_page(0, 2).unwrap();
    assert_eq!(first.keys, vec![b"a".to_vec(), b"aa".to_vec()]);
    assert_eq!(first.next_offset, 2);

    let second = engine.keys_page(first.next_offset, 2).unwrap();
    assert_eq!(second.keys, vec![b"z".to_vec(), b"\xff".to_vec()]);
    assert_eq!(second.next_offset, 0);

    assert_eq!(engine.keys_page(10, 2).unwrap().keys, Vec::<Vec<u8>>::new());
    assert_eq!(engine.keys_page(0, 0).unwrap_err().count, 0);
    assert_eq!(engine.keys_page(0, 1001).unwrap_err().count, 1001);
}

#[test]
fn memory_engine_returns_ordered_live_keys_across_pages() {
    assert_key_page_contract(&mut MemoryStorageEngine::new());
}

#[test]
fn btree_engine_returns_ordered_live_keys_across_pages() {
    assert_key_page_contract(&mut BTreeStorageEngine::new());
}

#[test]
fn empty_engine_returns_an_empty_terminal_page() {
    let mut engine = MemoryStorageEngine::new();
    let page = engine.keys_page(0, 10).unwrap();
    assert!(page.keys.is_empty());
    assert_eq!(page.next_offset, 0);
}
