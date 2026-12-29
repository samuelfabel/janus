use janus_kernel::Kernel;
use janus_storage::MemoryStorageEngine;
use janus_types::{Command, Response};

#[test]
fn scan_command_uses_storage_pages_and_returns_cursor_then_keys() {
    let mut kernel = Kernel::new(MemoryStorageEngine::new());
    for key in [b"gamma".as_slice(), b"alpha".as_slice(), b"beta".as_slice()] {
        assert_eq!(
            kernel.execute(&Command::Set { key, value: b"v" }),
            Response::Empty
        );
    }

    assert_eq!(
        kernel.execute(&Command::Scan {
            cursor: 0,
            count: 2,
        }),
        Response::Array(vec![
            Response::Value(Some(b"2".to_vec())),
            Response::Array(vec![
                Response::Value(Some(b"alpha".to_vec())),
                Response::Value(Some(b"beta".to_vec())),
            ]),
        ])
    );
    assert_eq!(
        kernel.execute(&Command::Scan {
            cursor: 2,
            count: 2,
        }),
        Response::Array(vec![
            Response::Value(Some(b"0".to_vec())),
            Response::Array(vec![Response::Value(Some(b"gamma".to_vec()))]),
        ])
    );
}
