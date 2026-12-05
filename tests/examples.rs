//! Runs each example in `examples/` against a real Mumble server, so they
//! can't silently rot. Like `live_server.rs`, these are `#[ignore]`d by
//! default; see its header for how to start a server.

use std::sync::mpsc;
use std::time::Duration;

/// Every example, by file name. `every_example_is_tested` checks this
/// against `examples/`.
const EXAMPLES: &[&str] = &["deafen", "user_stats"];

#[path = "../examples/deafen.rs"]
mod deafen;
#[path = "../examples/user_stats.rs"]
mod user_stats;

/// Runs an example's `main` (which starts its own runtime) on a thread, so a
/// hung example fails the test instead of hanging it.
fn run(main: fn() -> Result<(), Box<dyn std::error::Error>>) {
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let result = main().map_err(|e| e.to_string());
        let _ = done_tx.send(result);
    });
    done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the example timed out or panicked")
        .expect("the example failed");
}

#[test]
#[ignore = "needs a live Mumble server; see the top of this file"]
fn deafen() {
    run(deafen::main);
}

#[test]
#[ignore = "needs a live Mumble server; see the top of this file"]
fn user_stats() {
    run(user_stats::main);
}

#[test]
fn every_example_is_tested() {
    let mut found: Vec<String> =
        std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/examples"))
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                path.file_stem().unwrap().to_string_lossy().into_owned()
            })
            .collect();
    found.sort();
    let mut expected: Vec<&str> = EXAMPLES.to_vec();
    expected.sort();
    assert_eq!(
        found, expected,
        "add each example to EXAMPLES, with a test that runs it"
    );
}
