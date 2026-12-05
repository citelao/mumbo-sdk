//! Connects to a server and prints what it knows about our connection.
//!
//! ```bash
//! cargo run --example user_stats
//! ```
//!
//! Connects to `localhost:64738` with password `test` (the dev server in
//! `dev/mumble-server`), or set `MUMBLE_SERVER`, `MUMBLE_PORT`, and
//! `MUMBLE_PASSWORD`.

use mumbo_sdk::ServerToClientMessage;
use mumbo_sdk::client::{ConnectionOptions, connect};
use mumbo_sdk::raw::UserStats;

/// How we describe ourselves to the server.
const RELEASE: &str = "mumbo-sdk user_stats example";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let stats = our_stats().await?;
    let release = stats.version.and_then(|v| v.release).unwrap_or_default();
    println!("The server knows us as {release:?}");
    println!(
        "Online for {}s; TCP ping {:.1}ms",
        stats.onlinesecs.unwrap_or_default(),
        stats.tcp_ping_avg.unwrap_or_default()
    );
    Ok(())
}

/// Connects and asks the server for our own connection stats.
async fn our_stats() -> Result<Box<UserStats>, Box<dyn std::error::Error>> {
    let options = ConnectionOptions {
        server: std::env::var("MUMBLE_SERVER").unwrap_or("localhost".into()),
        port: Some(std::env::var("MUMBLE_PORT").map_or(Ok(64738), |p| p.parse())?),
        password: Some(std::env::var("MUMBLE_PASSWORD").unwrap_or("test".into())),
        username: Some(format!("user-stats-example-{}", std::process::id())),
        client_release: Some(RELEASE.into()),
    };
    let mut connection = connect(options).await?;
    let me = connection
        .client
        .state()
        .lock()
        .unwrap()
        .current_user_session
        .ok_or("no session")?;

    // The answer isn't kept in the state, so watch the raw messages for it.
    connection.client.request_user_stats(me, false)?;
    let stats = loop {
        if let ServerToClientMessage::UserStats(stats) = connection.debug.recv().await?
            && stats.session == Some(me)
        {
            break stats;
        }
    };

    connection.client.disconnect();
    Ok(stats)
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    #[ignore = "needs a live Mumble server; see CONTRIBUTING.md"]
    async fn the_server_reports_our_release() {
        let stats = super::our_stats().await.unwrap();
        assert!(stats.onlinesecs.is_some(), "{stats:?}");
        let release = stats.version.and_then(|v| v.release);
        assert_eq!(release.as_deref(), Some(super::RELEASE));
    }
}
