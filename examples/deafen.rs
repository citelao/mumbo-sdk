//! Connects to a server, deafens, and waits for the server to confirm.
//!
//! ```bash
//! cargo run --example deafen
//! ```
//!
//! Connects to `localhost:64738` with password `test` (the dev server in
//! `dev/mumble-server`), or set `MUMBLE_SERVER`, `MUMBLE_PORT`, and
//! `MUMBLE_PASSWORD`.

use mumbo_sdk::client::{ConnectionOptions, connect};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = ConnectionOptions {
        server: std::env::var("MUMBLE_SERVER").unwrap_or("localhost".into()),
        port: Some(std::env::var("MUMBLE_PORT").map_or(Ok(64738), |p| p.parse())?),
        password: Some(std::env::var("MUMBLE_PASSWORD").unwrap_or("test".into())),
        username: Some(format!("deafen-example-{}", std::process::id())),
        // How the server lists us in its user info.
        client_release: Some("mumbo-sdk deafen example".into()),
    };
    let mut connection = connect(options).await?;

    // Deafened, the server stops sending us voice. It also mutes us.
    connection.client.set_self_deaf(true)?;

    // The state updates once the server confirms.
    let state = connection.client.state();
    loop {
        if let Some(me) = state.lock().unwrap().current_user()
            && me.self_deaf
        {
            println!("{} is deafened (and muted: {})", me.name, me.self_mute);
            break;
        }
        connection.events.recv().await.ok_or("disconnected")?;
    }

    connection.client.disconnect();
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    #[ignore = "needs a live Mumble server; see CONTRIBUTING.md"]
    fn runs_against_a_live_server() {
        super::main().unwrap();
    }
}
