use anyhow::Result;
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::time::timeout;

/// Integration test that runs the Autobahn WebSocket test suite
/// This test requires the Autobahn test suite to be available
#[tokio::test]
#[ignore] // Ignore by default since it requires external setup
async fn autobahn_testsuite_client() -> Result<()> {
    // Check if autobahn testsuite is available
    if !is_autobahn_available() {
        eprintln!("Autobahn testsuite not available, skipping test");
        eprintln!("To install: pip install autobahntestsuite");
        return Ok(());
    }

    // Start the Autobahn test server
    let mut server = Command::new("wstest")
        .args([
            "-m",
            "fuzzingserver",
            "-s",
            "examples/nodejs/autobahn/fuzzingserver.json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("Failed to start Autobahn test server");

    // Give the server time to start
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Run our client against the test server
    let client_result = timeout(Duration::from_secs(60), async {
        Command::new("cargo")
            .args(["run", "--release", "--example", "autobahn_client"])
            .output()
            .expect("Failed to run autobahn client")
    })
    .await;

    // Stop the server
    let _ = server.kill();
    let _ = server.wait();

    // Check results
    match client_result {
        Ok(output) => {
            if !output.status.success() {
                eprintln!("Client output: {}", String::from_utf8_lossy(&output.stdout));
                eprintln!("Client errors: {}", String::from_utf8_lossy(&output.stderr));
                anyhow::bail!("Autobahn client test failed");
            }
            println!("Autobahn client tests passed!");
        }
        Err(_) => {
            anyhow::bail!("Autobahn client test timed out");
        }
    }

    Ok(())
}

/// Integration test for Autobahn server testing
#[tokio::test]
#[ignore] // Ignore by default since it requires external setup
async fn autobahn_testsuite_server() -> Result<()> {
    if !is_autobahn_available() {
        eprintln!("Autobahn testsuite not available, skipping test");
        return Ok(());
    }

    // Start our echo server
    let mut server = Command::new("cargo")
        .args(["run", "--release", "--example", "echo_server"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("Failed to start echo server");

    // Give the server time to start
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Run Autobahn client against our server
    let test_result = timeout(Duration::from_secs(60), async {
        Command::new("wstest")
            .args([
                "-m",
                "fuzzingclient",
                "-s",
                "examples/nodejs/autobahn/fuzzingclient.json",
            ])
            .output()
            .expect("Failed to run Autobahn fuzzingclient")
    })
    .await;

    // Stop our server
    let _ = server.kill();
    let _ = server.wait();

    // Check results
    match test_result {
        Ok(output) => {
            if !output.status.success() {
                eprintln!(
                    "Autobahn output: {}",
                    String::from_utf8_lossy(&output.stdout)
                );
                eprintln!(
                    "Autobahn errors: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                anyhow::bail!("Autobahn server test failed");
            }
            println!("Autobahn server tests passed!");
        }
        Err(_) => {
            anyhow::bail!("Autobahn server test timed out");
        }
    }

    Ok(())
}

/// Check if Autobahn testsuite is available
fn is_autobahn_available() -> bool {
    Command::new("wstest")
        .arg("--version")
        .output()
        .map(|output| output.status.success())
        .unwrap_or(false)
}
