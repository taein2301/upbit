#![cfg(unix)]

use anyhow::{Result, ensure};
use std::{
    fs,
    os::unix::{
        fs::{MetadataExt, symlink},
        net::UnixListener,
    },
    path::Path,
    process::Command,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    time::timeout,
};
use trading_runtime::adapters::control::{ControlCommand, ControlServer, RemoteError, request};

#[test]
fn private_control_handles_partial_requests_restart_and_structured_errors() -> Result<()> {
    // Socket addresses are scoped to the process working directory. Isolate
    // this process-level fixture from concurrent test binaries and the repo.
    const CHILD: &str = "UPBIT_CONTROL_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return tokio::runtime::Runtime::new()?.block_on(control_scenario());
    }
    let sandbox = tempfile::tempdir()?;
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "private_control_handles_partial_requests_restart_and_structured_errors",
        ])
        .env(CHILD, "1")
        .current_dir(sandbox.path())
        .status()?;
    ensure!(status.success(), "control protocol test failed");
    Ok(())
}

async fn control_scenario() -> Result<()> {
    let schema = "example";
    let dir = Path::new(".control");
    let path = dir.join("example.sock");
    assert!(ControlServer::bind("../escape").await.is_err());
    let mut server = ControlServer::bind(schema).await?;
    assert!(ControlServer::bind(schema).await.is_err());
    assert_eq!(dir.metadata()?.mode() & 0o777, 0o700);
    assert_eq!(path.metadata()?.mode() & 0o777, 0o600);

    // One slow peer cannot stall completed requests or the service loop.
    let mut partial = UnixStream::connect(&path).await?;
    partial.write_u8(0).await?;
    assert!(
        timeout(Duration::from_millis(30), server.next())
            .await
            .is_err()
    );
    let command = ControlCommand::Cancel { id: "BR-42".into() };
    let expected = command.clone();
    let client = tokio::spawn(async move { request(schema, &command).await });
    let (received, reply) = timeout(Duration::from_secs(2), server.next()).await??;
    assert_eq!(received, expected);
    reply.send(Err("order not found".into())).await?;
    let error = client.await?.unwrap_err();
    assert_eq!(
        error.downcast_ref::<RemoteError>().unwrap().0,
        "order not found"
    );

    let mut invalid = UnixStream::connect(&path).await?;
    invalid.write_u32(1_000_000).await?;
    let len = timeout(Duration::from_secs(2), invalid.read_u32()).await??;
    let mut denial = vec![0; len as usize];
    invalid.read_exact(&mut denial).await?;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&denial)?["status"],
        "error"
    );

    let client = tokio::spawn(request(schema, &ControlCommand::Status));
    let (command, reply) = server.next().await?;
    assert_eq!(command, ControlCommand::Status);
    reply.send(Ok("running".into())).await?;
    assert_eq!(client.await??, "running");
    drop((partial, server));
    assert!(!path.exists());

    // The stale inode left by an interrupted process can be reclaimed.
    drop(UnixListener::bind(&path)?);
    drop(ControlServer::bind(schema).await?);
    assert!(!path.exists());

    // Preserve unrelated files and active listeners when inspecting a path.
    fs::write(&path, "keep")?;
    assert!(ControlServer::bind(schema).await.is_err());
    assert_eq!(fs::read_to_string(&path)?, "keep");
    fs::remove_file(&path)?;
    let listener = UnixListener::bind(&path)?;
    assert!(ControlServer::bind(schema).await.is_err());
    assert!(path.exists());
    drop(listener);
    fs::remove_file(&path)?;
    symlink("elsewhere", &path)?;
    assert!(ControlServer::bind(schema).await.is_err());
    assert!(path.is_symlink());
    Ok(())
}
