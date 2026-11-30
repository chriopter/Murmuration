use murmur::{Config, Node, Result};
use std::{env, os::unix::fs::PermissionsExt};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args: Vec<_> = env::args().skip(1).collect();
    let cfg = Config::from_toml(
        &fs::read_to_string(
            env::var("MURMUR_CONFIG").unwrap_or_else(|_| "murmur.toml".into()),
        )
        .await?,
    )?;
    let path = cfg.node.data_dir.join("admin.sock");
    match args.first().map(String::as_str) {
        Some("invite" | "leave" | "remove") => {
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                let mut socket = UnixStream::connect(path).await?;
                socket.write_all(&serde_json::to_vec(&args)?).await?;
                socket.shutdown().await?;
                let mut reply = String::new();
                BufReader::new(socket).read_line(&mut reply).await?;
                let result: std::result::Result<String, String> = serde_json::from_str(&reply)?;
                println!("{}", result.map_err(std::io::Error::other)?);
                Ok::<_, std::io::Error>(())
            })
            .await??;
        }
        Some("start" | "join") => {
            fs::create_dir_all(&cfg.node.data_dir).await?;
            if fs::try_exists(&path).await? {
                if UnixStream::connect(&path).await.is_ok() {
                    return Err(std::io::Error::other("node already running"));
                }
                fs::remove_file(&path).await?
            }
            let listener = UnixListener::bind(&path)?;
            fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).await?;
            let node = match args.as_slice() {
                [s] if s == "start" => Node::start(cfg).await?,
                [s, flag] if s == "start" && flag == "--new-mesh" => Node::found(cfg).await?,
                [s, token] if s == "join" => Node::join(cfg, token).await?,
                _ => {
                    return Err(std::io::Error::other(
                        "expected start [--new-mesh] or join <token>",
                    ));
                }
            };
            let uid = std::os::unix::fs::MetadataExt::uid(&fs::metadata(&path).await?);
            loop {
                let socket = match listener.accept().await {
                    Ok((socket, _)) => socket,
                    Err(e) => {
                        tracing::warn!(%e,"admin accept failed");
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        continue;
                    }
                };
                if socket.peer_cred().is_ok_and(|cred| cred.uid() == uid) {
                    match admin(socket, &node).await {
                        Ok(true) => break,
                        Ok(false) => (),
                        Err(e) => tracing::debug!(%e,"admin request failed"),
                    }
                }
            }
            fs::remove_file(path).await?;
        }
        _ => {
            return Err(std::io::Error::other(
                "expected start [--new-mesh], invite, join <token>, remove <id>, or leave",
            ));
        }
    }
    Ok(())
}

async fn admin(mut socket: UnixStream, node: &Node) -> Result<bool> {
    use tokio::time::{Duration, timeout};
    let budget = Duration::from_secs(3);
    let mut line = String::new();
    timeout(
        budget,
        BufReader::new((&mut socket).take(8193)).read_line(&mut line),
    )
    .await??;
    if line.len() > 8192 {
        return Err(std::io::Error::other("admin command too long"));
    }
    let cmd: Vec<String> = serde_json::from_str(&line)?;
    let result = timeout(Duration::from_secs(25), async {
        match cmd.as_slice() {
            [s] if s == "invite" => node.invite().await,
            [s, id] if s == "remove" => node.remove(id).await.map(|_| "ok".into()),
            [s] if s == "leave" => node.leave().await.map(|_| "ok".into()),
            _ => Err(std::io::Error::other("invalid admin command")),
        }
    })
    .await
    .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()));
    let quit = result.is_ok() && cmd.first().is_some_and(|s| s == "leave");
    let reply = serde_json::to_vec(&result.map_err(|e| e.to_string()))?;
    let _ = timeout(budget, socket.write_all(&reply)).await;
    Ok(quit)
}
