use murmuration::{Config, Node, Result};
use std::{env, fs, os::unix::fs::PermissionsExt};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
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
    let cfg = Config::from_toml(&fs::read_to_string(
        env::var("MURMURATION_CONFIG").unwrap_or_else(|_| "murmuration.toml".into()),
    )?)?;
    let path = cfg.node.data_dir.join("admin.sock");
    match args.first().map(String::as_str) {
        Some("invite" | "leave" | "remove") => {
            let mut socket = UnixStream::connect(path).await?;
            socket.write_all(&serde_json::to_vec(&args)?).await?;
            socket.shutdown().await?;
            let mut reply = String::new();
            BufReader::new(socket).read_line(&mut reply).await?;
            let result: std::result::Result<String, String> = serde_json::from_str(&reply)?;
            println!("{}", result.map_err(std::io::Error::other)?);
        }
        Some("start" | "join") => {
            fs::create_dir_all(&cfg.node.data_dir)?;
            if path.exists() {
                if UnixStream::connect(&path).await.is_ok() {
                    return Err(std::io::Error::other("node already running"));
                }
                fs::remove_file(&path)?
            }
            let listener = UnixListener::bind(&path)?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
            let node = match args.as_slice() {
                [s] if s == "start" => Node::start(cfg).await?,
                [s, token] if s == "join" => Node::join(cfg, token).await?,
                _ => return Err(std::io::Error::other("expected start or join <token>")),
            };
            loop {
                let (socket, _) = listener.accept().await?;
                if socket.peer_cred()?.uid()
                    != fs::metadata(&path).map(|m| std::os::unix::fs::MetadataExt::uid(&m))?
                {
                    continue;
                }
                let mut stream = BufReader::new(socket);
                let mut line = String::new();
                stream.read_line(&mut line).await?;
                let Ok(cmd) = serde_json::from_str::<Vec<String>>(&line) else {
                    continue;
                };
                let result = match cmd.as_slice() {
                    [s] if s == "invite" => node.invite().await,
                    [s, id] if s == "remove" => node.remove(id).await.map(|_| "ok".into()),
                    [s] if s == "leave" => node.leave().await.map(|_| "ok".into()),
                    _ => Err(std::io::Error::other("invalid admin command")),
                };
                let quit = result.is_ok() && cmd[0] == "leave";
                let reply = serde_json::to_vec(&result.map_err(|e| e.to_string()))?;
                let _ = stream.get_mut().write_all(&reply).await;
                if quit {
                    break;
                }
            }
            fs::remove_file(path)?;
        }
        _ => {
            return Err(std::io::Error::other(
                "expected start, invite, join <token>, remove <id>, or leave",
            ));
        }
    }
    Ok(())
}
