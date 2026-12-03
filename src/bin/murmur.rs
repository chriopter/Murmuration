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
        Some("invite" | "leave" | "remove" | "members" | "status") => {
            let answer = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                let mut socket = UnixStream::connect(path).await?;
                socket.write_all(&serde_json::to_vec(&args)?).await?;
                socket.shutdown().await?;
                let mut reply = String::new();
                BufReader::new(socket).read_line(&mut reply).await?;
                let result: std::result::Result<String, String> = serde_json::from_str(&reply)?;
                println!("{}", result.map_err(std::io::Error::other)?);
                Ok::<_, std::io::Error>(())
            })
            .await;
            match (answer, remove_command(&args)) {
                (Ok(done), _) => done?,
                (Err(_), Some(repeat)) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!("no answer in time; {}", unknown_outcome(&repeat)),
                    ));
                }
                (Err(e), None) => return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, e)),
            }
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
                "expected start [--new-mesh], invite, join <token>, members, status, remove <id> <generation>, or leave",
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
            [s] if s == "members" => Ok(members(node).await),
            [s] if s == "status" => Ok(status(node).await),
            [s, id, generation] if s == "remove" => node
                .remove_id(number(id)?, number(generation)?)
                .await
                .map(|_| "ok".into()),
            [s, _] if s == "remove" => Err(std::io::Error::other(
                "remove takes the id and the generation of the member: murmur remove <id> <generation>, as murmur members lists them",
            )),
            [s] if s == "leave" => node.leave().await.map(|_| "ok".into()),
            _ => Err(std::io::Error::other("invalid admin command")),
        }
    })
    .await
    .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()));
    // A remove whose outcome is unknown may still take effect: say what to check, and the command to repeat.
    let result = match (result, remove_command(&cmd)) {
        (Err(e), Some(repeat)) if e.kind() == std::io::ErrorKind::TimedOut => Err(
            std::io::Error::new(e.kind(), format!("{e}; {}", unknown_outcome(&repeat))),
        ),
        (result, _) => result,
    };
    let quit = result.is_ok() && cmd.first().is_some_and(|s| s == "leave");
    let reply = serde_json::to_vec(&result.map_err(|e| e.to_string()))?;
    let _ = timeout(budget, socket.write_all(&reply)).await;
    Ok(quit)
}

fn number(s: &str) -> Result<u64> {
    s.parse()
        .map_err(|_| std::io::Error::other(format!("not a number: {s}")))
}

// The command that repeats a remove by id and generation.
fn remove_command(args: &[String]) -> Option<String> {
    match args {
        [s, id, generation] if s == "remove" => Some(format!("murmur remove {id} {generation}")),
        _ => None,
    }
}

fn unknown_outcome(repeat: &str) -> String {
    format!(
        "the outcome is unknown, the remove may still take effect: run `murmur members`; if the member is still listed with that id and generation, repeat exactly: {repeat}"
    )
}

// The members as the leader has them, after a read barrier; this node's own view, marked so, if it fails.
async fn members(node: &Node) -> String {
    let mut out = match node.read_barrier().await {
        Ok(()) => String::new(),
        Err(e) => format!("# this node's own view, not confirmed with the leader: {e}\n"),
    };
    out.push_str("id\tgeneration\tname\tzone\tlive\tretired");
    for m in node.members() {
        out.push_str(&format!(
            "\n{}\t{}\t{}\t{}\t{}\t{}",
            m.id, m.generation, m.name, m.zone, m.live, m.retired
        ));
    }
    out
}

// The members, this node, and whether the mesh may be stopped for an update now.
async fn status(node: &Node) -> String {
    let mut out = members(node).await;
    out.push_str(&format!(
        "\nthis node: {}, leaving: {}",
        node.id(),
        node.leaving()
    ));
    if let Some(n) = node.handover_pending().await {
        out.push_str(&format!("\nremoved; rows still to hand over: {n}"));
    }
    if let Some(fault) = node.fault() {
        out.push_str(&format!("\nfault: {fault}"));
    }
    match node.upgrade_blockers().await {
        Ok(why) if why.is_empty() => out.push_str("\nsafe to upgrade: yes"),
        Ok(why) => {
            out.push_str("\nsafe to upgrade: no");
            for w in why {
                out.push_str(&format!("\n- {w}"));
            }
        }
        Err(e) => out.push_str(&format!("\nsafe to upgrade: unknown ({e})")),
    }
    out
}

#[test]
fn a_remove_whose_outcome_is_unknown_names_the_command_to_repeat() {
    let args: Vec<String> = ["remove", "17", "5"].map(String::from).to_vec();
    let repeat = remove_command(&args).unwrap();
    assert_eq!(repeat, "murmur remove 17 5");
    assert!(unknown_outcome(&repeat).ends_with("repeat exactly: murmur remove 17 5"));
    assert_eq!(remove_command(&["remove".into(), "peer".into()]), None);
    assert_eq!(remove_command(&["leave".into()]), None);
}
