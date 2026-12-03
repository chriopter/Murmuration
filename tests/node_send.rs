use murmur::{Config, Node, Row, Value};
use tokio::{io::AsyncRead, net::TcpListener};

#[test]
fn node_api_futures_are_send() {
    // Type-check the spawned task without starting nodes or performing any I/O.
    fn spawn<R: AsyncRead + Unpin + Send + 'static>(
        node: Node,
        cfg: Config,
        socket: TcpListener,
        found_socket: TcpListener,
        row: Row,
        mut reader: R,
    ) -> tokio::task::JoinHandle<murmur::Result<()>> {
        tokio::spawn(async move {
            let table = row.id.clone();
            let id = row.value.clone();
            let hints = vec![node.id()];
            let params = vec![Value::Text(id.clone())];

            Node::found(cfg.clone()).await?;
            Node::found_from_listener(cfg.clone(), found_socket).await?;
            Node::start(cfg.clone()).await?;
            Node::from_listener(cfg.clone(), socket).await?;
            let authorization = murmur::Authorization::from_text(&id)?;
            Node::join(cfg, &authorization).await?;
            node.put_stray(&table, row.clone(), &[]).await?;
            node.put_stray_reader(&table, row, &mut reader, &[]).await?;
            node.delete_stray(&table, &id).await?;
            node.delete_stray_on(&table, &id, &hints).await?;
            node.get_stray_from_ids(&table, &id, &hints).await?;
            node.open_stray_file_from(&table, &id, None).await?;
            node.query_stray(&table, &id, &params, &id, 1, &[]).await?;
            node.execute_synced(&id, &params).await?;
            node.transaction_synced(vec![(id.clone(), params)]).await?;
            node.remove(&id).await?;
            node.leave().await?;
            node.stop().await
        })
    }

    let _ = spawn::<&[u8]>;
}
