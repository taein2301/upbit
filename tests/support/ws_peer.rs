use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

pub struct Peer {
    socket: WebSocketStream<TcpStream>,
    pub authorization: Option<String>,
}

impl Peer {
    pub async fn accept(listener: &TcpListener) -> Result<Self> {
        let (stream, _) = listener.accept().await?;
        let mut authorization = None;
        let capture = |request: &Request, response: Response| {
            authorization = request
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            Ok(response)
        };
        let socket = accept_hdr_async(stream, capture).await?;
        Ok(Self {
            socket,
            authorization,
        })
    }

    pub async fn read(&mut self) -> Result<Value> {
        let frame = self.socket.next().await.context("client disconnected")??;
        Ok(serde_json::from_slice(&frame.into_data())?)
    }

    pub async fn send(&mut self, value: Value) -> Result<()> {
        self.socket
            .send(Message::Binary(serde_json::to_vec(&value)?.into()))
            .await?;
        Ok(())
    }
}
