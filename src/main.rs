use futures::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use uuid::Uuid;
use warp::ws::Message;

use warp::Filter;

type Rooms =
    Arc<RwLock<HashMap<String, HashMap<Uuid, tokio::sync::mpsc::UnboundedSender<Message>>>>>;
#[tokio::main]
async fn main() {
    let rooms: Rooms = Arc::new(RwLock::new(HashMap::new()));

    let clients_filter = warp::any().map(move || rooms.clone());

    let ws_route = warp::path("ws")
        .and(warp::path::param::<String>())
        .and(warp::ws())
        .and(clients_filter)
        .map(|room_id: String, ws: warp::ws::Ws, rooms| {
            ws.on_upgrade(move |socket| handle_connection(socket, room_id, rooms))
        });

    println!("WebSocket server running at ws://127.0.0.1:3030/ws");
    warp::serve(ws_route).run(([127, 0, 0, 1], 3030)).await;
}

async fn handle_connection(ws: warp::ws::WebSocket, room_id: String, rooms: Rooms) {
    let (mut ws_tx, mut ws_rx) = ws.split();
    let client_id = Uuid::new_v4();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

    {
        let mut guard = rooms.write().await;
        guard
            .entry(room_id.clone())
            .or_insert_with(HashMap::new)
            .insert(client_id, tx.clone());
    }
    println!("Client {} joined room {}", client_id, room_id);

    // 发送任务：监听 rx，然后发送给客户端浏览器
    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    // 接收客户端消息并广播
    while let Some(result) = ws_rx.next().await {
        if let Ok(msg) = result {
            if msg.is_text() || msg.is_binary() {
                let guard = rooms.read().await;
                if let Some(room) = guard.get(&room_id) {
                    for (_uid, client) in room.iter() {
                        let _ = client.send(msg.clone());
                    }
                }
            }
        } else {
            break;
        }
    }

    // 删除断开的客户端
    {
        let mut guard = rooms.write().await;
        if let Some(room) = guard.get_mut(&room_id) {
            room.remove(&client_id);

            if room.is_empty() {
                guard.remove(&room_id);
            }
        }
    }

    println!("Client {} left room {}", client_id, room_id);

    send_task.abort();
}
