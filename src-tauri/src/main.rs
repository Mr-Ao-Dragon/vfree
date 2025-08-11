// src-tauri/src/main.rs
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use tauri::{Manager, Window};
use tauri::Emitter; // bring emit() into scope
use tokio::sync::Mutex;
use futures_util::{StreamExt, SinkExt};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message as WsMessage};
use url::Url;
use base64::engine::general_purpose::STANDARD as BASE64_ENGINE;
use base64::Engine as _; // bring encode into scope

// webrtc-rs
use webrtc::api::APIBuilder;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::data_channel::data_channel_init::RTCDataChannelInit;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;

type WsWrite = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    WsMessage,
>;

#[derive(Serialize, Deserialize, Debug)]
struct SigMsg {
    #[serde(rename = "type")]
    ttype: String, // "offer"|"answer"|"ice"
    from: String,
    to: String,
    sdp: Option<serde_json::Value>,
    candidate: Option<serde_json::Value>,
}

#[derive(Default)]
struct ClientState {
    client_id: String,
    ws_write: Option<Arc<Mutex<WsWrite>>>,
    pc: Option<Arc<RTCPeerConnection>>,
    dc: Option<Arc<RTCDataChannel>>,
    // current peer target id (used for sending ICE candidates)
    pending_target: Option<String>,
}

#[tauri::command]
async fn set_client_id(state: tauri::State<'_, Arc<Mutex<ClientState>>>, id: String) -> Result<(), String> {
    let mut s = state.lock().await;
    s.client_id = id;
    Ok(())
}

/// Connect to signaling server ws://host:8000/ws/{client_id}
#[tauri::command]
async fn connect_signaling(
    state: tauri::State<'_, Arc<Mutex<ClientState>>>,
    window: Window,
    server_base: String,
) -> Result<(), String> {
    // build url string and pass &str to connect_async
    let client_id = {
        let s = state.lock().await;
        s.client_id.clone()
    };
    if client_id.is_empty() {
        return Err("client_id not set".into());
    }

    let base = server_base.trim_end_matches('/');
    let full = format!("{}/{}", base, client_id);

    // connect_async accepts &str or String
    let (ws_stream, _resp) = connect_async(full.as_str()).await.map_err(|e| e.to_string())?;
    let (write, mut read) = ws_stream.split();
    let write = Arc::new(Mutex::new(write));

    {
        let mut s = state.lock().await;
        s.ws_write = Some(write.clone());
    }

    // spawn read loop to handle signaling messages
    let st = state.inner().clone();
    let win = window.clone();
    tauri::async_runtime::spawn(async move {
        while let Some(item) = read.next().await {
            match item {
                Ok(WsMessage::Text(txt)) => {
                    if let Ok(msg) = serde_json::from_str::<SigMsg>(&txt) {
                        match msg.ttype.as_str() {
                            "offer" => {
                                if let Err(e) = handle_offer(&st, &win, msg).await {
                                    eprintln!("[signal] handle_offer error: {}", e);
                                }
                            }
                            "answer" => {
                                if let Err(e) = handle_answer(&st, msg).await {
                                    eprintln!("[signal] handle_answer error: {}", e);
                                }
                            }
                            "ice" => {
                                if let Err(e) = handle_ice(&st, msg).await {
                                    eprintln!("[signal] handle_ice error: {}", e);
                                }
                            }
                            other => {
                                eprintln!("[signal] unknown signaling type: {}", other);
                            }
                        }
                    } else {
                        eprintln!("[signal] invalid signaling payload: {}", txt);
                    }
                }
                Ok(WsMessage::Close(_)) => {
                    println!("[signal] signaling closed by server");
                    break;
                }
                Ok(_) => {}
                Err(e) => {
                    eprintln!("[signal] ws read error: {}", e);
                    break;
                }
            }
        }
        println!("[signal] read loop ended");
    });

    Ok(())
}

/// helper: create RTCPeerConnection + DataChannel (offerer side) and register callbacks
async fn make_pc_and_dc(
    state: &Arc<Mutex<ClientState>>,
    window: &Window,
    target: String, // immediate target for on_ice_candidate sends
) -> Result<(Arc<RTCPeerConnection>, Arc<RTCDataChannel>), String> {
    let api = APIBuilder::new().build();
    let config = RTCConfiguration {
        ice_servers: vec![RTCIceServer {
            urls: vec!["stun:stun.l.google.com:19302".to_owned()],
            ..Default::default()
        }],
        ..Default::default()
    };

    let pc = Arc::new(api.new_peer_connection(config).await.map_err(|e| e.to_string())?);

    // we need to send local ICE candidates to remote via signaling as they appear (Trickle ICE)
    {
        let st = state.clone();
        let tgt = target.clone();
        pc.on_ice_candidate(Box::new(move |c| {
            let st = st.clone();
            let tgt = tgt.clone();
            Box::pin(async move {
                if let Some(candidate) = c {
                    if let Ok(cand_json) = candidate.to_json() {
                        // prepare signaling message
                        let mut s = st.lock().await;
                        if let Some(ws) = &s.ws_write {
                            let sig = SigMsg {
                                ttype: "ice".into(),
                                from: s.client_id.clone(),
                                to: tgt.clone(),
                                sdp: None,
                                candidate: Some(serde_json::to_value(&cand_json).unwrap_or_default()),
                            };
                            if let Ok(txt) = serde_json::to_string(&sig) {
                                let mut w = ws.lock().await;
                                let _ = w.send(WsMessage::Text(txt.into())).await;
                            }
                        }
                    }
                }
            })
        }));
    }

    // create data channel
    let init = RTCDataChannelInit {
        ..Default::default()
    };
    // create_data_channel returns Arc<RTCDataChannel> in webrtc-rs
    let dc = pc.create_data_channel("p2p-data", Some(init)).await.map_err(|e| e.to_string())?;

    // on_open
    {
        let win = window.clone();
        let label = dc.label().to_string();
        dc.on_open(Box::new(move || {
            let win = win.clone();
            let label = label.clone();
            Box::pin(async move {
                // emit event to frontend
                let _ = win.emit("p2p_open", label);
            })
        }));
    }

    // on_message
    {
        let win = window.clone();
        dc.on_message(Box::new(move |msg| {
            let win = win.clone();
            let data = msg.data.clone();
            Box::pin(async move {
                if let Ok(s) = String::from_utf8(data.to_vec()) {
                    let _ = win.emit("p2p_message", s);
                } else {
                    let b64 = BASE64_ENGINE.encode(&data);
                    let data_url = format!("data:application/octet-stream;base64,{}", b64);
                    let _ = win.emit("p2p_message", data_url);
                }
            })
        }));
    }

    Ok((pc, dc))
}

/// Command: create offer (requires Window to be provided by Tauri)
#[tauri::command]
async fn create_offer_with_window(
    state: tauri::State<'_, Arc<Mutex<ClientState>>>,
    window: Window,
    target: String,
) -> Result<(), String> {
    // create pc and dc and register callbacks (we will send ICE candidates to `target`)
    let (pc, dc) = make_pc_and_dc(&state.inner(), &window, target.clone()).await?;

    // create offer
    let offer = pc.create_offer(None).await.map_err(|e| e.to_string())?;
    pc.set_local_description(offer).await.map_err(|e| e.to_string())?;

    // wait for ICE gather complete
    let mut gather_complete = pc.gathering_complete_promise().await;
    gather_complete.recv().await;

    let local = pc.local_description().await.ok_or("no local description")?;
    let sdp_val = serde_json::to_value(&local).map_err(|e| e.to_string())?;

    // store pc/dc and pending_target
    {
        let mut s = state.lock().await;
        s.pc = Some(pc.clone());
        s.dc = Some(dc.clone());
        s.pending_target = Some(target.clone());
    }

    // send offer via signaling WS
    {
        let s = state.lock().await;
        if let Some(ws) = &s.ws_write {
            let msg = SigMsg {
                ttype: "offer".into(),
                from: s.client_id.clone(),
                to: target.clone(),
                sdp: Some(sdp_val),
                candidate: None,
            };
            let txt = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
            let mut w = ws.lock().await;
            w.send(WsMessage::Text(txt.into())).await.map_err(|e| e.to_string())?;
        } else {
            return Err("no signaling connection".into());
        }
    }

    Ok(())
}

/// handle incoming offer: set remote desc, create answer, send back
async fn handle_offer(state: &Arc<Mutex<ClientState>>, window: &Window, msg: SigMsg) -> Result<(), String> {
    let api = APIBuilder::new().build();
    let config = RTCConfiguration {
        ice_servers: vec![RTCIceServer {
            urls: vec!["stun:stun.l.google.com:19302".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let pc = Arc::new(api.new_peer_connection(config).await.map_err(|e| e.to_string())?);

    // when remote creates a datachannel, capture it
    {
        let win = window.clone();
        pc.on_data_channel(Box::new(move |d| {
            let win = win.clone();
            Box::pin(async move {
                let dc = d; // d is RTCDataChannel (Arc)
                let label = dc.label().to_string();

                // on_open
                {
                    let win2 = win.clone();
                    let lbl = label.clone();
                    dc.on_open(Box::new(move || {
                        let win2 = win2.clone();
                        let lbl = lbl.clone();
                        Box::pin(async move {
                            let _ = win2.emit("p2p_open", lbl);
                        })
                    }));
                }

                // on_message
                {
                    let win2 = win.clone();
                    dc.on_message(Box::new(move |m| {
                        let win2 = win2.clone();
                        let data = m.data.clone();
                        Box::pin(async move {
                            if let Ok(s) = String::from_utf8(data.to_vec()) {
                                let _ = win2.emit("p2p_message", s);
                            } else {
                                let b64 = BASE64_ENGINE.encode(&data);
                                let data_url = format!("data:application/octet-stream;base64,{}", b64);
                                let _ = win2.emit("p2p_message", data_url);
                            }
                        })
                    }));
                }
            })
        }));
    }

    // on_ice_candidate: send local candidates back to offerer (msg.from)
    {
        let st = state.clone();
        let target = msg.from.clone();
        pc.on_ice_candidate(Box::new(move |c| {
            let st = st.clone();
            let target = target.clone();
            Box::pin(async move {
                if let Some(cand) = c {
                    if let Ok(cand_json) = cand.to_json() {
                        let mut s = st.lock().await;
                        if let Some(ws) = &s.ws_write {
                            let sig = SigMsg {
                                ttype: "ice".into(),
                                from: s.client_id.clone(),
                                to: target.clone(),
                                sdp: None,
                                candidate: Some(serde_json::to_value(&cand_json).unwrap_or_default()),
                            };
                            if let Ok(txt) = serde_json::to_string(&sig) {
                                let mut w = ws.lock().await;
                                let _ = w.send(WsMessage::Text(txt.into())).await;
                            }
                        }
                    }
                }
            })
        }));
    }

    // set remote description (offer)
    if let Some(sdp_val) = msg.sdp {
        let desc: RTCSessionDescription = serde_json::from_value(sdp_val).map_err(|e| e.to_string())?;
        pc.set_remote_description(desc).await.map_err(|e| e.to_string())?;
    } else {
        return Err("offer missing sdp".into());
    }

    // create answer
    let answer = pc.create_answer(None).await.map_err(|e| e.to_string())?;
    pc.set_local_description(answer).await.map_err(|e| e.to_string())?;

    // wait gather complete
    let mut gather = pc.gathering_complete_promise().await;
    gather.recv().await;

    // send answer via signaling
    let local = pc.local_description().await.ok_or("no local_description")?;
    let sdp_val = serde_json::to_value(&local).map_err(|e| e.to_string())?;

    {
        let mut s = state.lock().await;
        s.pc = Some(pc.clone());
        // store pending_target as the offerer so when our ICE candidates are generated we send to them
        s.pending_target = Some(msg.from.clone());
        if let Some(ws) = &s.ws_write {
            let reply = SigMsg {
                ttype: "answer".into(),
                from: s.client_id.clone(),
                to: msg.from.clone(),
                sdp: Some(sdp_val),
                candidate: None,
            };
            let txt = serde_json::to_string(&reply).map_err(|e| e.to_string())?;
            let mut w = ws.lock().await;
            w.send(WsMessage::Text(txt.into())).await.map_err(|e| e.to_string())?;
        }
    }

    Ok(())
}

/// handle incoming answer: set remote description
async fn handle_answer(state: &Arc<Mutex<ClientState>>, msg: SigMsg) -> Result<(), String> {
    if let Some(sdp_val) = msg.sdp {
        let desc: RTCSessionDescription = serde_json::from_value(sdp_val).map_err(|e| e.to_string())?;
        let s = state.lock().await;
        if let Some(pc) = &s.pc {
            pc.set_remote_description(desc).await.map_err(|e| e.to_string())?;
        } else {
            return Err("no pc found to set remote answer".into());
        }
    }
    Ok(())
}

/// handle incoming remote ICE candidate: add to local pc
async fn handle_ice(state: &Arc<Mutex<ClientState>>, msg: SigMsg) -> Result<(), String> {
    if let Some(cand_val) = msg.candidate {
        let cand: RTCIceCandidateInit = serde_json::from_value(cand_val).map_err(|e| e.to_string())?;
        let s = state.lock().await;
        if let Some(pc) = &s.pc {
            pc.add_ice_candidate(cand).await.map_err(|e| e.to_string())?;
        } else {
            // no pc yet, could queue candidate - omitted for brevity
        }
    }
    Ok(())
}

/// send string payload via established DataChannel
#[tauri::command]
async fn send_p2p(state: tauri::State<'_, Arc<Mutex<ClientState>>>, payload: String) -> Result<(), String> {
    let s = state.lock().await;
    if let Some(dc) = &s.dc {
        dc.send_text(payload).await.map_err(|e| e.to_string())?;
        Ok(())
    } else {
        Err("no datachannel".into())
    }
}

fn main() {
    let state = Arc::new(Mutex::new(ClientState::default()));

    tauri::Builder::default()
        .manage(state)
        .invoke_handler(tauri::generate_handler![
            set_client_id,
            connect_signaling,
            create_offer_with_window,
            send_p2p
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri app");
}
