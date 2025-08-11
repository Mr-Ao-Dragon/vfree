// Prevents additional console window on Windows in release, DO NOT REMOVE!!
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use tauri::{
    command,
    State,
    window::Window,
};
use webrtc::{
    api::{
        APIBuilder,
        media_engine::{MediaEngine, MIME_TYPE_H264},
    },
    data_channel::{
        RTCDataChannel,
        data_channel_init::RTCDataChannelInit,
    },
    ice_transport::{
        ice_candidate::RTCIceCandidate,
        ice_server::RTCIceServer,
    },
    peer_connection::{
        configuration::RTCConfiguration,
        peer_connection_state::RTCPeerConnectionState,
        sdp::session_description::{RTCSdpType, RTCSessionDescription},
        RTCPeerConnection,
    },
};

// 全局状态管理
#[derive(Default)]
struct WebrtcStateInner {
    peer_connection: Option<Arc<RTCPeerConnection>>,
    data_channel: Option<Arc<RTCDataChannel>>,
}

#[derive(Clone)]
struct WebrtcState(Arc<Mutex<WebrtcStateInner>>);

impl WebrtcState {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(WebrtcStateInner::default())))
    }
}

// 数据结构定义 - 前后端通信使用
#[derive(Debug, Serialize, Deserialize)]
pub struct SdpMessage {
    pub sdp: String,
    pub type_: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IceCandidateMessage {
    pub candidate: String,
    pub sdp_mline_index: u32,
    pub sdp_mid: Option<String>,
}

// 初始化WebRTC
#[command]
async fn init_webrtc(window: Window, state: State<WebrtcState>) -> Result<String, String> {
    // 创建媒体引擎
    let mut media_engine = MediaEngine::default();

    // 注册H.264编码器（即使只用于数据通道，也建议初始化媒体引擎）
    media_engine.register_default_codecs()
        .map_err(|e| format!("媒体引擎初始化失败: {}", e))?;

    // 创建API构建器
    let api = APIBuilder::new()
        .with_media_engine(media_engine)
        .build();

    // 配置ICE服务器
    let config = RTCConfiguration {
        ice_servers: vec![RTCIceServer {
            urls: vec!["stun:stun.l.google.com:19302".to_string()],
            ..Default::default()
        }],
        ..Default::default()
    };

    // 创建PeerConnection
    let peer_connection = api.new_peer_connection(config)
        .await
        .map_err(|e| format!("创建PeerConnection失败: {}", e))?;
    let pc = Arc::new(peer_connection);

    // 保存到全局状态
    state.0.lock().unwrap().peer_connection = Some(pc.clone());

    // 监听ICE候选者并发送给前端
    let pc_clone = pc.clone();
    let window_clone = window.clone();
    tokio::spawn(async move {
        let mut ice_candidate_event = pc_clone.on_ice_candidate();
        while let Some(candidate) = ice_candidate_event.recv().await {
            if let Some(candidate) = candidate {
                let msg = IceCandidateMessage {
                    candidate: candidate.candidate,
                    sdp_mline_index: candidate.sdp_mline_index,
                    sdp_mid: candidate.sdp_mid,
                };
                let _ = window_clone.emit("ice_candidate", msg);
            }
        }
    });

    // 监听数据通道
    let pc_clone = pc.clone();
    let window_clone = window.clone();
    tokio::spawn(async move {
        let mut data_channel_event = pc_clone.on_data_channel();
        while let Some(dc) = data_channel_event.recv().await {
            let data_channel = dc.channel();
            let _ = window_clone.emit("data_channel_opened", ());

            // 监听消息
            let dc_clone = data_channel.clone();
            let window_clone2 = window_clone.clone();
            tokio::spawn(async move {
                let mut message_event = dc_clone.on_message();
                while let Some(msg) = message_event.recv().await {
                    if let Ok(text) = String::from_utf8(msg.data) {
                        let _ = window_clone2.emit("message_received", text);
                    }
                }
            });

            // 更新全局状态
            state.0.lock().unwrap().data_channel = Some(data_channel);
        }
    });

    // 监听连接状态变化
    let pc_clone = pc.clone();
    let window_clone = window.clone();
    tokio::spawn(async move {
        let mut state_change_event = pc_clone.on_connection_state_change();
        while let Some(state) = state_change_event.recv().await {
            let _ = window_clone.emit("connection_state", format!("{:?}", state));

            if state == RTCPeerConnectionState::Failed {
                let _ = window_clone.emit("connection_error", "连接失败，请重试");
            } else if state == RTCPeerConnectionState::Connected {
                // 连接成功时创建数据通道（仅发起方需要）
                let init = RTCDataChannelInit {
                    ordered: Some(true),
                    ..Default::default()
                };

                if let Ok(dc) = pc_clone.create_data_channel("chat", Some(init)).await {
                    let _ = window_clone.emit("data_channel_created", ());
                    state.0.lock().unwrap().data_channel = Some(dc);
                }
            }
        }
    });

    Ok("WebRTC初始化成功".to_string())
}

// 创建Offer
#[command]
async fn create_offer(state: State<WebrtcState>) -> Result<SdpMessage, String> {
    let state_inner = state.0.lock().map_err(|e| format!("获取状态锁失败: {}", e))?;
    let pc = state_inner.peer_connection
        .as_ref()
        .ok_or("PeerConnection未初始化".to_string())?
        .clone();
    drop(state_inner); // 尽早释放锁

    let offer = pc.create_offer(None).await
        .map_err(|e| format!("创建offer失败: {}", e))?;

    pc.set_local_description(offer.clone()).await
        .map_err(|e| format!("设置本地描述失败: {}", e))?;

    Ok(SdpMessage {
        sdp: offer.sdp,
        type_: "offer".to_string(),
    })
}

// 创建Answer
#[command]
async fn create_answer(state: State<WebrtcState>) -> Result<SdpMessage, String> {
    let state_inner = state.0.lock().map_err(|e| format!("获取状态锁失败: {}", e))?;
    let pc = state_inner.peer_connection
        .as_ref()
        .ok_or("PeerConnection未初始化".to_string())?
        .clone();
    drop(state_inner);

    let answer = pc.create_answer(None).await
        .map_err(|e| format!("创建answer失败: {}", e))?;

    pc.set_local_description(answer.clone()).await
        .map_err(|e| format!("设置本地描述失败: {}", e))?;

    Ok(SdpMessage {
        sdp: answer.sdp,
        type_: "answer".to_string(),
    })
}

// 设置远程SDP
#[command]
async fn set_remote_sdp(
    sdp_msg: SdpMessage,
    state: State<WebrtcState>,
) -> Result<(), String> {
    let state_inner = state.0.lock().map_err(|e| format!("获取状态锁失败: {}", e))?;
    let pc = state_inner.peer_connection
        .as_ref()
        .ok_or("PeerConnection未初始化".to_string())?
        .clone();
    drop(state_inner);

    let sdp_type = match sdp_msg.type_.as_str() {
        "offer" => RTCSdpType::Offer,
        "answer" => RTCSdpType::Answer,
        _ => return Err(format!("无效的SDP类型: {}", sdp_msg.type_)),
    };

    let remote_sdp = RTCSessionDescription {
        sdp: sdp_msg.sdp,
        type_,
    };

    pc.set_remote_description(remote_sdp).await
        .map_err(|e| format!("设置远程描述失败: {}", e))?;

    Ok(())
}

// 添加ICE候选者
#[command]
async fn add_ice_candidate(
    candidate_msg: IceCandidateMessage,
    state: State<WebrtcState>,
) -> Result<(), String> {
    let state_inner = state.0.lock().map_err(|e| format!("获取状态锁失败: {}", e))?;
    let pc = state_inner.peer_connection
        .as_ref()
        .ok_or("PeerConnection未初始化".to_string())?
        .clone();
    drop(state_inner);

    let candidate = RTCIceCandidate {
        candidate: candidate_msg.candidate,
        sdp_mline_index: candidate_msg.sdp_mline_index,
        sdp_mid: candidate_msg.sdp_mid,
        ..Default::default()
    };

    pc.add_ice_candidate(candidate).await
        .map_err(|e| format!("添加ICE候选者失败: {}", e))?;

    Ok(())
}

// 发送消息
#[command]
async fn send_message(text: String, state: State<WebrtcState>) -> Result<(), String> {
    let state_inner = state.0.lock().map_err(|e| format!("获取状态锁失败: {}", e))?;
    let data_channel = state_inner.data_channel
        .as_ref()
        .ok_or("数据通道未建立".to_string())?
        .clone();
    drop(state_inner);

    data_channel.send_text(&text).await
        .map_err(|e| format!("发送消息失败: {}", e))?;

    Ok(())
}

fn main() {
    tauri::Builder::default()
        .manage(WebrtcState::new())
        .invoke_handler(tauri::generate_handler![
            init_webrtc,
            create_offer,
            create_answer,
            set_remote_sdp,
            add_ice_candidate,
            send_message,
            test
        ])
        .run(tauri::generate_context!())
        .expect("运行Tauri应用失败");
}



// fn main() {
//     // vfree_lib::run();
//     tauri::Builder::default()
//         .plugin(tauri_plugin_os::init())
//         .invoke_handler(tauri::generate_handler![
//             test
//         ])
//         .run(tauri::generate_context!())
//         .expect("错误运行app");
// }

#[tauri::command]
fn test() -> String {
    "test测试后端代码".to_string()
}