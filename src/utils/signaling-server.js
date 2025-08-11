// 信令服务器：signaling-server.js
import { WebSocketServer } from 'ws'; // Node.js 20 支持 ES 模块导入

// 创建 WebSocket 服务器，监听 8080 端口
const wss = new WebSocketServer({ port: 8080 });

// 存储连接的客户端（使用 Set 替代数组，更适合频繁增删操作）
const clients = new Set();

// 服务器启动成功回调
wss.on('listening', () => {
    console.log(`信令服务器运行在 ws://localhost:${wss.address().port}`);
});

// 处理新连接
wss.on('connection', (ws) => {
    // 将新客户端添加到集合
    clients.add(ws);
    console.log(`新客户端连接，当前总数：${clients.size}`);

    // 处理客户端发送的消息
    ws.on('message', (data, isBinary) => {
        // 转发消息给所有其他在线客户端
        clients.forEach((client) => {
            // 排除发送者自身，且只给处于 OPEN 状态的客户端发送
            if (client !== ws && client.readyState === WebSocketServer.OPEN) {
                // 根据原始数据格式转发（二进制/文本）
                client.send(data, { binary: isBinary });
            }
        });
    });

    // 处理客户端断开连接
    ws.on('close', (code, reason) => {
        clients.delete(ws);
        console.log(
            `客户端断开（代码：${code}，原因：${reason.toString()}），当前总数：${clients.size}`,
        );
    });

    // 处理连接错误
    ws.on('error', (err) => {
        console.error('客户端连接错误：', err);
    });
});

// 处理服务器错误
wss.on('error', (err) => {
    console.error('服务器错误：', err);
});
