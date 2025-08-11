// 调用tauri的方法,暴露结果给vue3
// 注意：在vue3中，需要使用async/await来调用tauri的方法

import { invoke } from '@tauri-apps/api/core';
import { platform } from '@tauri-apps/plugin-os';

console.log('__TAURI_INTERNALS__', '__TAURI_INTERNALS__' in window);
function tauriInvoke() {
    if ('__TAURI_INTERNALS__' in window) {
        return invoke;
    } else {
        console.error('警告：没有invoke属性，不是在tauri环境下');
        return undefined;
    }
}
if ('__TAURI_INTERNALS__' in window) {
    invoke('test').then((res) => {
        console.log(res);
    });

    invoke('get_system_info')
        .then((res) => {
            console.log('系统信息:', res);
        })
        .catch((err) => {
            console.error('获取系统信息失败:', err);
        });
    // 当设置 `"withGlobalTauri": true` 时，你可以用
    // const { platform } = window.__TAURI__.os;

    const currentPlatform = platform();
    console.log("tauri 调用系统信息", currentPlatform);
    // 将 "windows" 输出到控制台
}

export default tauriInvoke;
