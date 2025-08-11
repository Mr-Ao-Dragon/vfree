<template>
    <div>
        <div>
            <input v-model="clientId" placeholder="Your client id (clientA)" />
            <input
                v-model="serverBase"
                placeholder="Signaling base (ws://host:8000/ws)"
            />
            <input v-model="targetId" placeholder="Peer id (clientB)" />
            <button @click="setId">Set ID</button>
            <button @click="connect">Connect Signaling</button>
            <button @click="startP2P">Start P2P (create offer)</button>
        </div>

        <div
            class="messages"
            style="
                height: 300px;
                overflow: auto;
                border: 1px solid #ccc;
                margin-top: 8px;
            "
        >
            <div v-for="(m, i) in messages" :key="i" style="margin: 8px 0">
                <div v-if="m.type === 'text'">
                    <b>{{ m.from }}</b
                    >: {{ m.data }}
                </div>
                <div v-else-if="m.type === 'image'">
                    <b>{{ m.from }}</b
                    >: <br /><img :src="m.data" style="max-width: 300px" />
                </div>
            </div>
        </div>

        <div style="margin-top: 8px">
            <input v-model="text" placeholder="type..." />
            <button @click="sendText">Send Text</button>
            <input type="file" accept="image/*" @change="onFile" />
            <button @click="sendImage" :disabled="!imgData">Send Image</button>
        </div>
    </div>
</template>

<script setup>
import { ref, onMounted } from 'vue';
import { invoke } from '@tauri-apps/api/core';
import { listen } from '@tauri-apps/api/event';

const clientId = ref('');
const serverBase = ref('ws://127.0.0.1:8000/ws');
const targetId = ref('');
const text = ref('');
const imgData = ref(null);
const messages = ref([]);

const setId = async () => {
    if (!clientId.value) return alert('enter id');
    await invoke('set_client_id', { id: clientId.value });
    alert('id set');
};

const connect = async () => {
    if (!serverBase.value) return alert('enter server base');
    await invoke('connect_signaling', { serverBase: serverBase.value });
    alert('signaling connect invoked');
};

const startP2P = async () => {
    if (!targetId.value) return alert('enter target id');
    // pass current window implicitly; Tauri will provide Window to command
    await invoke('create_offer_with_window', {
        target: targetId.value,
        serverBase: serverBase.value,
    });
    alert('create offer invoked');
};

const sendText = async () => {
    if (!text.value) return;
    await invoke('send_p2p', {
        payload: JSON.stringify({ type: 'text', data: text.value }),
    });
    messages.value.push({ from: 'me', type: 'text', data: text.value });
    text.value = '';
};

const onFile = (e) => {
    const f = e.target.files[0];
    if (!f) return;
    const r = new FileReader();
    r.onload = () => {
        imgData.value = r.result;
    };
    r.readAsDataURL(f);
};

const sendImage = async () => {
    if (!imgData.value) return;
    await invoke('send_p2p', {
        payload: JSON.stringify({ type: 'image', data: imgData.value }),
    });
    messages.value.push({ from: 'me', type: 'image', data: imgData.value });
    imgData.value = null;
};

onMounted(async () => {
    listen('p2p_message', (e) => {
        const payload = e.payload;
        try {
            const obj = JSON.parse(payload);
            if (obj.type === 'text') {
                messages.value.push({
                    from: 'peer',
                    type: 'text',
                    data: obj.data,
                });
            } else if (obj.type === 'image') {
                messages.value.push({
                    from: 'peer',
                    type: 'image',
                    data: obj.data,
                });
            } else {
                messages.value.push({
                    from: 'peer',
                    type: 'text',
                    data: payload,
                });
            }
        } catch (err) {
            if (typeof payload === 'string' && payload.startsWith('data:')) {
                messages.value.push({
                    from: 'peer',
                    type: 'image',
                    data: payload,
                });
            } else {
                messages.value.push({
                    from: 'peer',
                    type: 'text',
                    data: String(payload),
                });
            }
        }
    });

    listen('p2p_open', (e) => {
        console.log('DataChannel open:', e.payload);
    });
});
</script>
