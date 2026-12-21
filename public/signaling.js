// Scholar's Mate — co-op signaling client.
// Used by the landing page and the game. The server only introduces the
// two players (room codes); gameplay runs peer-to-peer over WebRTC.
'use strict';
window.ScholarsSignal = (() => {
  let ws = null;
  const handlers = {};
  const on = (type, fn) => { (handlers[type] ||= []).push(fn); };
  const emit = (type, msg) => (handlers[type] || []).forEach(fn => fn(msg));

  function connect() {
    if (ws && ws.readyState <= 1) return Promise.resolve(ws);
    return new Promise((resolve, reject) => {
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      ws = new WebSocket(`${proto}//${location.host}/signal`);
      ws.onopen = () => resolve(ws);
      ws.onerror = () => reject(new Error('connection failed'));
      ws.onmessage = ev => { const m = JSON.parse(ev.data); emit(m.type, m); };
      ws.onclose = () => emit('closed', {});
    });
  }
  const send = obj => ws.send(JSON.stringify(obj));
  const waitFor = type => new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('timed out')), 15000);
    on(type, m => { clearTimeout(t); resolve(m); });
    on('error', m => { clearTimeout(t); reject(new Error(m.error)); });
  });

  return {
    on,
    async createRoom({ seed = '', name = '' } = {}) {
      await connect(); send({ type: 'create', seed, name });
      return waitFor('created');           // {code, seed}
    },
    async joinRoom(code, { name = '' } = {}) {
      await connect(); send({ type: 'join', code, name });
      return waitFor('joined');            // {code, seed, hostName}
    },
    // WebRTC payload relay (host sends offer, guest answers, both send ICE)
    relay: (type, data) => send({ type, data }),
  };
})();
