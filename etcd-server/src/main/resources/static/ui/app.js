// etcd-java Web UI
const BASE = '';

function showPanel(name) {
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.nav button').forEach(b => b.classList.remove('active'));
  document.getElementById('panel-' + name).classList.add('active');
  event.target.classList.add('active');
}

async function api(method, path, body) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } };
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(BASE + path, opts);
  return res.json();
}

// KV
async function kvPut() {
  const key = document.getElementById('kv-key').value;
  const value = document.getElementById('kv-value').value;
  if (!key) return alert('请输入 Key');
  await api('PUT', '/v3/kv/put', { key, value });
  kvGet();
}

async function kvGet() {
  const key = document.getElementById('kv-key').value;
  if (!key) return;
  const data = await api('POST', '/v3/kv/range', { key });
  renderKVs(data.kvs || []);
}

async function kvDelete() {
  const key = document.getElementById('kv-key').value;
  if (!key) return alert('请输入 Key');
  await api('POST', '/v3/kv/deleterange', { key });
  renderKVs([]);
}

async function kvPrefix() {
  const prefix = document.getElementById('kv-prefix').value;
  if (!prefix) return;
  // rangeEnd = prefix 最后一个字符 +1
  const rangeEnd = prefix.slice(0, -1) + String.fromCharCode(prefix.charCodeAt(prefix.length - 1) + 1);
  const data = await api('POST', '/v3/kv/range', { key: prefix, rangeEnd });
  renderKVs(data.kvs || []);
}

function renderKVs(kvs) {
  const tbody = document.getElementById('kv-result');
  tbody.innerHTML = kvs.map(kv => `
    <tr>
      <td>${kv.key}</td>
      <td>${kv.value || ''}</td>
      <td>${kv.revision || kv.modRevision || ''}</td>
      <td>${kv.leaseId || ''}</td>
    </tr>`).join('');
}

// Watch
let watchActive = false;
async function startWatch() {
  const key = document.getElementById('watch-key').value;
  const prefix = document.getElementById('watch-prefix').checked;
  if (!key) return alert('请输入监听 Key');
  watchActive = true;
  pollWatch(key, prefix, 0);
}
function stopWatch() { watchActive = false; }

async function pollWatch(key, prefix, revision) {
  if (!watchActive) return;
  try {
    const url = `/v3/watch?key=${encodeURIComponent(key)}&revision=${revision}&prefix=${prefix}`;
    const data = await api('GET', url);
    const log = document.getElementById('watch-log');
    (data.events || []).forEach(e => {
      const div = document.createElement('div');
      div.className = 'event-item';
      div.textContent = `[${e.type}] ${e.kv.key} = ${e.kv.value || '(deleted)'} @ rev ${e.kv.revision || ''}`;
      log.prepend(div);
    });
    const nextRev = data.header ? data.header.revision : revision;
    if (watchActive) pollWatch(key, prefix, nextRev);
  } catch (e) {
    if (watchActive) setTimeout(() => pollWatch(key, prefix, revision), 1000);
  }
}

// Lease
async function leaseGrant() {
  const ttl = parseInt(document.getElementById('lease-ttl').value);
  const data = await api('POST', '/v3/lease/grant', { ttl });
  document.getElementById('lease-result').textContent =
    data.error ? '错误: ' + data.error : `创建成功，Lease ID: ${data.leaseId}，TTL: ${data.ttl}s`;
}
async function leaseKeepAlive() {
  const leaseId = document.getElementById('lease-id').value;
  const data = await api('POST', '/v3/lease/keepalive', { leaseId });
  document.getElementById('lease-result').textContent =
    data.error ? '错误: ' + data.error : `续约成功，剩余 TTL: ${data.ttl}s`;
}
async function leaseRevoke() {
  const leaseId = document.getElementById('lease-id').value;
  await api('POST', '/v3/lease/revoke', { leaseId });
  document.getElementById('lease-result').textContent = '撤销成功';
}
async function leaseTTL() {
  const leaseId = document.getElementById('lease-id').value;
  const data = await api('POST', '/v3/lease/timetolive', { leaseId });
  document.getElementById('lease-result').textContent =
    data.error ? '错误: ' + data.error : `剩余 TTL: ${data.ttl}s`;
}

// 集群状态（定时刷新）
async function refreshCluster() {
  try {
    const data = await api('GET', '/v3/cluster/members');
    document.getElementById('cluster-status').textContent =
      data.error ? '异常' : '集群状态: 健康';
  } catch (e) {
    document.getElementById('cluster-status').textContent = '无法连接';
  }
}
setInterval(refreshCluster, 2000);
refreshCluster();
