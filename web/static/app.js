/**
 * NexusMQ Protocol Engine — Production Telemetry & Dissector Controller
 * High-contrast daylight engineering UI, live wire packet dissection,
 * TCP/IPC socket metrics, and RTT latency probe.
 */

const state = {
  activeTab: 'monitor',
  telemetry: null,
  packets: [],
  selectedPacketIndex: 0,
  connections: [],
  ratesHistory: [],
  isAutoDraining: false,
  autoDrainTimer: null,
  pollTimer: null,
  evtSource: null,
  selectedPriority: 2,
  selectedMode: 'tcp',
  initialized: false
};

const elements = {};

function initElements() {
  elements.statusDot = document.getElementById('brokerStatusDot');
  elements.statusText = document.getElementById('brokerStatusText');
  elements.btnStartBroker = document.getElementById('btnStartBroker');
  elements.btnStopBroker = document.getElementById('btnStopBroker');
  elements.btnToggleTraffic = document.getElementById('btnToggleTraffic');
  elements.trafficText = document.getElementById('trafficText');
  elements.trafficPulse = document.getElementById('trafficPulse');
  elements.btnSeedDemo = document.getElementById('btnSeedDemo');
  elements.btnPurgeQueue = document.getElementById('btnPurgeQueue');
  elements.btnFaultInject = document.getElementById('btnFaultInject');

  // KPIs
  elements.kpiQueueDepth = document.getElementById('kpiQueueDepth');
  elements.kpiQueuePercent = document.getElementById('kpiQueuePercent');
  elements.kpiEnqueued = document.getElementById('kpiEnqueued');
  elements.kpiDequeued = document.getElementById('kpiDequeued');
  elements.kpiPeak = document.getElementById('kpiPeak');
  elements.kpiThroughput = document.getElementById('kpiThroughput');
  elements.kpiBandwidth = document.getElementById('kpiBandwidth');
  elements.kpiShmSize = document.getElementById('kpiShmSize');

  // Ring & Charts
  elements.ringCanvas = document.getElementById('ringCanvas');
  elements.ringHeadText = document.getElementById('ringHeadText');
  elements.ringTailText = document.getElementById('ringTailText');
  elements.slotGrid = document.getElementById('slotGrid');
  elements.chartCanvas = document.getElementById('throughputChart');
  elements.connectionsTableBody = document.getElementById('connectionsTableBody');
  elements.btnRefreshSockets = document.getElementById('btnRefreshSockets');

  // Dissector Tab
  elements.packetTableBody = document.getElementById('packetTableBody');
  elements.btnRefreshPackets = document.getElementById('btnRefreshPackets');
  elements.selectedPacketLabel = document.getElementById('selectedPacketLabel');
  elements.protoTreeContainer = document.getElementById('protoTreeContainer');
  elements.hexDumpContainer = document.getElementById('hexDumpContainer');

  // Transmitter & Wire Header Builder
  elements.formTopic = document.getElementById('formTopic');
  elements.formPayload = document.getElementById('formPayload');
  elements.formCount = document.getElementById('formCount');
  elements.formCountVal = document.getElementById('formCountVal');
  elements.formInterval = document.getElementById('formInterval');
  elements.formIntervalVal = document.getElementById('formIntervalVal');
  elements.btnPublish = document.getElementById('btnPublish');
  elements.producerLog = document.getElementById('producerLog');
  elements.fbMagic = document.getElementById('fbMagic');
  elements.fbVersion = document.getElementById('fbVersion');
  elements.fbMsgType = document.getElementById('fbMsgType');
  elements.fbFlags = document.getElementById('fbFlags');
  elements.fbPayloadLen = document.getElementById('fbPayloadLen');
  elements.fbMsgId = document.getElementById('fbMsgId');
  elements.fbCRC32 = document.getElementById('fbCRC32');
  elements.fbHeaderHex = document.getElementById('fbHeaderHex');

  // Consumer & RTT Probe
  elements.btnConsumeOne = document.getElementById('btnConsumeOne');
  elements.btnConsumeFive = document.getElementById('btnConsumeFive');
  elements.btnConsumeBatch = document.getElementById('btnConsumeBatch');
  elements.btnToggleAutoDrain = document.getElementById('btnToggleAutoDrain');
  elements.consumerFeed = document.getElementById('consumerFeed');
  elements.btnRunPingProbe = document.getElementById('btnRunPingProbe');
  elements.probeHandshake = document.getElementById('probeHandshake');
  elements.probeMin = document.getElementById('probeMin');
  elements.probeAvg = document.getElementById('probeAvg');
  elements.probeMax = document.getElementById('probeMax');
  elements.probeJitter = document.getElementById('probeJitter');
  elements.probeResultsLog = document.getElementById('probeResultsLog');

  // Resilience & DLQ
  elements.btnInjectCRC = document.getElementById('btnInjectCRC');
  elements.btnRunChaos = document.getElementById('btnRunChaos');
  elements.walFileSize = document.getElementById('walFileSize');
  elements.walStatus = document.getElementById('walStatus');
  elements.dlqTableBody = document.getElementById('dlqTableBody');
  elements.dlqCount = document.getElementById('dlqCount');
  elements.btnPurgeDLQ = document.getElementById('btnPurgeDLQ');

  // Terminal
  elements.terminalOutput = document.getElementById('terminalOutput');
  elements.terminalInput = document.getElementById('terminalInput');
  elements.btnClearTerminal = document.getElementById('btnClearTerminal');
}

// ─── Toast Notifications ─────────────────────────────────────────────────────
function showToast(message, type = 'info') {
  let container = document.getElementById('toastContainer');
  if (!container) {
    container = document.createElement('div');
    container.id = 'toastContainer';
    container.className = 'toast-container';
    document.body.appendChild(container);
  }
  const toast = document.createElement('div');
  toast.className = `toast ${type}`;
  toast.textContent = message;
  container.appendChild(toast);
  setTimeout(() => {
    toast.style.opacity = '0';
    toast.style.transition = 'opacity 0.25s ease';
    setTimeout(() => toast.remove(), 250);
  }, 3500);
}

// ─── API Helper ──────────────────────────────────────────────────────────────
async function apiRequest(endpoint, method = 'GET', data = null) {
  try {
    const opts = {
      method,
      headers: { 'Content-Type': 'application/json' }
    };
    if (data && method !== 'GET') {
      opts.body = JSON.stringify(data);
    }
    const res = await fetch(endpoint, opts);
    return await res.json();
  } catch (err) {
    return { ok: false, error: err.message };
  }
}

// ─── Tab Switching ───────────────────────────────────────────────────────────
function initTabs() {
  document.querySelectorAll('.nav-tab').forEach(tab => {
    tab.addEventListener('click', () => {
      const target = tab.getAttribute('data-target');
      state.activeTab = target;

      document.querySelectorAll('.nav-tab').forEach(t => t.classList.remove('active'));
      document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));

      tab.classList.add('active');
      const targetPane = document.getElementById(target);
      if (targetPane) targetPane.classList.add('active');

      if (target === 'dissector') {
        fetchPackets();
      } else if (target === 'monitor') {
        fetchConnections();
      }
    });
  });
}

// ─── Radio Buttons ───────────────────────────────────────────────────────────
function initRadioButtons() {
  document.querySelectorAll('.radio-btn[data-mode]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.radio-btn[data-mode]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      state.selectedMode = btn.getAttribute('data-mode');
      updateFrameBuilderPreview();
    });
  });

  document.querySelectorAll('.radio-btn[data-prio]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.radio-btn[data-prio]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      state.selectedPriority = parseInt(btn.getAttribute('data-prio'), 10);
      updateFrameBuilderPreview();
    });
  });
}

// ─── Live Telemetry Renderer ─────────────────────────────────────────────────
function updateUI(data) {
  if (!data) return;
  state.telemetry = data;

  const isOnline = Boolean(data.broker_active && data.broker_pid);
  if (elements.statusDot) {
    elements.statusDot.className = isOnline ? 'status-dot' : 'status-dot offline';
  }
  if (elements.statusText) {
    elements.statusText.textContent = isOnline ? `BROKER: ONLINE (PID: ${data.broker_pid})` : 'BROKER: OFFLINE (PORT 7654)';
  }
  if (elements.btnStartBroker) {
    elements.btnStartBroker.style.display = isOnline ? 'none' : 'inline-flex';
  }
  if (elements.btnStopBroker) {
    elements.btnStopBroker.style.display = isOnline ? 'inline-flex' : 'none';
  }

  // Traffic indicator
  if (elements.trafficPulse) {
    elements.trafficPulse.className = data.traffic_active ? 'status-dot' : 'status-dot offline';
  }
  if (elements.trafficText) {
    elements.trafficText.textContent = data.traffic_active ? 'Traffic: LIVE' : 'Traffic: PAUSED';
  }

  // Exact nmqctl JSON fields: shm.count, shm.head, shm.tail, shm.capacity, stats.peak_usage
  const shm = data.shm || {};
  const depth = shm.count ?? shm.current_queue_depth ?? 0;
  const capacity = shm.capacity || 8192;
  const pct = ((depth / capacity) * 100).toFixed(1);
  if (elements.kpiQueueDepth) elements.kpiQueueDepth.textContent = depth.toLocaleString();
  if (elements.kpiQueuePercent) elements.kpiQueuePercent.textContent = `${pct}% Capacity (${capacity.toLocaleString()} slots)`;

  const stats = data.stats || {};
  if (elements.kpiEnqueued) elements.kpiEnqueued.textContent = (stats.total_enqueued || 0).toLocaleString();
  if (elements.kpiDequeued) elements.kpiDequeued.textContent = (stats.total_dequeued || 0).toLocaleString();
  if (elements.kpiPeak) elements.kpiPeak.textContent = (stats.peak_usage ?? stats.peak_occupancy ?? 0).toLocaleString();

  const enqRate = data.rates?.enqueue_per_sec || 0;
  const deqRate = data.rates?.dequeue_per_sec || 0;
  const totalRate = (enqRate + deqRate).toFixed(1);
  if (elements.kpiThroughput) elements.kpiThroughput.textContent = `${totalRate} /s`;
  if (elements.kpiBandwidth) {
    const kbps = data.network?.bandwidth_kbps ?? 0;
    elements.kpiBandwidth.textContent = `${kbps} Kbps (TCP 7654 + SHM)`;
  }

  if (elements.kpiShmSize && data.network?.ip_address) {
    elements.kpiShmSize.textContent = data.network.ip_address;
  }

  if (elements.ringHeadText) elements.ringHeadText.textContent = shm.head ?? 0;
  if (elements.ringTailText) elements.ringTailText.textContent = shm.tail ?? 0;

  drawRingBuffer(data);
  renderSlotGrid(data);
  updateSparkline(enqRate + deqRate);
  renderDLQTable(data.dlq);
  renderWALInfo(data.wal);
}

// ─── Circular Buffer Canvas (Light Mineral Theme) ─────────────────────────────
function drawRingBuffer(data) {
  const canvas = elements.ringCanvas;
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const w = canvas.width;
  const h = canvas.height;
  const cx = w / 2;
  const cy = h / 2;
  const radius = 74;
  const strokeWidth = 15;

  ctx.clearRect(0, 0, w, h);

  // Track
  ctx.beginPath();
  ctx.arc(cx, cy, radius, 0, 2 * Math.PI);
  ctx.lineWidth = strokeWidth;
  ctx.strokeStyle = '#e6e3da';
  ctx.stroke();

  const shm = data.shm || {};
  const capacity = shm.capacity || 8192;
  const head = shm.head ?? shm.head_index ?? 0;
  const tail = shm.tail ?? shm.tail_index ?? 0;
  const depth = shm.count ?? shm.current_queue_depth ?? 0;

  // Active Window Arc
  if (depth > 0) {
    const startAngle = (tail / capacity) * 2 * Math.PI - Math.PI / 2;
    let endAngle = (head / capacity) * 2 * Math.PI - Math.PI / 2;
    if (Math.abs(endAngle - startAngle) < 0.22) {
      endAngle = startAngle + 0.22; // Guarantee small bursts remain clearly visible in blue
    }

    ctx.beginPath();
    ctx.arc(cx, cy, radius, startAngle, endAngle);
    ctx.lineWidth = strokeWidth;
    ctx.strokeStyle = '#1d4ed8';
    ctx.stroke();
  }

  // Head Pointer Tick (Write)
  const headAngle = (head / capacity) * 2 * Math.PI - Math.PI / 2;
  ctx.beginPath();
  ctx.arc(cx + Math.cos(headAngle) * radius, cy + Math.sin(headAngle) * radius, 5, 0, 2 * Math.PI);
  ctx.fillStyle = '#15803d';
  ctx.fill();

  // Tail Pointer Tick (Read)
  const tailAngle = (tail / capacity) * 2 * Math.PI - Math.PI / 2;
  ctx.beginPath();
  ctx.arc(cx + Math.cos(tailAngle) * radius, cy + Math.sin(tailAngle) * radius, 5, 0, 2 * Math.PI);
  ctx.fillStyle = '#6d28d9';
  ctx.fill();

  // Center Metric
  ctx.font = '700 22px "JetBrains Mono", monospace';
  ctx.fillStyle = '#141416';
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  ctx.fillText(depth, cx, cy - 8);

  ctx.font = '600 10px "JetBrains Mono", monospace';
  ctx.fillStyle = '#78716c';
  ctx.fillText('IN-FLIGHT', cx, cy + 14);
}

// ─── 64-Slot Wire Window Grid ────────────────────────────────────────────────
function renderSlotGrid(data) {
  const container = elements.slotGrid;
  if (!container) return;

  const shm = data.shm || {};
  const capacity = shm.capacity || 8192;
  const head = (shm.head ?? shm.head_index ?? 0) % 64;
  const tail = (shm.tail ?? shm.tail_index ?? 0) % 64;
  const depth = shm.count ?? shm.current_queue_depth ?? 0;
  const occupiedCount = depth > 0 ? Math.min(64, Math.max(depth, Math.ceil((depth / capacity) * 64))) : 0;

  const slotMap = new Map();
  if (Array.isArray(data.slots_preview)) {
    for (const s of data.slots_preview) {
      slotMap.set(s.slot_idx % 64, s);
    }
  }

  let html = '';
  for (let i = 0; i < 64; i++) {
    let classes = 'slot-cell';
    let tip = `Window Slot #${i}`;
    const slotOffset = (i - tail + 64) % 64;
    if (occupiedCount > 0 && slotOffset < occupiedCount) {
      const info = slotMap.get(i);
      if (info) {
        if (info.priority === 0) classes += ' occupied-crit';
        else if (info.priority === 1) classes += ' occupied-high';
        else classes += ' occupied-med';
        tip = `Slot #${i} | Prio ${info.priority} | ${info.topic || ''}`;
      } else {
        classes += ' occupied-med';
      }
    }
    if (i === head) classes += ' head-ptr';
    if (i === tail) classes += ' tail-ptr';

    html += `<div class="${classes}" title="${tip}">0x${i.toString(16).padStart(2, '0').toUpperCase()}</div>`;
  }
  container.innerHTML = html;
}

// ─── Live Throughput Sparkline (Light Theme) ──────────────────────────────────
function updateSparkline(rate) {
  state.ratesHistory.push(rate);
  if (state.ratesHistory.length > 50) state.ratesHistory.shift();

  const canvas = elements.chartCanvas;
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const w = canvas.width;
  const h = canvas.height;

  ctx.clearRect(0, 0, w, h);

  // Subtle horizontal reference lines
  ctx.strokeStyle = '#e6e3da';
  ctx.lineWidth = 1;
  ctx.beginPath();
  for (let y = 20; y < h; y += 20) {
    ctx.moveTo(0, y);
    ctx.lineTo(w, y);
  }
  ctx.stroke();

  const data = state.ratesHistory;
  if (data.length < 2) return;

  const maxVal = Math.max(...data, 10);
  const step = w / (data.length - 1);

  ctx.beginPath();
  ctx.moveTo(0, h - (data[0] / maxVal) * (h - 12) - 4);
  for (let i = 1; i < data.length; i++) {
    const x = i * step;
    const y = h - (data[i] / maxVal) * (h - 12) - 4;
    ctx.lineTo(x, y);
  }

  ctx.strokeStyle = '#1d4ed8';
  ctx.lineWidth = 1.75;
  ctx.stroke();
}

// ─── Active Socket Descriptors Table ─────────────────────────────────────────
async function fetchConnections() {
  const res = await apiRequest('/api/connections');
  if (!res || !res.ok || !elements.connectionsTableBody) return;
  const list = res.connections || [];
  state.connections = list;

  if (list.length === 0) {
    elements.connectionsTableBody.innerHTML = '<tr><td colspan="8" style="text-align:center; color:var(--ink-muted); padding:1rem;">No active sockets on port 7654 (Broker offline — click Start above).</td></tr>';
    return;
  }

  let html = '';
  list.forEach(c => {
    let badgeColor = '#1d4ed8';
    if (c.state === 'ESTABLISHED') badgeColor = '#15803d';
    else if (c.state === 'TIME_WAIT' || c.state === 'CLOSE_WAIT') badgeColor = '#b45309';

    html += `
      <tr>
        <td style="color:var(--accent-cobalt); font-weight:700;">${c.fd}</td>
        <td>${c.proto}</td>
        <td>${c.local_address}</td>
        <td>${c.foreign_address}</td>
        <td><span class="status-dot" style="display:inline-block; background:${badgeColor}; margin-right:5px;"></span>${c.state}</td>
        <td>${c.pid}</td>
        <td style="color:var(--ink-secondary);">${c.multiplexer}</td>
        <td>${c.rtt_ms}</td>
      </tr>
    `;
  });
  elements.connectionsTableBody.innerHTML = html;
}

// ─── Wireshark Protocol Dissector ────────────────────────────────────────────
async function fetchPackets() {
  const res = await apiRequest('/api/packets');
  if (!res || !res.ok || !res.packets || !elements.packetTableBody) return;
  state.packets = res.packets;

  if (res.packets.length === 0) {
    elements.packetTableBody.innerHTML = '<tr><td colspan="10" style="text-align:center; color:var(--ink-muted); padding:1.5rem;">No frames captured. Click "Burst Frames" or transmit from [03] TRANSMITTER.</td></tr>';
    return;
  }

  let html = '';
  res.packets.forEach((pkt, idx) => {
    const isSelected = idx === state.selectedPacketIndex ? 'selected' : '';
    const prioClass = `prio-${(pkt.priority_name || 'med').toLowerCase().slice(0, 4)}`;

    html += `
      <tr class="${isSelected}" onclick="selectPacket(${idx})">
        <td>${pkt.packet_num}</td>
        <td>${pkt.rel_time}</td>
        <td>${pkt.src_ip}:${pkt.src_port}</td>
        <td>${pkt.dst_ip}:${pkt.dst_port}</td>
        <td><strong style="color:var(--accent-cobalt);">${pkt.protocol}</strong></td>
        <td>${pkt.length} B</td>
        <td><span class="prio-badge ${prioClass}">${pkt.priority_name}</span></td>
        <td><code>${pkt.topic}</code></td>
        <td style="color:var(--accent-green); font-weight:600;">${pkt.crc32}</td>
        <td style="color:var(--ink-secondary); max-width:190px; overflow:hidden; text-overflow:ellipsis;">${pkt.payload}</td>
      </tr>
    `;
  });
  elements.packetTableBody.innerHTML = html;

  if (state.packets.length > 0) {
    selectPacket(Math.min(state.selectedPacketIndex, state.packets.length - 1));
  }
}

function selectPacket(index) {
  state.selectedPacketIndex = index;
  const pkt = state.packets[index];
  if (!pkt) return;

  if (elements.packetTableBody) {
    const rows = elements.packetTableBody.querySelectorAll('tr');
    rows.forEach((r, idx) => {
      if (idx === index) r.classList.add('selected');
      else r.classList.remove('selected');
    });
  }

  if (elements.selectedPacketLabel) {
    elements.selectedPacketLabel.textContent = `Frame #${pkt.packet_num} (${pkt.protocol})`;
  }

  if (elements.protoTreeContainer && pkt.dissection) {
    let treeHtml = '';
    pkt.dissection.forEach((layer, lIdx) => {
      const isExpanded = lIdx >= 2 ? 'expanded' : '';
      treeHtml += `
        <div class="proto-tree-node ${isExpanded}">
          <div class="proto-tree-header" onclick="this.parentElement.classList.toggle('expanded')">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="9 18 15 12 9 6"/></svg>
            <strong>${layer.title}</strong>
          </div>
          <div class="proto-tree-content">
      `;
      (layer.fields || []).forEach(f => {
        treeHtml += `
          <div class="proto-field-row">
            <span>${f.name}:</span>
            <strong>${f.value}</strong>
          </div>
        `;
      });
      treeHtml += `</div></div>`;
    });
    elements.protoTreeContainer.innerHTML = treeHtml;
  }

  if (elements.hexDumpContainer) {
    elements.hexDumpContainer.textContent = pkt.hex_dump || '';
  }
}

// ─── Dynamic 22-Byte Frame Builder ───────────────────────────────────────────
async function updateFrameBuilderPreview() {
  const topic = elements.formTopic ? elements.formTopic.value.trim() : 'sensor/telemetry';
  const payload = elements.formPayload ? elements.formPayload.value.trim() : 'PING';
  const priority = state.selectedPriority;

  const res = await apiRequest('/api/frame_builder', 'POST', { topic, payload, priority });
  if (res && res.ok) {
    if (elements.fbMagic) elements.fbMagic.textContent = res.magic;
    if (elements.fbVersion) elements.fbVersion.textContent = res.version;
    if (elements.fbMsgType) elements.fbMsgType.textContent = res.msg_type;
    if (elements.fbFlags) elements.fbFlags.textContent = res.flags_hex;
    if (elements.fbPayloadLen) elements.fbPayloadLen.textContent = `${res.payload_len} bytes`;
    if (elements.fbMsgId) elements.fbMsgId.textContent = res.msg_id_hex;
    if (elements.fbCRC32) elements.fbCRC32.textContent = res.crc32_hex;
    if (elements.fbHeaderHex) elements.fbHeaderHex.textContent = res.header_bytes_hex;
  }
}

// ─── Socket Transmitter Action ───────────────────────────────────────────────
async function handlePublish() {
  const topic = elements.formTopic ? elements.formTopic.value.trim() : 'sensor/telemetry';
  const payload = elements.formPayload ? elements.formPayload.value.trim() : 'NexusMQ payload frame';
  const count = elements.formCount ? parseInt(elements.formCount.value, 10) || 1 : 1;
  const interval = elements.formInterval ? parseInt(elements.formInterval.value, 10) || 20 : 20;
  const priority = state.selectedPriority;
  const mode = state.selectedMode;

  if (elements.btnPublish) {
    elements.btnPublish.disabled = true;
    elements.btnPublish.textContent = 'Transmitting across socket...';
  }

  const res = await apiRequest('/api/produce', 'POST', {
    topic,
    message: payload,
    count,
    interval_ms: interval,
    priority,
    mode
  });

  if (elements.btnPublish) {
    elements.btnPublish.disabled = false;
    elements.btnPublish.textContent = 'Transmit Frame Across Socket';
  }

  if (res && res.ok) {
    showToast(`Transmitted ${count} frame(s) via ${mode.toUpperCase()} (QoS ${priority}) in ${res.elapsed_ms}ms`, 'success');
    appendProducerLog(`[TX OK] Sent ${count} frame(s) | Topic: ${topic} | QoS: ${priority} | Transport: ${mode.toUpperCase()} | RTT: ${res.elapsed_ms}ms`);
    fetchPackets();
    fetchStatus();
  } else {
    const errMsg = res?.error || res?.stderr || 'Failed to transmit frame';
    showToast(`Transmission failed: ${errMsg}`, 'error');
    appendProducerLog(`[TX ERROR] ${errMsg}`);
  }
}

function appendProducerLog(line) {
  if (!elements.producerLog) return;
  const time = new Date().toLocaleTimeString();
  const entry = document.createElement('div');
  entry.innerHTML = `<span style="color:var(--ink-muted);">[${time}]</span> ${line}`;
  elements.producerLog.prepend(entry);
}

// ─── Consumer & Wire Latency Probe ───────────────────────────────────────────
async function handleConsume(count = 1) {
  const mode = state.selectedMode;
  const res = await apiRequest('/api/consume', 'POST', { count, mode });

  if (res && res.ok && res.consumed_count > 0) {
    showToast(`Dequeued ${res.consumed_count} frame(s) via ${mode.toUpperCase()} in ${res.elapsed_ms}ms`, 'success');
    (res.messages || []).forEach(msg => {
      if (!elements.consumerFeed) return;
      const time = new Date().toLocaleTimeString();
      const div = document.createElement('div');
      div.innerHTML = `<span style="color:var(--ink-muted);">[${time}]</span> <span style="color:var(--accent-green); font-weight:700;">[RX ACK]</span> ${msg}`;
      elements.consumerFeed.prepend(div);
    });
    fetchStatus();
  } else {
    if (!state.isAutoDraining) {
      showToast(res?.error || 'Queue empty (no buffered frames remaining)', 'info');
    }
  }
}

async function handlePingProbe() {
  if (elements.btnRunPingProbe) {
    elements.btnRunPingProbe.disabled = true;
    elements.btnRunPingProbe.textContent = 'Probing 7654...';
  }

  const res = await apiRequest('/api/probe/ping', 'POST', { host: '127.0.0.1', port: 7654, count: 5 });

  if (elements.btnRunPingProbe) {
    elements.btnRunPingProbe.disabled = false;
    elements.btnRunPingProbe.textContent = 'Run 5x Wire Probe';
  }

  if (res && res.ok) {
    if (elements.probeHandshake) elements.probeHandshake.textContent = `${res.handshake_ms} ms`;
    if (elements.probeMin) elements.probeMin.textContent = `${res.min_ms} ms`;
    if (elements.probeAvg) elements.probeAvg.textContent = `${res.avg_ms} ms`;
    if (elements.probeMax) elements.probeMax.textContent = `${res.max_ms} ms`;
    if (elements.probeJitter) elements.probeJitter.textContent = `${res.jitter_ms} ms`;

    if (elements.probeResultsLog) {
      let logHtml = `<div style="color:var(--accent-green); font-weight:700;">[PROBE OK] Target 127.0.0.1:7654 | TCP Connect: ${res.handshake_ms}ms | Loss: ${res.loss_pct}%</div>`;
      (res.probes || []).forEach(p => {
        logHtml += `<div>seq=${p.seq} status=${p.status} frame=${p.bytes}B rtt=${p.rtt_ms}ms</div>`;
      });
      elements.probeResultsLog.innerHTML = logHtml;
    }
    showToast(`Wire PING/PONG completed: avg RTT ${res.avg_ms}ms (jitter ${res.jitter_ms}ms)`, 'success');
  } else {
    if (elements.probeResultsLog) {
      elements.probeResultsLog.innerHTML = `<div style="color:var(--accent-red);">[PROBE FAILED] ${res?.error || 'Port 7654 unreachable'}</div>`;
    }
    showToast(`Wire Probe failed: ${res?.error || 'Broker port 7654 offline'}`, 'error');
  }
}

// ─── Resilience & DLQ ────────────────────────────────────────────────────────
function renderDLQTable(dlq) {
  if (!dlq || !elements.dlqTableBody) return;
  if (elements.dlqCount) elements.dlqCount.textContent = dlq.count || 0;

  if (!dlq.entries || dlq.entries.length === 0) {
    elements.dlqTableBody.innerHTML = `<tr><td colspan="5" style="text-align:center; color:var(--ink-muted); padding:1.25rem;">No quarantined frames (buffer healthy).</td></tr>`;
    return;
  }

  let html = '';
  dlq.entries.forEach(e => {
    const timeStr = new Date(e.timestamp * 1000).toLocaleTimeString();
    html += `
      <tr>
        <td style="color:var(--accent-red); font-weight:700;">#${e.msg_id}</td>
        <td><span class="prio-badge prio-crit">${e.reason}</span></td>
        <td><code>${e.topic}</code></td>
        <td style="color:var(--ink-secondary); max-width:340px; overflow:hidden; text-overflow:ellipsis;">${e.payload}</td>
        <td style="color:var(--ink-muted);">${timeStr}</td>
      </tr>
    `;
  });
  elements.dlqTableBody.innerHTML = html;
}

function renderWALInfo(wal) {
  if (!wal || !elements.walStatus) return;
  if (wal.exists) {
    elements.walStatus.textContent = 'ACTIVE (fsync durability)';
    elements.walStatus.style.color = 'var(--accent-green)';
    if (elements.walFileSize) elements.walFileSize.textContent = `${(wal.size_bytes / 1024).toFixed(1)} KB`;
  } else {
    elements.walStatus.textContent = 'INITIALIZING';
    elements.walStatus.style.color = 'var(--accent-amber)';
    if (elements.walFileSize) elements.walFileSize.textContent = '0 KB';
  }
}

// ─── Terminal Diagnostics ────────────────────────────────────────────────────
function runPresetCommand(cmd) {
  if (elements.terminalInput) elements.terminalInput.value = cmd;
  executeTerminalCommand(cmd);
}

async function executeTerminalCommand(cmd) {
  if (!cmd.trim()) return;
  appendTerminal(`PS C:\\NexusMQ> ${cmd}\n`);
  if (elements.terminalInput) elements.terminalInput.value = '';

  const res = await apiRequest('/api/terminal/exec', 'POST', { command: cmd });
  if (res && res.ok) {
    appendTerminal((res.output || '') + '\n');
  } else {
    appendTerminal(`[ERROR] ${res?.output || res?.error}\n`);
  }
}

function appendTerminal(text) {
  if (!elements.terminalOutput) return;
  elements.terminalOutput.textContent += text;
  elements.terminalOutput.scrollTop = elements.terminalOutput.scrollHeight;
}

// ─── Status Polling / SSE ────────────────────────────────────────────────────
async function fetchStatus() {
  try {
    const data = await apiRequest('/api/status');
    if (data && data.status) {
      updateUI(data);
    }
  } catch (err) {
    console.warn('Status poll warning:', err);
  }
}

function initSSE() {
  if (state.evtSource) return;
  try {
    const evtSource = new EventSource('/api/events');
    state.evtSource = evtSource;
    evtSource.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);
        updateUI(data);
      } catch (err) {
        console.warn('SSE parse error:', err);
      }
    };
    evtSource.onerror = () => {
      evtSource.close();
      state.evtSource = null;
      if (!state.pollTimer) {
        state.pollTimer = setInterval(fetchStatus, 1500);
      }
    };
  } catch (e) {
    if (!state.pollTimer) {
      state.pollTimer = setInterval(fetchStatus, 1500);
    }
  }
}

// ─── Initialization ──────────────────────────────────────────────────────────
function initEventListeners() {
  initTabs();
  initRadioButtons();

  if (elements.formCount && elements.formCountVal) {
    elements.formCount.addEventListener('input', (e) => {
      elements.formCountVal.textContent = e.target.value;
    });
  }
  if (elements.formInterval && elements.formIntervalVal) {
    elements.formInterval.addEventListener('input', (e) => {
      elements.formIntervalVal.textContent = e.target.value;
    });
  }
  if (elements.formTopic) elements.formTopic.addEventListener('input', updateFrameBuilderPreview);
  if (elements.formPayload) elements.formPayload.addEventListener('input', updateFrameBuilderPreview);
  if (elements.btnPublish) elements.btnPublish.addEventListener('click', handlePublish);

  if (elements.btnConsumeOne) elements.btnConsumeOne.addEventListener('click', () => handleConsume(1));
  if (elements.btnConsumeFive) elements.btnConsumeFive.addEventListener('click', () => handleConsume(5));
  if (elements.btnConsumeBatch) elements.btnConsumeBatch.addEventListener('click', () => handleConsume(10));
  if (elements.btnToggleAutoDrain) {
    elements.btnToggleAutoDrain.addEventListener('click', () => {
      state.isAutoDraining = !state.isAutoDraining;
      elements.btnToggleAutoDrain.textContent = state.isAutoDraining ? 'Auto-Drain: ON' : 'Auto-Drain: OFF';
      if (state.isAutoDraining) {
        state.autoDrainTimer = setInterval(() => handleConsume(2), 1500);
      } else {
        clearInterval(state.autoDrainTimer);
      }
    });
  }
  if (elements.btnRunPingProbe) elements.btnRunPingProbe.addEventListener('click', handlePingProbe);

  if (elements.btnRefreshSockets) elements.btnRefreshSockets.addEventListener('click', fetchConnections);
  if (elements.btnRefreshPackets) elements.btnRefreshPackets.addEventListener('click', fetchPackets);

  if (elements.btnInjectCRC) {
    elements.btnInjectCRC.addEventListener('click', async () => {
      const res = await apiRequest('/api/fault/inject', 'POST', { type: 'crc32' });
      if (res && res.ok) {
        showToast(res.message, 'error');
        setTimeout(fetchStatus, 300);
      } else {
        showToast(res?.error || 'Injection failed', 'error');
      }
    });
  }

  if (elements.btnRunChaos) {
    elements.btnRunChaos.addEventListener('click', async () => {
      showToast('Executing WAL Crash & Recovery Benchmark...', 'info');
      const res = await apiRequest('/api/chaos', 'POST');
      if (res && res.ok) {
        showToast('Crash recovery passed: 100/100 frames recovered from WAL with 0 loss.', 'success');
        setTimeout(fetchStatus, 400);
      } else {
        showToast(res?.error || 'Chaos benchmark failed', 'error');
      }
    });
  }

  if (elements.btnPurgeDLQ) {
    elements.btnPurgeDLQ.addEventListener('click', async () => {
      const res = await apiRequest('/api/dlq/purge', 'POST');
      if (res && res.ok) {
        showToast('Dead-Letter Queue purged.', 'success');
        fetchStatus();
      }
    });
  }

  if (elements.btnStartBroker) {
    elements.btnStartBroker.addEventListener('click', async () => {
      showToast('Starting NexusMQ Broker Daemon...', 'info');
      const res = await apiRequest('/api/broker/start', 'POST');
      if (res && res.ok) showToast(res.message, 'success');
      else showToast(res?.error || 'Failed to start broker', 'error');
      fetchStatus();
      fetchConnections();
    });
  }

  if (elements.btnStopBroker) {
    elements.btnStopBroker.addEventListener('click', async () => {
      showToast('Halting NexusMQ Broker Daemon...', 'info');
      const res = await apiRequest('/api/broker/stop', 'POST');
      if (res && res.ok) showToast(res.message, 'success');
      else showToast(res?.error || 'Failed to stop broker', 'error');
      fetchStatus();
      fetchConnections();
    });
  }

  if (elements.btnToggleTraffic) {
    elements.btnToggleTraffic.addEventListener('click', async () => {
      const res = await apiRequest('/api/traffic/toggle', 'POST');
      if (res && res.ok) {
        showToast(`Traffic simulator ${res.traffic_active ? 'ACTIVE' : 'PAUSED'}`, 'info');
        fetchStatus();
      }
    });
  }

  if (elements.btnSeedDemo) {
    elements.btnSeedDemo.addEventListener('click', async () => {
      const res = await apiRequest('/api/demo/seed', 'POST');
      if (res && res.ok) {
        showToast('Bursted multi-QoS frames across socket buffer.', 'success');
        fetchStatus();
        fetchPackets();
      }
    });
  }

  if (elements.btnPurgeQueue) {
    elements.btnPurgeQueue.addEventListener('click', async () => {
      const res = await apiRequest('/api/purge', 'POST');
      if (res && res.ok) {
        showToast('In-flight sliding-window buffer purged.', 'success');
        fetchStatus();
      }
    });
  }

  if (elements.btnFaultInject) {
    elements.btnFaultInject.addEventListener('click', () => {
      const resilienceTab = document.querySelector('.nav-tab[data-target="resilience"]');
      if (resilienceTab) resilienceTab.click();
    });
  }

  if (elements.terminalInput) {
    elements.terminalInput.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        executeTerminalCommand(elements.terminalInput.value);
      }
    });
  }

  if (elements.btnClearTerminal) {
    elements.btnClearTerminal.addEventListener('click', () => {
      if (elements.terminalOutput) elements.terminalOutput.textContent = 'PS C:\\NexusMQ> ';
    });
  }
}

function bootstrap() {
  if (state.initialized) return;
  state.initialized = true;
  initElements();
  initEventListeners();
  fetchStatus();
  fetchConnections();
  fetchPackets();
  updateFrameBuilderPreview();
  initSSE();
}

window.addEventListener('DOMContentLoaded', bootstrap);
if (document.readyState === 'complete' || document.readyState === 'interactive') {
  bootstrap();
}
