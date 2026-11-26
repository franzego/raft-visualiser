(() => {
  'use strict';

  const SVG_NS = 'http://www.w3.org/2000/svg';
  const NODE_POS = {
    'node-1': { x: 280, y: 66 },
    'node-2': { x: 125, y: 248 },
    'node-3': { x: 435, y: 248 },
  };
  const NODE_IDS = ['node-1', 'node-2', 'node-3'];
  const NODE_COLORS = {
    'node-1': '#58a6ff',
    'node-2': '#3fb950',
    'node-3': '#e3b341',
  };

  const state = {
    snapshot: null,
    dirty: false,
    wsStatus: 'connecting',
    wsDirty: true,
    selectedNode: 'node-1',
    selectionDirty: true,
    draggingSliders: false,
  };

  const wsStatusEl = document.getElementById('ws-status');
  const clusterLeaderEl = document.getElementById('cluster-leader');
  const clusterTermEl = document.getElementById('cluster-term');
  const clusterTickEl = document.getElementById('cluster-tick');
  const safetyBadgeEl = document.getElementById('safety-badge');
  const healAllBtn = document.getElementById('heal-all-btn');

  const svgLinksEl = document.getElementById('svg-links');
  const svgPacketsEl = document.getElementById('svg-packets');
  const svgNodesEl = document.getElementById('svg-nodes');

  const selectedNodeLabelEl = document.getElementById('selected-node-label');
  const btnKill = document.getElementById('btn-kill');
  const btnPause = document.getElementById('btn-pause');
  const btnRestart = document.getElementById('btn-restart');
  const btnIsolate = document.getElementById('btn-isolate');
  const btnReconnect = document.getElementById('btn-reconnect');
  const btnKillLeader = document.getElementById('btn-kill-leader');
  const btnIsolateLeader = document.getElementById('btn-isolate-leader');
  const btnHealPartitions = document.getElementById('btn-heal-partitions');

  const dropProbEl = document.getElementById('drop-prob');
  const delayProbEl = document.getElementById('delay-prob');
  const maxDelayEl = document.getElementById('max-delay');
  const dropProbValEl = document.getElementById('drop-prob-val');
  const delayProbValEl = document.getElementById('delay-prob-val');
  const maxDelayValEl = document.getElementById('max-delay-val');

  const cmdFormEl = document.getElementById('cmd-form');
  const cmdInputEl = document.getElementById('cmd-input');
  const cmdSubmitEl = document.getElementById('cmd-submit');
  const cmdFeedbackEl = document.getElementById('cmd-feedback');
  const chaosFeedbackEl = document.getElementById('chaos-feedback');

  const commitChartEl = document.getElementById('commit-chart');
  const eventListEl = document.getElementById('event-list');
  const eventCountEl = document.getElementById('event-count');
  const clusterGridEl = document.getElementById('cluster-grid');

  const linkViews = new Map();
  const topoNodeViews = new Map();
  const cardViews = new Map();
  let lastLeaderText = null;
  let lastTermText = null;
  let lastTickText = null;
  let lastSplitBrain = null;
  let lastChartSig = null;
  let lastRenderedEventSeq = 0;
  let gridCleared = false;
  let eventsCleared = false;

  function setWsStatus(status) {
    if (state.wsStatus !== status) {
      state.wsStatus = status;
      state.wsDirty = true;
    }
  }

  function connectWebSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${window.location.host}/ws`;
    setWsStatus('connecting');

    const ws = new WebSocket(wsUrl);
    ws.onopen = () => setWsStatus('connected');
    ws.onmessage = (event) => {
      try {
        state.snapshot = JSON.parse(event.data);
        state.dirty = true;
      } catch (err) {
        console.error('Failed to parse WebSocket snapshot:', err);
      }
    };
    ws.onerror = () => setWsStatus('disconnected');
    ws.onclose = () => {
      setWsStatus('disconnected');
      window.setTimeout(connectWebSocket, 1000);
    };
  }

  function showChaosFeedback(ok, text) {
    chaosFeedbackEl.className = `feedback-line ${ok ? 'is-ok' : 'is-err'}`;
    chaosFeedbackEl.textContent = text;
  }

  async function postChaos(url, payload, successLabel) {
    try {
      const resp = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      const data = await resp.json();
      if (!resp.ok || !data.ok) {
        showChaosFeedback(false, data.error || `Request failed (${resp.status})`);
        return null;
      }
      if (successLabel) {
        showChaosFeedback(true, successLabel(data));
      }
      return data;
    } catch (err) {
      showChaosFeedback(false, `Network error: ${err.message}`);
      return null;
    }
  }

  function edgeEndpoints(from, to) {
    const a = NODE_POS[from];
    const b = NODE_POS[to];
    const dx = b.x - a.x;
    const dy = b.y - a.y;
    const len = Math.hypot(dx, dy) || 1;
    const ux = dx / len;
    const uy = dy / len;
    const nx = -uy;
    const ny = ux;
    const r = 40;
    const offset = 8;
    return {
      x1: a.x + ux * r + nx * offset,
      y1: a.y + uy * r + ny * offset,
      x2: b.x - ux * r + nx * offset,
      y2: b.y - uy * r + ny * offset,
    };
  }

  function initTopologySVG() {
    for (const from of NODE_IDS) {
      for (const to of NODE_IDS) {
        if (from === to) continue;
        const key = `${from}->${to}`;
        const pts = edgeEndpoints(from, to);

        const line = document.createElementNS(SVG_NS, 'line');
        line.setAttribute('x1', pts.x1);
        line.setAttribute('y1', pts.y1);
        line.setAttribute('x2', pts.x2);
        line.setAttribute('y2', pts.y2);
        line.setAttribute('class', 'link-line');
        line.setAttribute('marker-end', 'url(#arrow-ok)');

        const hit = document.createElementNS(SVG_NS, 'line');
        hit.setAttribute('x1', pts.x1);
        hit.setAttribute('y1', pts.y1);
        hit.setAttribute('x2', pts.x2);
        hit.setAttribute('y2', pts.y2);
        hit.setAttribute('class', 'link-hit');
        hit.dataset.from = from;
        hit.dataset.to = to;

        const title = document.createElementNS(SVG_NS, 'title');
        title.textContent = `${from} -> ${to} (click to toggle drop)`;
        hit.appendChild(title);

        svgLinksEl.append(line, hit);
        linkViews.set(key, { line, hit, dropped: false });
      }
    }

    for (const id of NODE_IDS) {
      const pos = NODE_POS[id];
      const g = document.createElementNS(SVG_NS, 'g');
      g.setAttribute('class', 'topo-node');
      g.setAttribute('transform', `translate(${pos.x}, ${pos.y})`);
      g.dataset.nodeId = id;

      const selectRing = document.createElementNS(SVG_NS, 'circle');
      selectRing.setAttribute('r', '42');
      selectRing.setAttribute('class', 'topo-select-ring');

      const circle = document.createElementNS(SVG_NS, 'circle');
      circle.setAttribute('r', '34');
      circle.setAttribute('class', 'topo-circle');

      const label = document.createElementNS(SVG_NS, 'text');
      label.setAttribute('y', '-4');
      label.setAttribute('class', 'topo-label');
      label.textContent = id;

      const sub = document.createElementNS(SVG_NS, 'text');
      sub.setAttribute('y', '13');
      sub.setAttribute('class', 'topo-sub');
      sub.textContent = 'T0 · C0';

      const badge = document.createElementNS(SVG_NS, 'text');
      badge.setAttribute('y', '-45');
      badge.setAttribute('class', 'topo-badge');

      g.append(selectRing, circle, label, sub, badge);
      svgNodesEl.appendChild(g);
      topoNodeViews.set(id, { g, sub, badge, prevClass: '', prevSub: '', prevBadge: '' });
    }
  }

  function isNodeIsolated(nodeId, droppedSet) {
    let outbound = 0;
    let inbound = 0;
    for (const peer of NODE_IDS) {
      if (peer === nodeId) continue;
      if (droppedSet.has(`${nodeId}->${peer}`)) outbound++;
      if (droppedSet.has(`${peer}->${nodeId}`)) inbound++;
    }
    return outbound === NODE_IDS.length - 1 && inbound === NODE_IDS.length - 1;
  }

  function renderTopology(snap) {
    const droppedSet = new Set();
    const droppedLinks = snap.chaos?.droppedLinks || [];
    for (const l of droppedLinks) {
      droppedSet.add(`${l.from}->${l.to}`);
    }

    for (const [key, view] of linkViews) {
      const isDropped = droppedSet.has(key);
      if (view.dropped !== isDropped) {
        view.dropped = isDropped;
        view.line.setAttribute('class', isDropped ? 'link-line is-dropped' : 'link-line');
        view.line.setAttribute('marker-end', isDropped ? 'url(#arrow-cut)' : 'url(#arrow-ok)');
      }
    }

    for (const node of snap.nodes || []) {
      const view = topoNodeViews.get(node.id);
      if (!view) continue;
      const roleLower = String(node.role || 'Follower').toLowerCase();
      const statusLower = String(node.status || 'Alive').toLowerCase();
      const isolated = isNodeIsolated(node.id, droppedSet);
      const selected = state.selectedNode === node.id;

      const cls = `topo-node is-${roleLower} is-${statusLower}${selected ? ' is-selected' : ''}`;
      if (view.prevClass !== cls) {
        view.prevClass = cls;
        view.g.setAttribute('class', cls);
      }

      const subText = `T${node.term} · C${node.commitIndex}${node.replicationLag > 0 ? ` · -${node.replicationLag}` : ''}`;
      if (view.prevSub !== subText) {
        view.prevSub = subText;
        view.sub.textContent = subText;
      }

      let badgeText = '';
      let badgeCls = 'topo-badge';
      if (statusLower === 'dead') {
        badgeText = 'DEAD';
        badgeCls += ' is-dead';
      } else if (statusLower === 'paused') {
        badgeText = 'PAUSED';
        badgeCls += ' is-paused';
      } else if (isolated) {
        badgeText = 'ISOLATED';
        badgeCls += ' is-isolated';
      } else if (roleLower === 'leader') {
        badgeText = 'LEADER';
        badgeCls += ' is-leader';
      }
      if (view.prevBadge !== `${badgeCls}|${badgeText}`) {
        view.prevBadge = `${badgeCls}|${badgeText}`;
        view.badge.setAttribute('class', badgeCls);
        view.badge.textContent = badgeText;
      }
    }

    const inFlight = snap.chaos?.inFlight || [];
    if (inFlight.length === 0 && svgPacketsEl.childElementCount === 0) {
      return;
    }
    const frag = document.createDocumentFragment();
    for (const pkt of inFlight) {
      const a = NODE_POS[pkt.from];
      const b = NODE_POS[pkt.to];
      if (!a || !b) continue;
      const span = Math.max(1, pkt.deliverTick - pkt.sendTick);
      const progress = Math.min(1, Math.max(0.08, (snap.tick - pkt.sendTick) / span));
      const pts = edgeEndpoints(pkt.from, pkt.to);
      const cx = pts.x1 + (pts.x2 - pts.x1) * progress;
      const cy = pts.y1 + (pts.y2 - pts.y1) * progress;

      const dot = document.createElementNS(SVG_NS, 'circle');
      dot.setAttribute('cx', cx.toFixed(1));
      dot.setAttribute('cy', cy.toFixed(1));
      dot.setAttribute('r', '5');
      dot.setAttribute('class', 'packet-dot');
      frag.appendChild(dot);
    }
    svgPacketsEl.replaceChildren(frag);
  }

  function renderControls(snap) {
    selectedNodeLabelEl.textContent = state.selectedNode;
    const node = (snap.nodes || []).find((n) => n.id === state.selectedNode);
    if (node) {
      const status = node.status;
      btnKill.disabled = status === 'Dead';
      btnPause.disabled = status !== 'Alive';
      btnRestart.disabled = status === 'Alive';
    }
    btnKillLeader.disabled = !snap.leaderId;
    btnIsolateLeader.disabled = !snap.leaderId;

    if (!state.draggingSliders && snap.chaos) {
      const dp = Math.round((snap.chaos.dropProb || 0) * 100);
      const dl = Math.round((snap.chaos.delayProb || 0) * 100);
      const md = snap.chaos.maxDelayTicks || 0;
      dropProbEl.value = String(dp);
      delayProbEl.value = String(dl);
      maxDelayEl.value = String(md);
      dropProbValEl.textContent = `${dp}%`;
      delayProbValEl.textContent = `${dl}%`;
      maxDelayValEl.textContent = `${md}t`;
    }
  }

  function renderCommitChart(snap) {
    const history = snap.commitHistory || [];
    const last = history[history.length - 1];
    const sig = history.length === 0 ? 'empty' : `${history.length}:${last.tick}:${last.leaderCommit}:${JSON.stringify(last.commits)}`;
    if (lastChartSig === sig) return;
    lastChartSig = sig;

    const w = 520;
    const h = 170;
    const padL = 34;
    const padR = 14;
    const padT = 14;
    const padB = 24;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    let maxCommit = 1;
    for (const pt of history) {
      for (const id of NODE_IDS) {
        const v = pt.commits?.[id] ?? 0;
        if (v > maxCommit) maxCommit = v;
      }
    }

    const frag = document.createDocumentFragment();
    for (let g = 0; g <= 2; g++) {
      const y = padT + (plotH * g) / 2;
      const line = document.createElementNS(SVG_NS, 'line');
      line.setAttribute('x1', padL);
      line.setAttribute('y1', y);
      line.setAttribute('x2', w - padR);
      line.setAttribute('y2', y);
      line.setAttribute('stroke', '#21262d');
      line.setAttribute('stroke-width', '1');
      frag.appendChild(line);

      const val = Math.round(maxCommit * (1 - g / 2));
      const lbl = document.createElementNS(SVG_NS, 'text');
      lbl.setAttribute('x', padL - 6);
      lbl.setAttribute('y', y + 4);
      lbl.setAttribute('text-anchor', 'end');
      lbl.setAttribute('fill', '#8b949e');
      lbl.setAttribute('font-size', '10');
      lbl.setAttribute('font-family', 'ui-monospace, monospace');
      lbl.textContent = String(val);
      frag.appendChild(lbl);
    }

    if (history.length > 0) {
      const minTick = history[0].tick;
      const maxTick = Math.max(minTick + 1, history[history.length - 1].tick);

      for (const id of NODE_IDS) {
        const pts = history.map((pt, idx) => {
          const x = padL + ((pt.tick - minTick) / (maxTick - minTick)) * plotW;
          const v = pt.commits?.[id] ?? 0;
          const y = padT + plotH - (v / maxCommit) * plotH;
          return `${x.toFixed(1)},${y.toFixed(1)}`;
        });
        if (pts.length === 1) {
          pts.push(`${(padL + plotW).toFixed(1)},${pts[0].split(',')[1]}`);
        }
        const poly = document.createElementNS(SVG_NS, 'polyline');
        poly.setAttribute('fill', 'none');
        poly.setAttribute('stroke', NODE_COLORS[id]);
        poly.setAttribute('stroke-width', '2.2');
        poly.setAttribute('points', pts.join(' '));
        frag.appendChild(poly);
      }

      const tickLbl = document.createElementNS(SVG_NS, 'text');
      tickLbl.setAttribute('x', w - padR);
      tickLbl.setAttribute('y', h - 6);
      tickLbl.setAttribute('text-anchor', 'end');
      tickLbl.setAttribute('fill', '#8b949e');
      tickLbl.setAttribute('font-size', '10');
      tickLbl.setAttribute('font-family', 'ui-monospace, monospace');
      tickLbl.textContent = `ticks ${minTick}..${history[history.length - 1].tick}`;
      frag.appendChild(tickLbl);
    }

    commitChartEl.replaceChildren(frag);
  }

  function eventKindClass(kind) {
    if (kind === 'leader_elected' || kind === 'commit_advanced' || kind === 'chaos_healed') {
      return 'event-kind is-leader';
    }
    if (kind === 'node_killed' || kind === 'rpc_dropped' || kind === 'partition_changed') {
      return 'event-kind is-fault';
    }
    if (kind === 'node_paused' || kind === 'rpc_delayed' || kind === 'step_down') {
      return 'event-kind is-warn';
    }
    return 'event-kind';
  }

  function renderEvents(snap) {
    const events = snap.events || [];
    if (events.length === 0) return;

    const latestSeq = events[events.length - 1].seq;
    if (latestSeq === lastRenderedEventSeq) return;

    if (!eventsCleared) {
      eventListEl.textContent = '';
      eventsCleared = true;
    }

    const frag = document.createDocumentFragment();
    const newOnes = [];
    for (let i = events.length - 1; i >= 0; i--) {
      if (events[i].seq <= lastRenderedEventSeq) break;
      newOnes.push(events[i]);
    }
    for (const ev of newOnes) {
      const row = document.createElement('div');
      row.className = 'event-row';

      const tickEl = document.createElement('span');
      tickEl.className = 'event-tick';
      tickEl.textContent = `t=${ev.tick}`;

      const kindEl = document.createElement('span');
      kindEl.className = eventKindClass(ev.kind);
      kindEl.textContent = ev.kind;

      const detailEl = document.createElement('span');
      detailEl.className = 'event-detail';
      const prefix = ev.nodeId ? `${ev.nodeId}${ev.peerId ? '->' + ev.peerId : ''}: ` : '';
      detailEl.textContent = `${prefix}${ev.detail}`;
      detailEl.title = detailEl.textContent;

      row.append(tickEl, kindEl, detailEl);
      frag.appendChild(row);
    }

    eventListEl.prepend(frag);
    while (eventListEl.childElementCount > 50) {
      eventListEl.lastElementChild.remove();
    }
    lastRenderedEventSeq = latestSeq;
    eventCountEl.textContent = `${events.length} recent`;
  }

  function createMetricBox(label) {
    const box = document.createElement('div');
    box.className = 'metric-box';
    const labelEl = document.createElement('span');
    labelEl.className = 'metric-label';
    labelEl.textContent = label;
    const valueEl = document.createElement('span');
    valueEl.className = 'metric-value';
    valueEl.textContent = '0';
    box.append(labelEl, valueEl);
    return { box, valueEl };
  }

  function createCardView(nodeId) {
    const card = document.createElement('article');
    card.className = 'node-card';
    card.dataset.nodeId = nodeId;

    const header = document.createElement('div');
    header.className = 'node-header';

    const title = document.createElement('h2');
    title.className = 'node-id';
    title.textContent = nodeId;

    const badgeGroup = document.createElement('div');
    badgeGroup.className = 'badge-group';

    const statusBadge = document.createElement('span');
    statusBadge.className = 'role-badge node-status-alive';

    const roleBadge = document.createElement('span');
    roleBadge.className = 'role-badge role-follower';

    badgeGroup.append(statusBadge, roleBadge);
    header.append(title, badgeGroup);

    const metricsGrid = document.createElement('div');
    metricsGrid.className = 'metrics-grid';
    const termBox = createMetricBox('Term');
    const commitBox = createMetricBox('commitIndex');
    const appliedBox = createMetricBox('lastApplied');
    const lagBox = createMetricBox('Log Lag');
    const votedBox = createMetricBox('votedFor');
    const leaderBox = createMetricBox('leaderId');
    metricsGrid.append(termBox.box, commitBox.box, appliedBox.box, lagBox.box, votedBox.box, leaderBox.box);

    const actions = document.createElement('div');
    actions.className = 'card-actions';
    for (const [act, label, cls] of [
      ['kill', 'Kill', 'btn-danger'],
      ['pause', 'Pause', 'btn-warn'],
      ['restart', 'Restart', 'btn-safe'],
      ['isolate', 'Isolate', 'btn-warn'],
      ['reconnect', 'Reconnect', 'btn-neutral'],
    ]) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = `btn btn-sm ${cls}`;
      btn.textContent = label;
      btn.dataset.nodeId = nodeId;
      btn.dataset.action = act;
      actions.appendChild(btn);
    }

    const logSection = document.createElement('div');
    logSection.className = 'log-section';
    const logHeader = document.createElement('div');
    logHeader.className = 'log-header';
    const logTitle = document.createElement('span');
    logTitle.textContent = 'Log Slice';
    const logCount = document.createElement('span');
    logCount.className = 'mono';
    logCount.textContent = '0 entries';
    logHeader.append(logTitle, logCount);

    const logList = document.createElement('div');
    logList.className = 'log-list';
    logSection.append(logHeader, logList);

    card.append(header, metricsGrid, actions, logSection);

    return {
      card,
      statusBadge,
      roleBadge,
      termEl: termBox.valueEl,
      commitEl: commitBox.valueEl,
      appliedEl: appliedBox.valueEl,
      lagEl: lagBox.valueEl,
      votedEl: votedBox.valueEl,
      leaderEl: leaderBox.valueEl,
      logCountEl: logCount,
      logListEl: logList,
      prevStateKey: '',
      prevLogSig: '',
    };
  }

  function buildLogSignature(log, commitIndex) {
    if (!Array.isArray(log) || log.length === 0) {
      return `empty:${commitIndex}`;
    }
    return `${commitIndex}|${log.map((e) => `${e.index}:${e.term}:${e.command}`).join(',')}`;
  }

  function renderNodeCard(node) {
    let view = cardViews.get(node.id);
    if (!view) {
      view = createCardView(node.id);
      cardViews.set(node.id, view);
      clusterGridEl.appendChild(view.card);
    }

    const roleLower = String(node.role || 'Follower').toLowerCase();
    const statusLower = String(node.status || 'Alive').toLowerCase();
    const stateKey = `${roleLower}|${statusLower}|${node.term}|${node.commitIndex}|${node.lastApplied}|${node.replicationLag}|${node.votedFor}|${node.leaderId}`;
    if (view.prevStateKey !== stateKey) {
      view.prevStateKey = stateKey;
      view.card.className = `node-card is-${roleLower} is-${statusLower}`;
      view.statusBadge.textContent = node.status;
      view.statusBadge.className = `role-badge node-status-${statusLower}`;
      view.roleBadge.textContent = node.role;
      view.roleBadge.className = `role-badge role-${roleLower}`;
      view.termEl.textContent = String(node.term);
      view.commitEl.textContent = String(node.commitIndex);
      view.appliedEl.textContent = String(node.lastApplied);
      view.lagEl.textContent = String(node.replicationLag ?? 0);
      view.votedEl.textContent = node.votedFor || '—';
      view.leaderEl.textContent = node.leaderId || '—';
    }

    const entries = Array.isArray(node.log) ? node.log : [];
    const logSig = buildLogSignature(entries, node.commitIndex);
    if (view.prevLogSig !== logSig) {
      view.prevLogSig = logSig;
      view.logCountEl.textContent = `${entries.length} ${entries.length === 1 ? 'entry' : 'entries'}`;

      const frag = document.createDocumentFragment();
      if (entries.length === 0) {
        const emptyEl = document.createElement('div');
        emptyEl.className = 'log-empty';
        emptyEl.textContent = '(empty log)';
        frag.appendChild(emptyEl);
      } else {
        for (const entry of entries) {
          const isCommitted = entry.index <= node.commitIndex;
          const row = document.createElement('div');
          row.className = `log-entry ${isCommitted ? 'committed' : 'uncommitted'}`;

          const idxEl = document.createElement('span');
          idxEl.className = 'log-idx';
          idxEl.textContent = `#${entry.index}`;

          const termEl = document.createElement('span');
          termEl.className = 'log-term';
          termEl.textContent = `T${entry.term}`;

          const cmdEl = document.createElement('span');
          cmdEl.className = 'log-cmd';
          cmdEl.textContent = entry.command;
          cmdEl.title = entry.command;

          const stateEl = document.createElement('span');
          stateEl.className = 'log-state';
          stateEl.textContent = isCommitted ? 'committed' : 'pending';

          row.append(idxEl, termEl, cmdEl, stateEl);
          frag.appendChild(row);
        }
      }
      view.logListEl.replaceChildren(frag);
      view.logListEl.scrollTop = view.logListEl.scrollHeight;
    }
  }

  function renderWsStatus() {
    const labels = {
      connected: 'Connected',
      connecting: 'Connecting',
      disconnected: 'Reconnecting',
    };
    wsStatusEl.textContent = labels[state.wsStatus] || state.wsStatus;
    wsStatusEl.className = `status-badge status-${state.wsStatus}`;
  }

  function renderSnapshot(snap) {
    const leaderText = snap.leaderId ? snap.leaderId : 'Electing...';
    if (lastLeaderText !== leaderText) {
      lastLeaderText = leaderText;
      clusterLeaderEl.textContent = leaderText;
    }

    let maxTerm = 0;
    for (const n of snap.nodes || []) {
      if (n.term > maxTerm) maxTerm = n.term;
    }
    const termText = String(maxTerm);
    if (lastTermText !== termText) {
      lastTermText = termText;
      clusterTermEl.textContent = termText;
    }

    const tickText = String(snap.tick ?? 0);
    if (lastTickText !== tickText) {
      lastTickText = tickText;
      clusterTickEl.textContent = tickText;
    }

    const splitBrain = Boolean(snap.splitBrainDetected);
    if (lastSplitBrain !== splitBrain) {
      lastSplitBrain = splitBrain;
      safetyBadgeEl.textContent = splitBrain ? 'Split-Brain!' : 'No Split-Brain';
      safetyBadgeEl.className = `status-badge ${splitBrain ? 'status-alert' : 'status-safe'}`;
    }

    if (!gridCleared && Array.isArray(snap.nodes) && snap.nodes.length > 0) {
      clusterGridEl.textContent = '';
      gridCleared = true;
    }

    renderTopology(snap);
    renderControls(snap);
    renderCommitChart(snap);
    renderEvents(snap);

    for (const node of snap.nodes || []) {
      renderNodeCard(node);
    }
  }

  function renderLoop() {
    if (state.wsDirty) {
      state.wsDirty = false;
      renderWsStatus();
    }
    if (state.dirty && state.snapshot) {
      state.dirty = false;
      state.selectionDirty = false;
      renderSnapshot(state.snapshot);
    } else if (state.selectionDirty && state.snapshot) {
      state.selectionDirty = false;
      renderTopology(state.snapshot);
      renderControls(state.snapshot);
    }
    window.requestAnimationFrame(renderLoop);
  }

  function runNodeAction(nodeId, action) {
    if (action === 'kill' || action === 'pause' || action === 'restart') {
      postChaos('/chaos/kill', { nodeId, action }, (d) => `${d.nodeId}: ${d.action} (${d.status})`);
      return;
    }
    if (action === 'isolate' || action === 'reconnect') {
      postChaos('/chaos/partition', { nodeId, action }, (d) => `${d.nodeId || nodeId}: ${d.action}`);
    }
  }

  svgNodesEl.addEventListener('click', (event) => {
    const group = event.target.closest('.topo-node');
    if (!group) return;
    state.selectedNode = group.dataset.nodeId;
    state.selectionDirty = true;
  });

  svgLinksEl.addEventListener('click', (event) => {
    const hit = event.target.closest('.link-hit');
    if (!hit) return;
    const from = hit.dataset.from;
    const to = hit.dataset.to;
    const view = linkViews.get(`${from}->${to}`);
    const drop = !(view && view.dropped);
    postChaos('/chaos/partition', { action: 'link', from, to, drop, symmetric: false },
      () => `Link ${from} -> ${to} ${drop ? 'dropped' : 'restored'}`);
  });

  clusterGridEl.addEventListener('click', (event) => {
    const btn = event.target.closest('button[data-action]');
    if (!btn) return;
    const { nodeId, action } = btn.dataset;
    state.selectedNode = nodeId;
    state.selectionDirty = true;
    runNodeAction(nodeId, action);
  });

  btnKill.addEventListener('click', () => runNodeAction(state.selectedNode, 'kill'));
  btnPause.addEventListener('click', () => runNodeAction(state.selectedNode, 'pause'));
  btnRestart.addEventListener('click', () => runNodeAction(state.selectedNode, 'restart'));
  btnIsolate.addEventListener('click', () => runNodeAction(state.selectedNode, 'isolate'));
  btnReconnect.addEventListener('click', () => runNodeAction(state.selectedNode, 'reconnect'));
  btnKillLeader.addEventListener('click', () => runNodeAction('leader', 'kill'));
  btnIsolateLeader.addEventListener('click', () => runNodeAction('leader', 'isolate'));
  btnHealPartitions.addEventListener('click', () => {
    postChaos('/chaos/partition', { action: 'heal' }, () => 'All partitions cleared');
  });
  healAllBtn.addEventListener('click', () => {
    postChaos('/chaos/heal', {}, () => 'Cluster healed: partitions cleared & nodes restarted');
  });

  function sendNetworkFaults() {
    const dropProb = Number(dropProbEl.value) / 100;
    const delayProb = Number(delayProbEl.value) / 100;
    const maxDelayTicks = Number(maxDelayEl.value);
    postChaos('/chaos/network', { dropProb, delayProb, maxDelayTicks },
      () => `Network faults: drop=${dropProbEl.value}% delay=${delayProbEl.value}% max=${maxDelayTicks}t`);
  }

  for (const slider of [dropProbEl, delayProbEl, maxDelayEl]) {
    slider.addEventListener('pointerdown', () => { state.draggingSliders = true; });
    slider.addEventListener('input', () => {
      state.draggingSliders = true;
      dropProbValEl.textContent = `${dropProbEl.value}%`;
      delayProbValEl.textContent = `${delayProbEl.value}%`;
      maxDelayValEl.textContent = `${maxDelayEl.value}t`;
    });
    slider.addEventListener('change', () => {
      state.draggingSliders = false;
      sendNetworkFaults();
    });
  }

  cmdFormEl.addEventListener('submit', async (event) => {
    event.preventDefault();
    const command = cmdInputEl.value.trim();
    if (!command) return;

    cmdSubmitEl.disabled = true;
    cmdFeedbackEl.className = 'feedback-line';
    cmdFeedbackEl.textContent = 'Submitting command...';

    try {
      const resp = await fetch('/cmd', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ command }),
      });
      const data = await resp.json();
      if (!resp.ok || !data.ok) {
        cmdFeedbackEl.className = 'feedback-line is-err';
        cmdFeedbackEl.textContent = data.error || `Request failed (${resp.status})`;
        return;
      }
      cmdFeedbackEl.className = 'feedback-line is-ok';
      cmdFeedbackEl.textContent = `Appended "${data.command}" at index #${data.index} (term ${data.term}) via ${data.leaderId}`;
      cmdInputEl.value = '';
    } catch (err) {
      cmdFeedbackEl.className = 'feedback-line is-err';
      cmdFeedbackEl.textContent = `Network error: ${err.message}`;
    } finally {
      cmdSubmitEl.disabled = false;
      cmdInputEl.focus();
    }
  });

  initTopologySVG();
  connectWebSocket();
  window.requestAnimationFrame(renderLoop);
})();
