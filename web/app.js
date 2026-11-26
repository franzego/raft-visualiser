(() => {
  'use strict';

  // Decoupled state store: WebSocket events only mutate this object and mark it dirty.
  const state = {
    snapshot: null,
    dirty: false,
    wsStatus: 'connecting',
    wsDirty: true,
  };

  const wsStatusEl = document.getElementById('ws-status');
  const clusterLeaderEl = document.getElementById('cluster-leader');
  const clusterTickEl = document.getElementById('cluster-tick');
  const clusterGridEl = document.getElementById('cluster-grid');
  const cmdFormEl = document.getElementById('cmd-form');
  const cmdInputEl = document.getElementById('cmd-input');
  const cmdSubmitEl = document.getElementById('cmd-submit');
  const cmdFeedbackEl = document.getElementById('cmd-feedback');

  // Cache DOM references per node ID so rapid heartbeats never rebuild unchanged cards.
  const nodeViews = new Map();
  let lastLeaderText = null;
  let lastTickText = null;
  let gridCleared = false;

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

    ws.onopen = () => {
      setWsStatus('connected');
    };

    // Parse JSON only; zero DOM reads or writes here.
    ws.onmessage = (event) => {
      try {
        state.snapshot = JSON.parse(event.data);
        state.dirty = true;
      } catch (err) {
        console.error('Failed to parse WebSocket snapshot:', err);
      }
    };

    ws.onerror = () => {
      setWsStatus('disconnected');
    };

    ws.onclose = () => {
      setWsStatus('disconnected');
      window.setTimeout(connectWebSocket, 1000);
    };
  }

  function createNodeView(nodeId) {
    const card = document.createElement('article');
    card.className = 'node-card';
    card.dataset.nodeId = nodeId;

    const header = document.createElement('div');
    header.className = 'node-header';

    const title = document.createElement('h2');
    title.className = 'node-id';
    title.textContent = nodeId;

    const roleBadge = document.createElement('span');
    roleBadge.className = 'role-badge role-follower';

    header.append(title, roleBadge);

    const metricsGrid = document.createElement('div');
    metricsGrid.className = 'metrics-grid';

    const termBox = createMetricBox('Term');
    const commitBox = createMetricBox('commitIndex');
    const appliedBox = createMetricBox('lastApplied');
    const votedBox = createMetricBox('votedFor');

    metricsGrid.append(termBox.box, commitBox.box, appliedBox.box, votedBox.box);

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
    card.append(header, metricsGrid, logSection);

    return {
      card,
      roleBadge,
      termEl: termBox.valueEl,
      commitEl: commitBox.valueEl,
      appliedEl: appliedBox.valueEl,
      votedEl: votedBox.valueEl,
      logCountEl: logCount,
      logListEl: logList,
      prevRole: null,
      prevTerm: null,
      prevCommit: null,
      prevApplied: null,
      prevVoted: null,
      prevLogSig: null,
    };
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

  function buildLogSignature(log, commitIndex) {
    if (!Array.isArray(log) || log.length === 0) {
      return `empty:${commitIndex}`;
    }
    return `${commitIndex}|${log.map((e) => `${e.index}:${e.term}:${e.command}`).join(',')}`;
  }

  function renderNode(node) {
    let view = nodeViews.get(node.id);
    if (!view) {
      view = createNodeView(node.id);
      nodeViews.set(node.id, view);
      clusterGridEl.appendChild(view.card);
    }

    const roleLower = String(node.role || 'Follower').toLowerCase();
    if (view.prevRole !== node.role) {
      view.prevRole = node.role;
      view.roleBadge.textContent = node.role;
      view.roleBadge.className = `role-badge role-${roleLower}`;
      view.card.className = `node-card is-${roleLower}`;
    }

    if (view.prevTerm !== node.term) {
      view.prevTerm = node.term;
      view.termEl.textContent = String(node.term);
    }

    if (view.prevCommit !== node.commitIndex) {
      view.prevCommit = node.commitIndex;
      view.commitEl.textContent = String(node.commitIndex);
    }

    if (view.prevApplied !== node.lastApplied) {
      view.prevApplied = node.lastApplied;
      view.appliedEl.textContent = String(node.lastApplied);
    }

    const votedText = node.votedFor ? node.votedFor : '—';
    if (view.prevVoted !== votedText) {
      view.prevVoted = votedText;
      view.votedEl.textContent = votedText;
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

    const tickText = String(snap.tick ?? 0);
    if (lastTickText !== tickText) {
      lastTickText = tickText;
      clusterTickEl.textContent = tickText;
    }

    if (!gridCleared && Array.isArray(snap.nodes) && snap.nodes.length > 0) {
      clusterGridEl.textContent = '';
      gridCleared = true;
    }

    if (Array.isArray(snap.nodes)) {
      for (const node of snap.nodes) {
        renderNode(node);
      }
    }
  }

  function renderLoop() {
    if (state.wsDirty) {
      state.wsDirty = false;
      renderWsStatus();
    }
    if (state.dirty && state.snapshot) {
      state.dirty = false;
      renderSnapshot(state.snapshot);
    }
    window.requestAnimationFrame(renderLoop);
  }

  cmdFormEl.addEventListener('submit', async (event) => {
    event.preventDefault();
    const command = cmdInputEl.value.trim();
    if (!command) {
      return;
    }

    cmdSubmitEl.disabled = true;
    cmdFeedbackEl.className = 'cmd-feedback';
    cmdFeedbackEl.textContent = 'Submitting command...';

    try {
      const resp = await fetch('/cmd', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ command }),
      });
      const data = await resp.json();

      if (!resp.ok || !data.ok) {
        cmdFeedbackEl.className = 'cmd-feedback is-err';
        cmdFeedbackEl.textContent = data.error || `Request failed (${resp.status})`;
        return;
      }

      cmdFeedbackEl.className = 'cmd-feedback is-ok';
      cmdFeedbackEl.textContent = `Appended "${data.command}" at index #${data.index} (term ${data.term}) via ${data.leaderId}`;
      cmdInputEl.value = '';
    } catch (err) {
      cmdFeedbackEl.className = 'cmd-feedback is-err';
      cmdFeedbackEl.textContent = `Network error: ${err.message}`;
    } finally {
      cmdSubmitEl.disabled = false;
      cmdInputEl.focus();
    }
  });

  connectWebSocket();
  window.requestAnimationFrame(renderLoop);
})();
