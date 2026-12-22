// Quorum frontend — vanilla JS, no deps, no CDNs.
// Talks to the backend ONLY via its REST API + SSE stream.
// API base URL comes from config.js (window.__QUORUM_API_URL__, baked from
// VITE_API_URL at build time). Nothing here invents cluster data: when the
// backend is unreachable the UI shows an honest offline/unknown state.
(function () {
  'use strict';

  var API = (window.__QUORUM_API_URL__ || 'http://localhost:8080').replace(/\/+$/, '');
  var REDUCED_MOTION = window.matchMedia &&
    window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  var LETTERS = ['A', 'B', 'C', 'D', 'E'];
  // Pentagon layout (percent of stage) and the partition cluster layout:
  // minority [A,B] glides left, majority [C,D,E] glides right.
  var POS_HOME = [[50, 16], [82, 41], [68, 81], [32, 81], [18, 41]];
  var POS_PART = [[23, 31], [23, 73], [77, 20], [77, 51], [77, 82]];
  var MAX_PACKETS = 22;

  function $(id) { return document.getElementById(id); }
  var els = {
    stage: $('stage'), wires: $('wires'), partitionBanner: $('partitionBanner'),
    connStatus: $('connStatus'), connText: $('connText'),
    offlineBanner: $('offlineBanner'), offlineText: $('offlineText'),
    leaderBadge: $('leaderBadge'), aliveChip: $('aliveChip'),
    majorityChip: $('majorityChip'), storageChip: $('storageChip'),
    stageNote: $('stageNote'), events: $('events'), eventsLiveTag: $('eventsLiveTag'),
    logGrid: $('logGrid'), consistencyBadge: $('consistencyBadge'),
    keyInput: $('keyInput'), valueInput: $('valueInput'), viaSelect: $('viaSelect'),
    writeBtn: $('writeBtn'), writeResult: $('writeResult'),
    killLeaderBtn: $('killLeaderBtn'), partitionBtn: $('partitionBtn'),
    healBtn: $('healBtn'), resetBtn: $('resetBtn'), chaosResult: $('chaosResult'),
    demoPanel: $('demoPanel'), demoHeading: $('demoHeading'), demoBody: $('demoBody'),
    demoStatus: $('demoStatus'), demoProgress: $('demoProgress'),
    demoStartBtn: $('demoStartBtn'), demoActionBtn: $('demoActionBtn'),
    demoRetryBtn: $('demoRetryBtn'), demoExitBtn: $('demoExitBtn'),
    apiLine: $('apiLine')
  };
  els.apiLine.textContent = 'Backend API: ' + API;

  // ---------------------------------------------------------------- helpers
  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
    });
  }
  function nodeLabel(id, state) {
    var n = state && state.nodes && state.nodes[id];
    if (n && n.name) return n.name;
    return 'Node ' + (LETTERS[id] || id);
  }
  function fmtTime(t) {
    if (t == null || t === '') return '';
    var d = null;
    if (typeof t === 'number') d = new Date(t < 1e12 ? t * 1000 : t);
    else if (/^\d+$/.test(String(t))) { var n = Number(t); d = new Date(n < 1e12 ? n * 1000 : n); }
    else { var p = Date.parse(t); if (!isNaN(p)) d = new Date(p); }
    if (d && !isNaN(d.getTime())) {
      return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    }
    return String(t);
  }
  function kvText(kv) {
    var keys = Object.keys(kv || {});
    if (!keys.length) return '';
    return keys.sort().map(function (k) { return k + ' = ' + kv[k]; }).join(' · ');
  }
  function logSignature(node) {
    return (node.log || []).map(function (e) {
      return e.index + ':' + e.term + ':' + e.key + '=' + e.value + ':' + (e.committed ? 1 : 0);
    }).join('|') + '#c' + node.commitIndex;
  }
  function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }

  // ------------------------------------------------------------------- state
  var currentState = null;      // last real /api/state payload, or null
  var connMode = 'connecting';  // connecting | stream | polling | reconnecting | offline
  var sseHealthy = false;
  var sse = null;
  var lastSuccessAt = 0;
  var pollFailing = false;
  var lastPollAt = 0;
  var pollInFlight = false;
  var healthFetched = false;
  var lastMessageId = 0;
  var seenFirstState = false;
  var displayedPos = POS_HOME.map(function (p) { return [p[0], p[1]]; });
  var targetPos = POS_HOME;
  var posAnimRunning = false;
  var eventsSig = '';
  var logsSig = '';
  var viaSig = '';

  // ------------------------------------------------------------- node cards
  var nodeEls = [];
  var wireEls = [];
  (function buildStage() {
    var NS = 'http://www.w3.org/2000/svg';
    for (var a = 0; a < 5; a++) {
      for (var b = a + 1; b < 5; b++) {
        var line = document.createElementNS(NS, 'line');
        line.setAttribute('class', 'wire');
        els.wires.appendChild(line);
        wireEls.push({ a: a, b: b, el: line });
      }
    }
    for (var i = 0; i < 5; i++) {
      (function (id) {
        var btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'node unknown';
        btn.style.left = displayedPos[id][0] + '%';
        btn.style.top = displayedPos[id][1] + '%';
        btn.innerHTML =
          '<span class="node-top"><span class="node-letter">' + LETTERS[id] + '</span>' +
          '<span class="node-crown" aria-hidden="true"></span></span>' +
          '<span class="node-name">Node ' + LETTERS[id] + '</span>' +
          '<span class="node-role">—</span>' +
          '<span class="node-meta">term — · log — · commit —</span>' +
          '<span class="node-kv"></span>' +
          '<span class="node-group" hidden></span>';
        btn.title = 'Node ' + LETTERS[id] + ' — tap karke band / chalu karo';
        btn.setAttribute('aria-label', 'Node ' + LETTERS[id] + ', state unknown. Tap to toggle.');
        btn.addEventListener('click', function () { toggleNode(id); });
        els.stage.appendChild(btn);
        nodeEls.push({
          btn: btn,
          crown: btn.querySelector('.node-crown'),
          name: btn.querySelector('.node-name'),
          role: btn.querySelector('.node-role'),
          meta: btn.querySelector('.node-meta'),
          kv: btn.querySelector('.node-kv'),
          group: btn.querySelector('.node-group'),
          sig: ''
        });
      })(i);
    }
  })();

  function drawWires() {
    var st = currentState;
    wireEls.forEach(function (w) {
      var pa = displayedPos[w.a], pb = displayedPos[w.b];
      w.el.setAttribute('x1', pa[0]); w.el.setAttribute('y1', pa[1]);
      w.el.setAttribute('x2', pb[0]); w.el.setAttribute('y2', pb[1]);
      var cls = 'wire';
      if (!st) cls += ' faint';
      else {
        var na = st.nodes[w.a], nb = st.nodes[w.b];
        if (na && nb) {
          if (st.partitioned && na.group !== nb.group) cls += ' cut';
          else if (na.down || nb.down) cls += ' dead';
          else if (w.a === st.leaderId || w.b === st.leaderId) cls += ' hot';
        }
      }
      if (w.el.getAttribute('class') !== cls) w.el.setAttribute('class', cls);
    });
  }

  function animatePositions() {
    if (posAnimRunning) return;
    if (REDUCED_MOTION) {
      displayedPos = targetPos.map(function (p) { return [p[0], p[1]]; });
      placeNodes(); drawWires();
      return;
    }
    posAnimRunning = true;
    function frame() {
      var moving = false;
      for (var i = 0; i < 5; i++) {
        for (var j = 0; j < 2; j++) {
          var diff = targetPos[i][j] - displayedPos[i][j];
          if (Math.abs(diff) > 0.08) {
            displayedPos[i][j] += diff * 0.09;
            moving = true;
          } else displayedPos[i][j] = targetPos[i][j];
        }
      }
      placeNodes(); drawWires();
      if (moving) requestAnimationFrame(frame);
      else posAnimRunning = false;
    }
    requestAnimationFrame(frame);
  }
  function placeNodes() {
    nodeEls.forEach(function (n, i) {
      n.btn.style.left = displayedPos[i][0] + '%';
      n.btn.style.top = displayedPos[i][1] + '%';
    });
  }

  // ---------------------------------------------------------------- packets
  function spawnPacket(from, to, type) {
    if (REDUCED_MOTION) return;
    if (from == null || to == null || !displayedPos[from] || !displayedPos[to]) return;
    if (els.stage.querySelectorAll('.packet').length >= MAX_PACKETS) return;
    var rect = els.stage.getBoundingClientRect();
    if (!rect.width) return;
    var x1 = displayedPos[from][0] / 100 * rect.width;
    var y1 = displayedPos[from][1] / 100 * rect.height;
    var x2 = displayedPos[to][0] / 100 * rect.width;
    var y2 = displayedPos[to][1] / 100 * rect.height;
    var p = document.createElement('div');
    var kind = /vote/i.test(type || '') && !/grant/i.test(type || '') ? ' vote'
      : /grant|ack|response/i.test(type || '') ? ' ack' : '';
    p.className = 'packet' + kind;
    p.title = type || '';
    els.stage.appendChild(p);
    var anim = p.animate([
      { transform: 'translate(' + x1 + 'px,' + y1 + 'px) translate(-50%,-50%) scale(.7)', opacity: 0 },
      { transform: 'translate(' + ((x1 + x2) / 2) + 'px,' + ((y1 + y2) / 2) + 'px) translate(-50%,-50%) scale(1)', opacity: 1, offset: 0.25 },
      { transform: 'translate(' + x2 + 'px,' + y2 + 'px) translate(-50%,-50%) scale(.85)', opacity: 0.9 }
    ], { duration: 640, easing: 'cubic-bezier(.22,1,.36,1)' });
    anim.onfinish = function () { p.remove(); };
    setTimeout(function () { if (p.parentNode) p.remove(); }, 1200);
  }

  // -------------------------------------------------------------------- API
  // Always resolves. Non-2xx bodies are parsed too — the backend explains
  // rejections in {message, error} and the UI must show that real reason.
  function apiFetch(path, options) {
    options = options || {};
    var ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    var timer = ctrl ? setTimeout(function () { ctrl.abort(); }, options.timeout || 7000) : null;
    var init = {
      method: options.method || 'GET',
      headers: { 'Content-Type': 'application/json' }
    };
    if (options.body !== undefined) init.body = JSON.stringify(options.body);
    if (ctrl) init.signal = ctrl.signal;
    return fetch(API + path, init).then(function (r) {
      return r.text().then(function (text) {
        var body = null;
        try { body = text ? JSON.parse(text) : null; } catch (e) { body = null; }
        return { ok: r.ok, status: r.status, body: body, raw: text };
      });
    }).catch(function (err) {
      return { ok: false, status: 0, body: null, networkError: err };
    }).then(function (res) {
      if (timer) clearTimeout(timer);
      return res;
    });
  }
  function bodyMessage(res, fallback) {
    var b = res && res.body;
    if (b && (b.message || b.error)) {
      return b.message && b.error && b.message !== b.error
        ? b.message + ' (' + b.error + ')' : (b.message || b.error);
    }
    if (res && res.networkError) return 'Backend tak request nahi pahunchi (' + API + '). Backend chal raha hai?';
    if (res && res.status) return fallback + ' (HTTP ' + res.status + ')';
    return fallback;
  }

  function fetchState() {
    if (pollInFlight) return Promise.resolve(currentState);
    pollInFlight = true;
    lastPollAt = Date.now();
    return apiFetch('/api/state', { timeout: 5000 }).then(function (res) {
      pollInFlight = false;
      if (res.ok && res.body && Array.isArray(res.body.nodes)) {
        pollFailing = false;
        applyState(res.body, 'poll');
      } else {
        notePollFailure();
      }
      return currentState;
    });
  }
  function notePollFailure() {
    pollFailing = true;
    if (!lastSuccessAt) enterOffline();
    else if (Date.now() - lastSuccessAt > 7000 && !sseHealthy) enterOffline();
    else updateConn();
  }

  function fetchHealthOnce() {
    if (healthFetched) return;
    healthFetched = true;
    apiFetch('/api/health', { timeout: 5000 }).then(function (res) {
      if (res.ok && res.body) {
        var bits = [];
        if (res.body.service) bits.push(res.body.service);
        if (typeof res.body.persistent === 'boolean') {
          bits.push(res.body.persistent ? 'data disk par persistent hai' : 'data sirf memory mein hai');
        }
        if (bits.length) els.apiLine.textContent = 'Backend API: ' + API + ' · ' + bits.join(' · ');
      } else healthFetched = false;
    });
  }

  // -------------------------------------------------------------------- SSE
  function connectStream() {
    if (typeof EventSource === 'undefined') { updateConn(); return; }
    try { sse = new EventSource(API + '/api/events/stream'); }
    catch (e) { sse = null; updateConn(); return; }
    sse.addEventListener('state', function (ev) {
      var data = null;
      try { data = JSON.parse(ev.data); } catch (e) { return; }
      if (data && Array.isArray(data.nodes)) {
        sseHealthy = true;
        pollFailing = false;
        applyState(data, 'stream');
      }
    });
    sse.onopen = function () { /* healthy only once a state event lands */ };
    sse.onerror = function () {
      var wasHealthy = sseHealthy;
      sseHealthy = false;
      if (sse && sse.readyState === EventSource.CLOSED) {
        var dead = sse; sse = null;
        try { dead.close(); } catch (e) {}
        setTimeout(connectStream, 3000);
      }
      // EventSource auto-reconnects otherwise; polling covers the gap.
      if (wasHealthy || !currentState) fetchState();
      updateConn();
    };
  }

  // ------------------------------------------------------- connection state
  function deriveConn() {
    if (!currentState) return lastSuccessAt && Date.now() - lastSuccessAt <= 7000 ? 'reconnecting' : 'offline';
    if (sseHealthy) return 'stream';
    if (pollFailing && Date.now() - lastSuccessAt > 4000) return 'reconnecting';
    return 'polling';
  }
  function updateConn() {
    var mode = currentState || lastSuccessAt ? deriveConn() : connMode;
    if (!currentState && !lastSuccessAt && connMode === 'connecting' && !pollFailing) mode = 'connecting';
    if (!currentState && pollFailing) mode = 'offline';
    connMode = mode;
    els.connStatus.className = 'status ' + mode;
    var text = {
      connecting: 'Backend se jud raha hai… (' + API + ')',
      stream: 'Live connected · stream (SSE) · ' + API,
      polling: 'Connected · polling fallback (stream reconnect ho raha hai) · ' + API,
      reconnecting: 'Connection toota — reconnect kar raha hun… (' + API + ')',
      offline: 'Backend offline · ' + API
    }[mode];
    if (els.connText.textContent !== text) els.connText.textContent = text;
    els.eventsLiveTag.textContent = mode === 'stream' ? 'live · stream'
      : mode === 'polling' ? 'live · polling' : mode;
    els.eventsLiveTag.className = 'live-tag ' + mode;
    var offline = mode === 'offline';
    els.offlineBanner.hidden = !offline;
    if (offline) {
      els.offlineText.textContent =
        'API ' + API + ' par jawab nahi de raha. Pehle backend chalao (local par backend service ' +
        'start karo, ya deployed backend ka URL check karo) — backend aate hi ye page khud jud ' +
        'jayega, refresh ki zaroorat nahi. Tab tak koi fake data nahi dikha raha.';
    }
    document.body.classList.toggle('is-offline', offline);
    refreshControlStates();
  }
  function enterOffline() {
    var had = !!currentState;
    currentState = null;
    sseHealthy = false;
    if (had || connMode !== 'offline') renderUnknown();
    updateConn();
  }

  // ------------------------------------------------------------ control gate
  var demoActive = false;
  function refreshControlStates() {
    var usable = !!currentState && connMode !== 'offline' && !demoActive;
    [els.writeBtn, els.keyInput, els.valueInput, els.viaSelect,
     els.killLeaderBtn, els.partitionBtn, els.healBtn, els.resetBtn].forEach(function (el) {
      el.disabled = !usable;
    });
    nodeEls.forEach(function (n) { n.btn.disabled = !usable; });
    if (usable && currentState) {
      els.killLeaderBtn.disabled = currentState.leaderId == null;
    }
    els.demoStartBtn.disabled = !currentState || demoActive;
    document.body.classList.toggle('demo-active', demoActive);
  }

  // ----------------------------------------------------------------- render
  function applyState(state, source) {
    currentState = state;
    lastSuccessAt = Date.now();
    if (source === 'stream') sseHealthy = true;
    fetchHealthOnce();
    render(state);
    updateConn();
  }

  function renderUnknown() {
    els.leaderBadge.textContent = 'Leader: — (backend offline)';
    els.leaderBadge.className = 'leader-badge none';
    els.aliveChip.textContent = 'Alive: —';
    els.majorityChip.textContent = 'Majority: 3/5';
    els.storageChip.hidden = true;
    els.stage.classList.remove('partitioned');
    els.partitionBanner.classList.remove('show');
    targetPos = POS_HOME;
    animatePositions();
    nodeEls.forEach(function (n, i) {
      n.btn.className = 'node unknown';
      n.crown.textContent = '';
      n.name.textContent = 'Node ' + LETTERS[i];
      n.role.textContent = 'unknown';
      n.meta.textContent = 'term — · log — · commit —';
      n.kv.textContent = '';
      n.group.hidden = true;
      n.btn.title = 'Backend offline hai — node ki asli state maloom nahi';
      n.btn.setAttribute('aria-label', 'Node ' + LETTERS[i] + ', state unknown because backend is offline');
      n.sig = 'unknown';
    });
    drawWires();
    els.events.innerHTML = '<div class="event muted-event">Backend offline hai — koi event nahi dikha sakta, aur fake event banaunga bhi nahi.</div>';
    eventsSig = 'offline';
    els.logGrid.innerHTML = LETTERS.map(function (L) {
      return '<div class="log-card unknown"><h4>Node ' + L + ' <span>unknown</span></h4>' +
        '<div class="empty">Backend offline — is server ki copy maloom nahi.</div></div>';
    }).join('');
    logsSig = 'offline';
    els.consistencyBadge.textContent = 'Copies: —';
    els.consistencyBadge.className = 'consistency-badge';
    setViaLabels(null);
  }

  function setViaLabels(state) {
    var labels = ['Auto — current leader'];
    for (var i = 0; i < 5; i++) {
      var n = state && state.nodes[i];
      var label = 'Node ' + LETTERS[i];
      if (n) {
        if (n.down) label += ' — band hai';
        else if (n.role === 'LEADER') label += ' — leader 👑';
        else label += ' — ' + String(n.role || '').toLowerCase();
        if (state.partitioned) label += n.group === 0 ? ' · minority [A,B]' : ' · majority [C,D,E]';
      }
      labels.push(label);
    }
    var sig = labels.join('|');
    if (sig === viaSig) return;
    viaSig = sig;
    Array.prototype.forEach.call(els.viaSelect.options, function (opt, idx) {
      opt.textContent = labels[idx];
    });
  }

  function render(state) {
    var nodes = state.nodes;
    var alive = nodes.filter(function (n) { return !n.down; }).length;
    var leader = state.leaderId != null ? nodes[state.leaderId] : null;
    if (leader && leader.down) leader = null;

    els.leaderBadge.textContent = leader
      ? '👑 Leader: ' + leader.name + ' · term ' + leader.term
      : 'Leader: election chal raha hai…';
    els.leaderBadge.className = 'leader-badge' + (leader ? '' : ' none');
    els.aliveChip.textContent = 'Alive: ' + alive + '/5';
    els.aliveChip.className = 'chip' + (alive >= 3 ? ' good' : ' bad');
    els.majorityChip.textContent = 'Majority: ' + (state.majority || 3) + '/5' +
      (alive >= (state.majority || 3) ? ' ✓ ban sakti hai' : ' ✗ nahi banegi');
    els.majorityChip.className = 'chip' + (alive >= (state.majority || 3) ? ' good' : ' bad');
    if (typeof state.persistent === 'boolean') {
      els.storageChip.hidden = false;
      els.storageChip.textContent = state.persistent ? '💾 Persistent (disk)' : 'Memory only';
    } else els.storageChip.hidden = true;

    els.stage.classList.toggle('partitioned', !!state.partitioned);
    els.partitionBanner.classList.toggle('show', !!state.partitioned);
    var wantPos = state.partitioned ? POS_PART : POS_HOME;
    if (wantPos !== targetPos) { targetPos = wantPos; animatePositions(); }

    nodes.forEach(function (n, i) {
      var el = nodeEls[i];
      if (!el) return;
      var role = n.down ? 'DOWN' : (n.role || 'FOLLOWER');
      var sig = [n.name, role, n.term, n.logLength != null ? n.logLength : (n.log || []).length,
        n.commitIndex, kvText(n.kv), state.partitioned ? n.group : -1].join('|');
      if (sig === el.sig) return;
      el.sig = sig;
      el.btn.className = 'node' + (n.down ? ' down'
        : role === 'LEADER' ? ' leader'
        : role === 'CANDIDATE' ? ' candidate' : ' follower');
      el.crown.textContent = !n.down && role === 'LEADER' ? '👑' : n.down ? '💀' : '';
      el.name.textContent = n.name || ('Node ' + LETTERS[i]);
      el.role.textContent = n.down ? 'band hai' : role.toLowerCase();
      el.meta.textContent = 'term ' + n.term +
        ' · log ' + (n.logLength != null ? n.logLength : (n.log || []).length) +
        ' · commit ' + n.commitIndex;
      var kv = kvText(n.kv);
      el.kv.textContent = kv;
      el.kv.title = kv;
      if (state.partitioned) {
        el.group.hidden = false;
        el.group.textContent = n.group === 0 ? 'minority [A,B]' : 'majority [C,D,E]';
        el.group.className = 'node-group ' + (n.group === 0 ? 'minority' : 'majority');
      } else el.group.hidden = true;
      el.btn.title = (n.name || 'Node ' + LETTERS[i]) + ' — tap karke ' +
        (n.down ? 'chalu' : 'band') + ' karo';
      el.btn.setAttribute('aria-label',
        (n.name || 'Node ' + LETTERS[i]) + ', ' + (n.down ? 'band hai' : role.toLowerCase()) +
        ', term ' + n.term + '. Tap to ' + (n.down ? 'revive' : 'kill') + ' this node.');
    });
    drawWires();
    setViaLabels(state);
    els.partitionBtn.textContent = state.partitioned
      ? '✂ Network kata hua hai — jodo' : '✂ Network kaato (2 | 3)';

    // packets for new messages only; never replay the backlog on first load
    var messages = state.messages || [];
    var maxId = messages.reduce(function (m, x) { return Math.max(m, x.id || 0); }, 0);
    if (!seenFirstState) { seenFirstState = true; lastMessageId = maxId; }
    else {
      if (maxId < lastMessageId) lastMessageId = 0; // backend reset: ids restarted
      messages.slice().sort(function (x, y) { return x.id - y.id; }).forEach(function (m) {
        if (m.id > lastMessageId) { lastMessageId = m.id; spawnPacket(m.from, m.to, m.type); }
      });
    }

    renderEvents(state);
    renderLogs(state);
  }

  function renderEvents(state) {
    var events = (state.events || []).slice(0, 50);
    var sig = events.length + ':' + (events[0] ? events[0].id : 0) + ':' +
      (events.length ? events[events.length - 1].id : 0);
    if (sig === eventsSig) return;
    eventsSig = sig;
    if (!events.length) {
      els.events.innerHTML = '<div class="event muted-event">Abhi koi event nahi hua.</div>';
      return;
    }
    els.events.innerHTML = events.map(function (e) {
      var t = fmtTime(e.time);
      return '<div class="event">' +
        (t ? '<span class="event-time">' + esc(t) + '</span>' : '') +
        '<span class="event-text">' + esc(e.text) + '</span></div>';
    }).join('');
  }

  function renderLogs(state) {
    var nodes = state.nodes;
    var sig = nodes.map(function (n) {
      return n.id + ':' + (n.down ? 'D' : n.role) + ':' + n.term + ':' +
        logSignature(n) + ':' + kvText(n.kv) + ':' + (state.partitioned ? n.group : -1);
    }).join(';;');
    if (sig === logsSig) return;
    logsSig = sig;

    // divergence: compare each alive node's log with the most common alive copy
    var counts = {};
    nodes.forEach(function (n) {
      if (!n.down) { var s = logSignature(n); counts[s] = (counts[s] || 0) + 1; }
    });
    var commonSig = null, commonCount = 0;
    Object.keys(counts).forEach(function (s) {
      if (counts[s] > commonCount) { commonCount = counts[s]; commonSig = s; }
    });
    var aliveNodes = nodes.filter(function (n) { return !n.down; });
    var allSame = aliveNodes.length > 0 && commonCount === aliveNodes.length;
    els.consistencyBadge.textContent = !aliveNodes.length
      ? 'Copies: koi node alive nahi'
      : allSame ? '✓ Sab alive copies ek jaisi hain (' + aliveNodes.length + ')'
      : '⚠ Copies alag hain — ' + commonCount + '/' + aliveNodes.length + ' ek jaisi';
    els.consistencyBadge.className = 'consistency-badge ' + (allSame ? 'good' : 'warn');

    els.logGrid.innerHTML = nodes.map(function (n) {
      var log = n.log || [];
      var diverged = !n.down && commonSig !== null && logSignature(n) !== commonSig;
      var entries = '';
      if (!log.length) entries = '<div class="empty">Log khali hai — abhi kuch likha nahi gaya.</div>';
      else {
        var markerPlaced = false;
        log.forEach(function (e) {
          if (!markerPlaced && n.commitIndex > 0 && e.index > n.commitIndex) {
            entries += '<div class="commit-line"><span>commit line · index ' + n.commitIndex +
              ' tak pakka</span></div>';
            markerPlaced = true;
          }
          entries += '<div class="entry ' + (e.committed ? 'committed' : 'pending') + '">' +
            '<span class="entry-idx">#' + esc(e.index) + '</span>' +
            '<span class="entry-kv">' + esc(e.key) + ' = ' + esc(e.value) + '</span>' +
            '<span class="entry-term">term ' + esc(e.term) + '</span>' +
            '<span class="pill ' + (e.committed ? 'committed-pill' : 'pending-pill') + '">' +
            (e.committed ? 'committed' : 'pending') + '</span></div>';
        });
        if (!markerPlaced && n.commitIndex > 0) {
          entries += '<div class="commit-line"><span>commit line · index ' + n.commitIndex +
            ' tak pakka</span></div>';
        }
        if (n.commitIndex === 0) {
          entries = '<div class="commit-line top"><span>commit line · abhi kuch commit nahi (index 0)</span></div>' + entries;
        }
      }
      var kv = kvText(n.kv);
      return '<div class="log-card' + (!n.down && n.role === 'LEADER' ? ' leader' : '') +
        (n.down ? ' down' : '') + (diverged ? ' diverged' : '') + '">' +
        '<h4>' + esc(n.name || ('Node ' + LETTERS[n.id])) +
        ' <span>' + (n.down ? 'band hai' : String(n.role || '').toLowerCase()) +
        ' · term ' + n.term + '</span></h4>' +
        '<div class="log-meta">log ' + (n.logLength != null ? n.logLength : log.length) +
        ' · commitIndex ' + n.commitIndex +
        (n.lastApplied != null ? ' · lastApplied ' + n.lastApplied : '') +
        (state.partitioned ? ' · ' + (n.group === 0 ? 'minority [A,B]' : 'majority [C,D,E]') : '') +
        '</div>' +
        (diverged ? '<div class="diverged-tag">⚠ Ye copy baakiyon se alag hai</div>' : '') +
        '<div class="entries">' + entries + '</div>' +
        '<div class="log-kv">' + (kv ? 'State: <strong>' + esc(kv) + '</strong>' : 'State: khali') + '</div>' +
        '</div>';
    }).join('');
  }

  // ---------------------------------------------------------- manual actions
  function setResult(el, kind, text) {
    el.className = 'result' + (kind ? ' ' + kind : '');
    el.textContent = text;
  }
  function busy(btn, on, label) {
    if (!btn.dataset.label) btn.dataset.label = btn.textContent;
    btn.disabled = on || !currentState || demoActive;
    btn.textContent = on ? (label || 'Bhej raha hun…') : btn.dataset.label;
    if (!on) { delete btn.dataset.label; refreshControlStates(); }
  }

  function doWrite(key, value, via) {
    var body = { key: key, value: value };
    if (via !== 'auto' && via != null && via !== '') body.via = Number(via);
    return apiFetch('/api/write', { method: 'POST', body: body, timeout: 10000 });
  }
  function describeWrite(res, key, value) {
    var b = res.body || {};
    if (res.ok && b.committed) {
      var leaderName = typeof b.leader === 'number' ? nodeLabel(b.leader, currentState)
        : (b.leader || (currentState && currentState.leaderId != null
            ? nodeLabel(currentState.leaderId, currentState) : 'leader'));
      return {
        ok: true,
        text: '✅ Commit ho gaya: ' + key + ' = ' + value +
          (b.copies != null ? ' · ' + b.copies + ' copies par pakka' : '') +
          ' · leader ' + leaderName + (b.message ? ' — ' + b.message : '')
      };
    }
    return { ok: false, text: '⛔ Write reject hua: ' + bodyMessage(res, 'backend ne write accept nahi kiya') };
  }

  els.writeBtn.addEventListener('click', function () {
    var key = els.keyInput.value.trim();
    var value = els.valueInput.value.trim();
    if (!key || !value) {
      setResult(els.writeResult, 'bad', '⛔ Key aur value dono bharo, sir — khali write backend reject kar dega.');
      return;
    }
    busy(els.writeBtn, true, 'Leader ko bhej raha hun…');
    setResult(els.writeResult, '', 'Write bhej raha hun — majority copies ka wait hoga…');
    doWrite(key, value, els.viaSelect.value).then(function (res) {
      busy(els.writeBtn, false);
      var d = describeWrite(res, key, value);
      setResult(els.writeResult, d.ok ? 'ok' : 'bad', d.text);
      fetchState();
    });
  });
  [els.keyInput, els.valueInput].forEach(function (input) {
    input.addEventListener('keydown', function (e) {
      if (e.key === 'Enter' && !els.writeBtn.disabled) els.writeBtn.click();
    });
  });

  function toggleNode(id) {
    if (!currentState || demoActive) return;
    var n = currentState.nodes[id];
    els.stageNote.textContent = nodeLabel(id, currentState) + ' ko ' +
      (n && n.down ? 'chalu' : 'band') + ' kar raha hun…';
    apiFetch('/api/nodes/' + id + '/toggle', { method: 'POST' }).then(function (res) {
      if (res.ok && res.body) {
        els.stageNote.textContent = nodeLabel(id, currentState) +
          (res.body.down ? ' band ho gaya. Baaki system ko khud sambhalna chahiye — dekho.' :
            ' chalu ho gaya. Leader use purana data catch-up karwayega.');
      } else {
        els.stageNote.textContent = '⛔ ' + bodyMessage(res, 'Node toggle nahi hua');
      }
      fetchState();
    });
  }

  els.killLeaderBtn.addEventListener('click', function () {
    busy(els.killLeaderBtn, true, 'Leader band kar raha hun…');
    apiFetch('/api/kill-leader', { method: 'POST' }).then(function (res) {
      busy(els.killLeaderBtn, false);
      if (res.ok) {
        var b = res.body || {};
        setResult(els.chaosResult, 'ok', '💀 ' + (b.message ||
          ((typeof b.node === 'number' ? nodeLabel(b.node, currentState) : 'Leader') +
            ' band ho gaya — heartbeat rukegi, naya election hoga. Stage dekho.')));
      } else setResult(els.chaosResult, 'bad', '⛔ ' + bodyMessage(res, 'Leader band nahi hua'));
      fetchState();
    });
  });

  els.partitionBtn.addEventListener('click', function () {
    var enable = !(currentState && currentState.partitioned);
    busy(els.partitionBtn, true, enable ? 'Network kaat raha hun…' : 'Network jod raha hun…');
    apiFetch('/api/partition', { method: 'POST', body: { enabled: enable } }).then(function (res) {
      busy(els.partitionBtn, false);
      if (res.ok) {
        setResult(els.chaosResult, 'ok', enable
          ? '✂ Network kat gaya: [A, B] minority alag, [C, D, E] majority alag. Minority side ab commit nahi kar payegi.'
          : '🔗 Network jud gaya — copies phir se ek jaisi honi chahiye.');
      } else setResult(els.chaosResult, 'bad', '⛔ ' + bodyMessage(res, 'Partition change nahi hua'));
      fetchState();
    });
  });

  function healCluster() {
    // Heal = network jodo + band nodes chalu karo. Returns a summary string.
    return fetchState().then(function (state) {
      if (!state) throw new Error('Backend se state nahi mila — heal nahi kar sakta.');
      var jobs = [];
      if (state.partitioned) {
        jobs.push(apiFetch('/api/partition', { method: 'POST', body: { enabled: false } }));
      }
      var downIds = state.nodes.filter(function (n) { return n.down; })
        .map(function (n) { return n.id; });
      downIds.forEach(function (id) {
        jobs.push(apiFetch('/api/nodes/' + id + '/toggle', { method: 'POST' }));
      });
      if (!jobs.length) return 'Sab pehle se theek hai — na partition hai, na koi node band.';
      return Promise.all(jobs).then(function (results) {
        var failed = results.filter(function (r) { return !r.ok; });
        return fetchState().then(function () {
          if (failed.length) {
            throw new Error('Heal adhoora raha: ' + bodyMessage(failed[0], 'ek request fail hui'));
          }
          return '🔧 Heal ho gaya: network jud gaya' +
            (downIds.length ? ', ' + downIds.length + ' band node chalu kar diye' : '') +
            '. Leader sab copies ko catch-up karwayega.';
        });
      });
    });
  }
  els.healBtn.addEventListener('click', function () {
    busy(els.healBtn, true, 'Sab theek kar raha hun…');
    healCluster().then(function (msg) {
      busy(els.healBtn, false);
      setResult(els.chaosResult, 'ok', msg);
    }).catch(function (err) {
      busy(els.healBtn, false);
      setResult(els.chaosResult, 'bad', '⛔ ' + err.message);
    });
  });

  els.resetBtn.addEventListener('click', function () {
    busy(els.resetBtn, true, 'Reset kar raha hun…');
    apiFetch('/api/reset', { method: 'POST' }).then(function (res) {
      busy(els.resetBtn, false);
      if (res.ok) {
        lastMessageId = 0;
        setResult(els.writeResult, '', '');
        setResult(els.chaosResult, 'ok', '↺ ' + ((res.body && res.body.message) ||
          'Cluster reset ho gaya — fresh election hoga.'));
        els.stageNote.textContent = '';
        resetDemoPanel('Cluster reset ho gaya hai. Guided demo phir se chalana hai to button dabao, sir.');
      } else {
        setResult(els.chaosResult, 'bad', '⛔ ' + bodyMessage(res, 'Reset nahi hua'));
      }
      fetchState();
    });
  });

  // ------------------------------------------------------------ guided demo
  var demo = { step: -1, phase: 'idle', ctx: {} };

  function waitFor(predicate, timeoutMs, label, onTick) {
    var started = Date.now();
    function attempt() {
      return fetchState().then(function (state) {
        if (state && predicate(state)) return state;
        if (Date.now() - started > timeoutMs) {
          throw new Error('Wait khatam ho gaya (' + Math.round(timeoutMs / 1000) +
            's): ' + label + ' — ye asal mein nahi hua, isliye main aage nahi badh raha. ' +
            'Backend chal raha hai aur cluster theek hai, ye check karke step dobara try karo, ' +
            'ya demo band kar do.');
        }
        if (onTick) onTick(Math.round((Date.now() - started) / 1000));
        return sleep(450).then(attempt);
      });
    }
    return attempt();
  }
  function aliveLeader(state) {
    if (!state || state.leaderId == null) return null;
    var n = state.nodes[state.leaderId];
    return n && !n.down && n.role === 'LEADER' ? n : null;
  }
  function logsAllIdentical(state) {
    var alive = state.nodes.filter(function (n) { return !n.down; });
    if (alive.length < 3) return false;
    var first = logSignature(alive[0]);
    return alive.every(function (n) { return logSignature(n) === first; });
  }
  function demoStatus(text, kind) {
    els.demoStatus.className = 'demo-status' + (kind ? ' ' + kind : '');
    els.demoStatus.textContent = text || '';
  }

  var DEMO_STEPS = [
    {
      title: 'Step 1/8 — Fresh start aur leader election',
      before: 'Pehle cluster ko reset karunga taaki kahani saaf shuru ho. Phir 5 servers mein se ' +
        'ek leader chunna hai. Rule simple hai, sir: candidate ko majority ke vote chahiye — ' +
        '5 mein se kam se kam 3. Isiliye do leader ek saath kabhi nahi ban sakte, kyunki ' +
        'do majority hamesha overlap karti hain. Stage par dekho: violet candidate vote maangega, ' +
        'hare gole jawab honge, phir ek node sunehra (gold) leader ban jayega.',
      actionLabel: 'Reset karke election chalao →',
      run: function () {
        demoStatus('⏳ Cluster reset kar raha hun, phir leader election ka wait…');
        return apiFetch('/api/reset', { method: 'POST' }).then(function (res) {
          if (!res.ok) throw new Error('Reset fail hua: ' + bodyMessage(res, 'backend ne reset accept nahi kiya'));
          lastMessageId = 0;
          setResult(els.writeResult, '', '');
          return waitFor(function (s) {
            return !!aliveLeader(s) && s.nodes.every(function (n) { return !n.down; }) && !s.partitioned;
          }, 20000, 'reset ke baad koi leader elect nahi hua (ya sab nodes alive nahi hue)');
        }).then(function (state) {
          var leader = aliveLeader(state);
          demo.ctx.firstLeaderId = leader.id;
          return 'Ho gaya sir: ' + leader.name + ' leader ban gaya, term ' + leader.term +
            ' mein. Baaki 4 follower hain — wo leader ki heartbeat sunte rehte hain. ' +
            'Jab tak heartbeat aati rahegi, koi naya election nahi hoga.';
        });
      }
    },
    {
      title: 'Step 2/8 — Data likho: balance = 5000',
      before: 'Ab asli data likhte hain: balance = 5000, leader ke through. Leader pehle entry ' +
        'apne log mein likhega, phir AppendEntries messages se followers ko bhejega (sunehre gole). ' +
        'Jaise hi majority — 3/5 copies — par entry pahunch gayi, leader use commit kar dega. ' +
        'Commit matlab pakka: ab ye data kisi ek server ke marne se nahi khoyega.',
      actionLabel: 'balance = 5000 likho →',
      run: function () {
        demoStatus('⏳ Leader ko write bhej raha hun, majority commit ka wait…');
        els.keyInput.value = 'balance';
        els.valueInput.value = '5000';
        els.viaSelect.value = 'auto';
        return doWrite('balance', '5000', 'auto').then(function (res) {
          var d = describeWrite(res, 'balance', '5000');
          setResult(els.writeResult, d.ok ? 'ok' : 'bad', d.text);
          if (!d.ok) throw new Error('Write commit nahi hua. Backend ka asal jawab: ' + d.text);
          demo.ctx.writeResult = d.text;
          return waitFor(function (s) {
            return s.nodes.filter(function (n) {
              return !n.down && n.kv && String(n.kv.balance) === '5000';
            }).length >= 3;
          }, 15000, 'balance = 5000 majority nodes ke state mein nahi dikha');
        }).then(function () {
          return demo.ctx.writeResult + ' Neeche log section mein dekho — entry committed ' +
            'dikh rahi hogi, commit line ke upar. Yahi pakka save hai.';
        });
      }
    },
    {
      title: 'Step 3/8 — Sab copies ek jaisi hain?',
      before: 'Ab check karte hain ki har alive server ki copy (log) bilkul ek jaisi hai ya nahi. ' +
        'Yahi distributed system ka asal vaada hai: aap jis server se bhi poochho, jawab ek hi mile. ' +
        'Main backend ki asli state se har node ka log compare karunga — koi andaza nahi.',
      actionLabel: 'Copies compare karo →',
      run: function () {
        demoStatus('⏳ Har node ka log backend se compare kar raha hun…');
        return waitFor(function (s) {
          return logsAllIdentical(s) && s.nodes.every(function (n) {
            return n.down || (n.kv && String(n.kv.balance) === '5000');
          });
        }, 15000, 'sab alive nodes ki copies ek jaisi nahi hui (ya balance sab par nahi pahuncha)')
          .then(function (state) {
            var alive = state.nodes.filter(function (n) { return !n.down; });
            document.getElementById('logsSection').classList.add('highlight');
            setTimeout(function () {
              document.getElementById('logsSection').classList.remove('highlight');
            }, 2600);
            return '✓ ' + alive.length + ' alive servers, sab ki copy ek jaisi — balance = 5000 ' +
              'har jagah. Neeche log cards mein khud dekh lo, sir. Ab maza aayega: leader ko maarte hain.';
          });
      }
    },
    {
      title: 'Step 4/8 — Leader band karo, data bachega?',
      before: 'Ab leader ko band kar dunga — jaise server crash ho gaya ho. Followers ko heartbeat ' +
        'milna band ho jayegi, thodi der mein ek follower candidate banega, vote maangega, aur ' +
        'majority se naya leader ban jayega. Sawal ye hai: balance = 5000 bachega? Bachna chahiye, ' +
        'kyunki data ek server par nahi, majority par tha.',
      actionLabel: 'Leader band karo →',
      run: function () {
        return fetchState().then(function (state) {
          var leader = aliveLeader(state);
          if (!leader) throw new Error('Abhi koi leader hi nahi hai — pehle election poora hone do, phir ye step try karo.');
          if (demo.ctx.killedLeaderId == null) demo.ctx.killedLeaderId = leader.id;
          demoStatus('⏳ ' + nodeLabel(demo.ctx.killedLeaderId, state) +
            ' (leader) band kar raha hun, naye election ka wait…');
          if (leader.id !== demo.ctx.killedLeaderId) return null; // retry: already replaced
          return apiFetch('/api/kill-leader', { method: 'POST' }).then(function (res) {
            if (!res.ok) throw new Error('Leader band nahi hua: ' + bodyMessage(res, 'backend ne mana kiya'));
            return null;
          });
        }).then(function () {
          return waitFor(function (s) {
            var l = aliveLeader(s);
            return l && l.id !== demo.ctx.killedLeaderId &&
              l.kv && String(l.kv.balance) === '5000';
          }, 25000, 'purane leader ke band hone ke baad naya leader nahi bana (ya naye leader ke paas balance = 5000 nahi hai)');
        }).then(function (state) {
          var leader = aliveLeader(state);
          return 'Dekha sir? ' + nodeLabel(demo.ctx.killedLeaderId, state) +
            ' band hai, phir bhi ' + leader.name + ' naya leader ban gaya (term ' + leader.term +
            ') aur balance = 5000 uske paas surakshit hai. Ek server mara, system nahi mara — ' +
            'yahi fault tolerance hai.';
        });
      }
    },
    {
      title: 'Step 5/8 — Network kaato: [A, B] | [C, D, E]',
      before: 'Pehle band node ko chalu karke sabko theek karunga, phir network beech se kaat dunga: ' +
        'ek taraf sirf A, B (minority, 2 servers), dusri taraf C, D, E (majority, 3 servers). ' +
        'Dono taraf ek dusre se baat nahi kar payengi. Majority wali taraf leader elect kar sakti hai; ' +
        'minority wali taraf 3 vote kabhi pure nahi honge — isiliye wo kuch commit nahi kar payegi. ' +
        'Stage par nodes do groups mein alag ho jayenge.',
      actionLabel: 'Network kaato (2 | 3) →',
      run: function () {
        demoStatus('⏳ Pehle sab nodes chalu, phir partition, phir majority leader ka wait…');
        return fetchState().then(function (state) {
          if (state && state.partitioned) return null; // retry
          var down = state ? state.nodes.filter(function (n) { return n.down; }) : [];
          var chain = Promise.resolve();
          down.forEach(function (n) {
            chain = chain.then(function () {
              return apiFetch('/api/nodes/' + n.id + '/toggle', { method: 'POST' });
            });
          });
          return chain.then(function () {
            return apiFetch('/api/partition', { method: 'POST', body: { enabled: true } });
          }).then(function (res) {
            if (!res.ok) throw new Error('Partition nahi hua: ' + bodyMessage(res, 'backend ne mana kiya'));
          });
        }).then(function () {
          return waitFor(function (s) {
            return s.partitioned && s.nodes.some(function (n) {
              return !n.down && n.group === 1 && n.role === 'LEADER';
            });
          }, 25000, 'partition ke baad majority side [C,D,E] mein leader elect nahi hua');
        }).then(function (state) {
          var majLeader = state.nodes.filter(function (n) {
            return !n.down && n.group === 1 && n.role === 'LEADER';
          })[0];
          demo.ctx.majorityLeaderId = majLeader.id;
          return 'Network kat gaya, sir. Majority side [C, D, E] ne ' + majLeader.name +
            ' ko leader bana liya (term ' + majLeader.term + '). Minority side [A, B] akeli pad gayi — ' +
            'unke paas sirf 2 vote hain, majority ke 3 kabhi pure nahi honge.';
        });
      }
    },
    {
      title: 'Step 6/8 — Minority side se likhne ki koshish',
      before: 'Ab wohi test jo is poore system ki jaan hai: minority side [A, B] ke node se ' +
        'balance = 9999 likhne ki koshish karunga. Agar ye commit ho gaya, to do alag sach ban jayenge ' +
        'aur data galat ho jayega. Sahi system ise reject karega — kyunki wahan majority copies ' +
        'banana mumkin hi nahi. Backend ka asli jawab neeche dikhega.',
      actionLabel: 'Minority se balance = 9999 likho →',
      run: function () {
        return fetchState().then(function (state) {
          if (!state || !state.partitioned) {
            throw new Error('Partition ab active nahi hai — pichla step dobara chalana padega. Demo band karke phir shuru karo, sir.');
          }
          var minority = state.nodes.filter(function (n) { return n.group === 0 && !n.down; });
          var viaNode = minority.filter(function (n) { return n.role === 'LEADER'; })[0] || minority[0];
          if (!viaNode) throw new Error('Minority side par koi alive node nahi mila.');
          demo.ctx.minorityViaId = viaNode.id;
          demoStatus('⏳ ' + viaNode.name + ' (minority) ke through balance = 9999 bhej raha hun…');
          els.keyInput.value = 'balance';
          els.valueInput.value = '9999';
          els.viaSelect.value = String(viaNode.id);
          return doWrite('balance', '9999', viaNode.id);
        }).then(function (res) {
          var d = describeWrite(res, 'balance', '9999');
          setResult(els.writeResult, d.ok ? 'ok' : 'bad', d.text);
          if (d.ok) {
            throw new Error('Ye nahi hona chahiye tha: minority write commit ho gaya. ' +
              'Backend ka jawab: ' + d.text + ' — ye ek asli problem hai, main ise chhupa nahi raha.');
          }
          return fetchState().then(function () {
            return 'Bilkul sahi hua, sir — write reject ho gaya. Backend ka asli jawab: "' +
              bodyMessage(res, 'reject') + '" Minority ke paas majority nahi, isliye system ne ' +
              'galat data save karne ke bajaye write rok diya. Safety pehle, availability baad mein.';
          });
        });
      }
    },
    {
      title: 'Step 7/8 — Majority side se likho: balance = 7000',
      before: 'Ab majority side [C, D, E] ke leader se balance = 7000 likhunga. Wahan 3 servers hain, ' +
        'majority copies ban sakti hain, isliye ye write commit hona chahiye — network kata hone ke ' +
        'bawjud. Yahi Quorum ka matlab hai: majority hai to kaam chalega.',
      actionLabel: 'Majority se balance = 7000 likho →',
      run: function () {
        return waitFor(function (s) {
          return s.partitioned && s.nodes.some(function (n) {
            return !n.down && n.group === 1 && n.role === 'LEADER';
          });
        }, 20000, 'majority side mein leader nahi mila, write bhej hi nahi sakta')
          .then(function (state) {
            var leader = state.nodes.filter(function (n) {
              return !n.down && n.group === 1 && n.role === 'LEADER';
            })[0];
            demo.ctx.majorityLeaderId = leader.id;
            demoStatus('⏳ ' + leader.name + ' (majority leader) ke through balance = 7000 bhej raha hun…');
            els.keyInput.value = 'balance';
            els.valueInput.value = '7000';
            els.viaSelect.value = String(leader.id);
            return doWrite('balance', '7000', leader.id);
          }).then(function (res) {
            var d = describeWrite(res, 'balance', '7000');
            setResult(els.writeResult, d.ok ? 'ok' : 'bad', d.text);
            if (!d.ok) {
              throw new Error('Majority write bhi commit nahi hua — ye expected nahi tha. ' +
                'Backend ka asal jawab: ' + d.text);
            }
            return waitFor(function (s) {
              return s.nodes.filter(function (n) {
                return !n.down && n.group === 1 && n.kv && String(n.kv.balance) === '7000';
              }).length >= 2;
            }, 15000, 'balance = 7000 majority nodes par nahi dikha');
          }).then(function () {
            return 'Commit ho gaya, sir: balance = 7000 majority side par pakka save hai. ' +
              'Dhyan do — minority side [A, B] ke paas abhi bhi purana balance hai. Unki copy ' +
              'purani (stale) hai, lekin galat nahi, kyunki 9999 wala write kabhi commit hi nahi hua.';
          });
      }
    },
    {
      title: 'Step 8/8 — Heal: network jodo, sab ek jaisi copy',
      before: 'Aakhri step: network jod dunga aur band nodes chalu kar dunga. Leader minority side ko ' +
        'wo saari entries bhejega jo unke paas nahi hain (catch-up), aur agar wahan koi pending ' +
        'galat entry padi hai to wo overwrite ho jayegi. End mein paanchon copies phir ek jaisi ' +
        'honi chahiye — balance = 7000 har jagah.',
      actionLabel: 'Heal karo aur convergence dekho →',
      run: function () {
        demoStatus('⏳ Heal kar raha hun, phir sab copies ke ek jaisi hone ka wait…');
        return healCluster().then(function () {
          return waitFor(function (s) {
            return !s.partitioned &&
              s.nodes.every(function (n) { return !n.down; }) &&
              logsAllIdentical(s) &&
              s.nodes.every(function (n) { return n.kv && String(n.kv.balance) === '7000'; });
          }, 30000, 'heal ke baad sab 5 copies ek jaisi nahi hui (ya balance = 7000 sab par nahi pahuncha)');
        }).then(function (state) {
          var leader = aliveLeader(state);
          return '🎉 Kahani poori, sir. Network jud gaya, paanchon servers alive hain, sab ki copy ' +
            'ek jaisi hai aur balance = 7000 har jagah hai' +
            (leader ? ' (leader: ' + leader.name + ', term ' + leader.term + ')' : '') +
            '. Leader mara — data bacha. Network kata — galat data nahi bana. ' +
            'Yahi Raft consensus hai, aur yahi Quorum hai. Ab chaos controls aapke haath mein hain — ' +
            'jo chaaho todo, system sambhalega.';
        });
      }
    }
  ];

  function renderDemoProgress() {
    els.demoProgress.innerHTML = DEMO_STEPS.map(function (_, i) {
      var cls = 'demo-dot';
      if (demo.phase !== 'idle' && i < demo.step) cls += ' done';
      else if (demo.phase !== 'idle' && i === demo.step) cls += ' current';
      if (demo.phase === 'finished') cls = 'demo-dot done';
      return '<span class="' + cls + '"></span>';
    }).join('');
  }
  function showDemoStep() {
    var step = DEMO_STEPS[demo.step];
    demo.phase = 'ready';
    els.demoHeading.textContent = step.title;
    els.demoBody.textContent = step.before;
    demoStatus('Taiyaar ho to button dabao, sir. Step asal backend par hoga.', '');
    els.demoStartBtn.hidden = true;
    els.demoRetryBtn.hidden = true;
    els.demoActionBtn.hidden = false;
    els.demoActionBtn.disabled = false;
    els.demoActionBtn.textContent = step.actionLabel;
    els.demoExitBtn.hidden = false;
    renderDemoProgress();
  }
  function resetDemoPanel(note) {
    demoActive = false;
    demo = { step: -1, phase: 'idle', ctx: {} };
    els.demoHeading.textContent = 'Poori kahani, step by step — live backend par';
    els.demoBody.textContent = note ||
      'Har step asli cluster par hoga: leader election, data write, leader ki maut, network ' +
      'partition, minority ka rejection, aur phir heal. Har step se pehle plain language mein ' +
      'samjhaunga, step ke baad bataunga asal mein kya hua. Aap bas Next dabate jao.';
    demoStatus('', '');
    els.demoStartBtn.hidden = false;
    els.demoActionBtn.hidden = true;
    els.demoRetryBtn.hidden = true;
    els.demoExitBtn.hidden = true;
    renderDemoProgress();
    refreshControlStates();
  }
  function runDemoStep() {
    var step = DEMO_STEPS[demo.step];
    if (!step || demo.phase === 'running') return;
    demo.phase = 'running';
    els.demoActionBtn.disabled = true;
    els.demoActionBtn.textContent = '⏳ Step chal raha hai…';
    els.demoRetryBtn.hidden = true;
    demoStatus('⏳ Step chal raha hai — asli backend par, stage dekho…', 'running');
    step.run().then(function (afterText) {
      demo.phase = 'done';
      els.demoBody.textContent = afterText;
      var last = demo.step === DEMO_STEPS.length - 1;
      demoStatus(last ? 'Demo poora ho gaya ✓' : 'Step poora ✓ — samajh aa gaya to Next dabao.', 'ok');
      els.demoActionBtn.disabled = false;
      els.demoActionBtn.textContent = last ? 'Demo khatam karo ✓' : 'Next step →';
      renderDemoProgress();
      fetchState();
    }).catch(function (err) {
      demo.phase = 'error';
      demoStatus('⚠ ' + err.message, 'bad');
      els.demoActionBtn.hidden = true;
      els.demoRetryBtn.hidden = false;
      els.demoRetryBtn.disabled = false;
      fetchState();
    });
  }

  els.demoStartBtn.addEventListener('click', function () {
    if (!currentState) {
      demoStatus('Backend offline hai, sir — pehle backend chalao, phir demo chalega. Fake demo nahi dikhaunga.', 'bad');
      return;
    }
    demoActive = true;
    demo = { step: 0, phase: 'ready', ctx: {} };
    setResult(els.chaosResult, '', '');
    els.stageNote.textContent = 'Guided demo chal raha hai — manual controls band hain taaki kahani na bigde.';
    refreshControlStates();
    showDemoStep();
    els.demoPanel.scrollIntoView({ behavior: REDUCED_MOTION ? 'auto' : 'smooth', block: 'start' });
  });
  els.demoActionBtn.addEventListener('click', function () {
    if (demo.phase === 'ready') runDemoStep();
    else if (demo.phase === 'done') {
      if (demo.step >= DEMO_STEPS.length - 1) {
        demo.phase = 'finished';
        renderDemoProgress();
        resetDemoPanel('🎉 Guided demo poora ho gaya, sir. Phir se dekhna hai to button dabao — ' +
          'ya ab khud chaos controls se cluster todo aur dekho system kaise sambhalta hai.');
        els.stageNote.textContent = '';
      } else {
        demo.step += 1;
        showDemoStep();
      }
    }
  });
  els.demoRetryBtn.addEventListener('click', function () {
    els.demoActionBtn.hidden = false;
    runDemoStep();
  });
  els.demoExitBtn.addEventListener('click', function () {
    resetDemoPanel('Demo beech mein band kar diya, sir. Cluster jis haal mein hai waisa hi chhod diya hai — ' +
      '"Sab theek karo (heal)" se sab normal kar sakte ho, ya demo phir se shuru kar sakte ho.');
    els.stageNote.textContent = '';
    fetchState();
  });

  // -------------------------------------------------------------------- boot
  renderUnknown();
  connMode = 'connecting';
  updateConn();
  renderDemoProgress();
  connectStream();
  fetchState();
  // Poll cadence: fast (2.5s) while SSE is unhealthy, slow safety poll (5s)
  // while the stream is delivering state.
  setInterval(function () {
    var interval = sseHealthy ? 5000 : 2500;
    if (Date.now() - lastPollAt >= interval) fetchState();
    if (currentState && pollFailing && !sseHealthy &&
        Date.now() - lastSuccessAt > 7000) enterOffline();
    else updateConn();
  }, 500);
})();
