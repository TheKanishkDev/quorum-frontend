// Quorum frontend — vanilla JS, no deps, no CDNs.
// Talks to the cluster service ONLY via its REST API + SSE stream.
// API base URL comes from config.js (window.__QUORUM_API_URL__, baked from
// VITE_API_URL at build time). Nothing here invents cluster data: when the
// service is unreachable the UI shows an honest offline/unknown state.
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
    replicationCanvas: $('replicationCanvas'),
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
  els.apiLine.textContent = 'API endpoint: ' + API;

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
  var staging = null;      // active replication staging mask/sequence, or null
  var election = null;     // active leader-election staging mask/sequence, or null
  var electionQueue = [];  // parsed real election outcomes waiting to be staged
  var lastElectionEventId = null; // election events at/below this are history
  var prevLeaderId = null;        // leader in the previous state snapshot
  var lastFailedElectionStagedAt = 0;
  var electionWaiters = [];       // resolvers waiting for the sequence to end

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
          '<span class="node-group" hidden></span>' +
          '<span class="node-save" hidden></span>';
        btn.title = 'Node ' + LETTERS[id] + ' — click to stop or start this node';
        btn.setAttribute('aria-label', 'Node ' + LETTERS[id] + ', state unknown. Activate to toggle this node.');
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
          save: btn.querySelector('.node-save'),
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
  // Always resolves. Non-2xx bodies are parsed too — the service explains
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
    if (res && res.networkError) return 'Request could not reach the cluster service (' + API + '). Verify the service is running.';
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
          bits.push(res.body.persistent ? 'persistent storage (disk)' : 'in-memory storage only');
        }
        if (bits.length) els.apiLine.textContent = 'API endpoint: ' + API + ' · ' + bits.join(' · ');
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
      connecting: 'Connecting to cluster service… (' + API + ')',
      stream: 'Live · SSE stream · ' + API,
      polling: 'Connected · polling fallback (stream reconnecting) · ' + API,
      reconnecting: 'Connection lost — reconnecting… (' + API + ')',
      offline: 'Cluster service unreachable · ' + API
    }[mode];
    if (els.connText.textContent !== text) els.connText.textContent = text;
    els.eventsLiveTag.textContent = mode === 'stream' ? 'live · stream'
      : mode === 'polling' ? 'live · polling' : mode;
    els.eventsLiveTag.className = 'live-tag ' + mode;
    var offline = mode === 'offline';
    els.offlineBanner.hidden = !offline;
    if (offline) {
      els.offlineText.textContent =
        'The API at ' + API + ' is not responding. Start the cluster service (or verify the ' +
        'deployed API URL) — this page reconnects automatically once the service is reachable; ' +
        'no refresh is needed. No placeholder data is shown in the meantime.';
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
    var usable = !!currentState && connMode !== 'offline' && !demoActive && !staging && !election;
    [els.writeBtn, els.keyInput, els.valueInput, els.viaSelect,
     els.killLeaderBtn, els.partitionBtn, els.healBtn, els.resetBtn].forEach(function (el) {
      el.disabled = !usable;
    });
    nodeEls.forEach(function (n) { n.btn.disabled = !usable; });
    if (usable && currentState) {
      els.killLeaderBtn.disabled = currentState.leaderId == null;
    }
    els.demoStartBtn.disabled = !currentState || demoActive || !!staging || !!election;
    els.demoExitBtn.disabled = !!staging || !!election;
    document.body.classList.toggle('demo-active', demoActive);
  }

  // ----------------------------------------------------------------- render
  function applyState(state, source) {
    currentState = state;
    lastSuccessAt = Date.now();
    if (source === 'stream') sseHealthy = true;
    fetchHealthOnce();
    observeElections(state);
    render(state);
    updateConn();
  }

  function renderUnknown() {
    els.leaderBadge.textContent = 'Leader: — (service unreachable)';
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
      n.save.hidden = true;
      n.btn.title = 'Cluster service unreachable — node state unknown';
      n.btn.setAttribute('aria-label', 'Node ' + LETTERS[i] + ', state unknown because the cluster service is unreachable');
      n.sig = 'unknown';
    });
    drawWires();
    els.events.innerHTML = '<div class="event muted-event">Cluster service unreachable — no events to display. Events are shown only from live cluster state.</div>';
    eventsSig = 'offline';
    els.logGrid.innerHTML = LETTERS.map(function (L) {
      return '<div class="log-card unknown"><h4>Node ' + L + ' <span>unknown</span></h4>' +
        '<div class="empty">Service unreachable — this node\'s log is unknown.</div></div>';
    }).join('');
    logsSig = 'offline';
    els.consistencyBadge.textContent = 'Log consistency: —';
    els.consistencyBadge.className = 'consistency-badge';
    setViaLabels(null);
  }

  function setViaLabels(state) {
    var labels = ['Auto — current leader'];
    for (var i = 0; i < 5; i++) {
      var n = state && state.nodes[i];
      var label = 'Node ' + LETTERS[i];
      if (n) {
        if (n.down) label += ' — down';
        else if (n.role === 'LEADER') label += ' — leader';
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

    if (election && election.phase !== 'done') {
      els.leaderBadge.textContent = election.candidateId != null
        ? 'Election in progress · term ' + election.term + ' · votes ' +
          election.count + '/' + election.total
        : 'Leader down — election pending…';
      els.leaderBadge.className = 'leader-badge none election-live';
    } else {
      els.leaderBadge.textContent = leader
        ? 'Leader: ' + leader.name + ' · term ' + leader.term
        : 'Leader: election in progress…';
      els.leaderBadge.className = 'leader-badge' + (leader ? '' : ' none');
    }
    els.aliveChip.textContent = 'Alive: ' + alive + '/5';
    els.aliveChip.className = 'chip' + (alive >= 3 ? ' good' : ' bad');
    els.majorityChip.textContent = 'Majority: ' + (state.majority || 3) + '/5' +
      (alive >= (state.majority || 3) ? ' ✓ reachable' : ' ✗ unreachable');
    els.majorityChip.className = 'chip' + (alive >= (state.majority || 3) ? ' good' : ' bad');
    if (typeof state.persistent === 'boolean') {
      els.storageChip.hidden = false;
      els.storageChip.textContent = state.persistent ? 'Persistent (disk)' : 'In-memory only';
    } else els.storageChip.hidden = true;

    els.stage.classList.toggle('partitioned', !!state.partitioned);
    els.partitionBanner.classList.toggle('show', !!state.partitioned);
    var wantPos = state.partitioned ? POS_PART : POS_HOME;
    if (wantPos !== targetPos) { targetPos = wantPos; animatePositions(); }

    nodes.forEach(function (n, i) {
      var el = nodeEls[i];
      if (!el) return;
      var role = n.down ? 'DOWN' : (n.role || 'FOLLOWER');
      var view = stagedView(n);
      var logLen = view ? view.logLength
        : (n.logLength != null ? n.logLength : (n.log || []).length);
      var commitIdx = view ? view.commitIndex : n.commitIndex;
      var sig = [n.name, role, n.term, logLen, commitIdx,
        kvText(view ? view.kv : n.kv), state.partitioned ? n.group : -1,
        stagingSig(), electionSig()].join('|');
      if (sig === el.sig) return;
      el.sig = sig;
      var saveStatus = staging ? staging.status[n.id] : null;
      var eView = electionNodeView(n);
      var shownRole = eView ? eView.role : role;
      el.btn.className = 'node' + (n.down ? ' down'
        : shownRole === 'LEADER' ? ' leader'
        : shownRole === 'CANDIDATE' ? ' candidate' : ' follower') +
        (saveStatus === 'saving' || saveStatus === 'forwarding' ||
         saveStatus === 'appending' || saveStatus === 'pending' ||
         saveStatus === 'connecting' ? ' saving'
        : saveStatus === 'saved' ? ' just-saved'
        : saveStatus === 'committed' ? ' committed-flip'
        : eView && eView.cls ? ' ' + eView.cls : '');
      el.crown.textContent = '';
      el.name.textContent = n.name || ('Node ' + LETTERS[i]);
      el.role.textContent = n.down ? 'down' : shownRole.toLowerCase();
      el.meta.textContent = 'term ' + (eView && eView.term != null ? eView.term : n.term) +
        ' · log ' + logLen + ' · commit ' + commitIdx;
      if (saveStatus) {
        el.save.hidden = false;
        el.save.className = 'node-save ' + saveStatus;
        el.save.textContent = {
          forwarding: 'forwarding…', pending: 'pending…',
          appending: 'saving…', connecting: 'connecting…',
          saving: 'saving…', saved: 'copy saved ✓',
          committed: 'committed ✓'
        }[saveStatus] || '';
      } else if (eView && eView.badge) {
        el.save.hidden = false;
        el.save.className = 'node-save election-badge ' + (eView.badgeCls || '');
        el.save.textContent = eView.badge;
      } else el.save.hidden = true;
      var kv = kvText(view ? view.kv : n.kv);
      el.kv.textContent = kv;
      el.kv.title = kv;
      if (state.partitioned) {
        el.group.hidden = false;
        el.group.textContent = n.group === 0 ? 'minority [A,B]' : 'majority [C,D,E]';
        el.group.className = 'node-group ' + (n.group === 0 ? 'minority' : 'majority');
      } else el.group.hidden = true;
      el.btn.title = (n.name || 'Node ' + LETTERS[i]) + ' — click to ' +
        (n.down ? 'start' : 'stop') + ' this node';
      el.btn.setAttribute('aria-label',
        (n.name || 'Node ' + LETTERS[i]) + ', ' + (n.down ? 'down' : shownRole.toLowerCase()) +
        ', term ' + n.term + '. Activate to ' + (n.down ? 'start' : 'stop') + ' this node.');
    });
    drawWires();
    setViaLabels(state);
    els.partitionBtn.textContent = state.partitioned
      ? '✂ Heal Partition' : '✂ Partition Network (2 | 3)';

    // packets for new messages only; never replay the backlog on first load
    var messages = state.messages || [];
    var maxId = messages.reduce(function (m, x) { return Math.max(m, x.id || 0); }, 0);
    if (!seenFirstState) { seenFirstState = true; lastMessageId = maxId; }
    else {
      if (maxId < lastMessageId) lastMessageId = 0; // cluster reset: ids restarted
      messages.slice().sort(function (x, y) { return x.id - y.id; }).forEach(function (m) {
        if (m.id > lastMessageId) {
          lastMessageId = m.id;
          if (!staging && !election) spawnPacket(m.from, m.to, m.type);
        }
      });
    }

    renderEvents(state);
    renderLogs(state);
  }

  function renderEvents(state) {
    var events = (state.events || []).filter(function (e) {
      // Hold write/election events back until the staged sequence completes,
      // so the timeline does not reveal the outcome before it is shown.
      if (staging && (e.id || 0) > staging.preEventMaxId) return false;
      if (election && (e.id || 0) > election.preEventMaxId) return false;
      return true;
    }).slice(0, 50);
    var sig = events.length + ':' + (events[0] ? events[0].id : 0) + ':' +
      (events.length ? events[events.length - 1].id : 0) + ':' + stagingSig() +
      ':' + electionSig();
    if (sig === eventsSig) return;
    eventsSig = sig;
    if (!events.length) {
      els.events.innerHTML = '<div class="event muted-event">No events yet.</div>';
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
    }).join(';;') + '##' + stagingSig() + '##' + electionSig();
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
    if (staging) {
      els.consistencyBadge.textContent = staging.committed
        ? '✓ Committed — majority reached (' + staging.majority + '/' + staging.total +
          '), ' + staging.savedCount + '/' + staging.total + ' copies saved'
        : 'Replication in progress — ' + staging.savedCount + '/' + staging.total +
          ' copies saved, majority is ' + staging.majority + '/' + staging.total;
      els.consistencyBadge.className = 'consistency-badge ' +
        (staging.committed ? 'good' : 'warn');
    } else {
      els.consistencyBadge.textContent = !aliveNodes.length
        ? 'Log consistency: no nodes alive'
        : allSame ? '✓ All alive replicas consistent (' + aliveNodes.length + ')'
        : '⚠ Replicas diverged — ' + commonCount + '/' + aliveNodes.length + ' consistent';
      els.consistencyBadge.className = 'consistency-badge ' + (allSame ? 'good' : 'warn');
    }

    els.logGrid.innerHTML = nodes.map(function (n) {
      var view = stagedView(n);
      var log = view ? view.log : (n.log || []);
      var commitIndex = view ? view.commitIndex : n.commitIndex;
      var diverged = !staging && !n.down && commonSig !== null &&
        logSignature(n) !== commonSig;
      var entries = '';
      if (!log.length) entries = '<div class="empty">Log is empty — no entries written yet.</div>';
      else {
        var markerPlaced = false;
        log.forEach(function (e) {
          if (!markerPlaced && commitIndex > 0 && e.index > commitIndex) {
            entries += '<div class="commit-line"><span>commit index ' + commitIndex + '</span></div>';
            markerPlaced = true;
          }
          entries += '<div class="entry ' + (e.committed ? 'committed' : 'pending') + '">' +
            '<span class="entry-idx">#' + esc(e.index) + '</span>' +
            '<span class="entry-kv">' + esc(e.key) + ' = ' + esc(e.value) + '</span>' +
            '<span class="entry-term">term ' + esc(e.term) + '</span>' +
            '<span class="pill ' + (e.committed ? 'committed-pill' : 'pending-pill') + '">' +
            (e.committed ? 'committed' : 'pending') + '</span></div>';
        });
        if (!markerPlaced && commitIndex > 0) {
          entries += '<div class="commit-line"><span>commit index ' + commitIndex + '</span></div>';
        }
        if (commitIndex === 0) {
          entries = '<div class="commit-line top"><span>commit index 0 · nothing committed yet</span></div>' + entries;
        }
      }
      var kv = kvText(view ? view.kv : n.kv);
      var eView = electionNodeView(n);
      var shownRole = eView ? eView.role : n.role;
      return '<div class="log-card' + (!n.down && shownRole === 'LEADER' ? ' leader' : '') +
        (n.down ? ' down' : '') + (diverged ? ' diverged' : '') + '">' +
        '<h4>' + esc(n.name || ('Node ' + LETTERS[n.id])) +
        ' <span>' + (n.down ? 'down' : String(shownRole || '').toLowerCase()) +
        ' · term ' + n.term + '</span></h4>' +
        '<div class="log-meta">log ' +
        (view ? view.logLength : (n.logLength != null ? n.logLength : log.length)) +
        ' · commitIndex ' + commitIndex +
        ((view ? view.lastApplied : n.lastApplied) != null
          ? ' · lastApplied ' + (view ? view.lastApplied : n.lastApplied) : '') +
        (state.partitioned ? ' · ' + (n.group === 0 ? 'minority [A,B]' : 'majority [C,D,E]') : '') +
        '</div>' +
        (diverged ? '<div class="diverged-tag">⚠ This replica has diverged from the majority</div>' : '') +
        '<div class="entries">' + entries + '</div>' +
        '<div class="log-kv">' + (kv ? 'State: <strong>' + esc(kv) + '</strong>' : 'State: empty') + '</div>' +
        '</div>';
    }).join('');
  }


  // ------------------------------------------------- replication staging
  // A committed write is staged visually so replication can be followed
  // node by node: AppendEntries packet -> follower saves its copy ->
  // acknowledgement returns -> at majority (3/5) the entry flips to
  // committed -> remaining replicas complete. The sequence is driven by
  // the real write response (leader, copies) and the post-write state
  // (which nodes actually hold the entry); it never invents a success or
  // a failure. A provisional mask is installed before the request is sent
  // so an SSE state push cannot flash the finished state early. Rendering
  // consults stagedView() to hold each node's entry/kv/commitIndex back
  // until that node's moment in the sequence.
  var fx = { raf: 0, legs: [], rings: [], flashes: [], links: [], w: 0, h: 0 };
  var FX_COLORS = {
    append: ['246,194,107', '#fff3df'],
    ack: ['47,191,143', '#d9fff1'],
    forward: ['155,123,255', '#ece4ff'],
    vote: ['155,123,255', '#ece4ff'],
    grant: ['47,191,143', '#d9fff1'],
    deny: ['240,82,106', '#ffe0e6']
  };
  function fxResize() {
    var rect = els.stage.getBoundingClientRect();
    fx.w = rect.width; fx.h = rect.height;
    var dpr = Math.min(2, window.devicePixelRatio || 1);
    var c = els.replicationCanvas;
    var w = Math.round(fx.w * dpr), h = Math.round(fx.h * dpr);
    if (c.width !== w || c.height !== h) { c.width = w; c.height = h; }
    c.getContext('2d').setTransform(dpr, 0, 0, dpr, 0, 0);
  }
  window.addEventListener('resize', function () { if (fx.raf) fxResize(); });
  function fxCenter(id) {
    return [displayedPos[id][0] / 100 * fx.w, displayedPos[id][1] / 100 * fx.h];
  }
  function fxCurve(a, b) {
    var p0 = fxCenter(a), p2 = fxCenter(b);
    var mx = (p0[0] + p2[0]) / 2, my = (p0[1] + p2[1]) / 2;
    var dx = mx - fx.w / 2, dy = my - fx.h / 2;
    var dl = Math.hypot(dx, dy) || 1;
    var dist = Math.hypot(p2[0] - p0[0], p2[1] - p0[1]);
    var bow = Math.min(66, dist * 0.24);
    return [p0, [mx + dx / dl * bow, my + dy / dl * bow], p2];
  }
  function fxPoint(c, t) {
    var u = 1 - t;
    return [u * u * c[0][0] + 2 * u * t * c[1][0] + t * t * c[2][0],
            u * u * c[0][1] + 2 * u * t * c[1][1] + t * t * c[2][1]];
  }
  function fxEaseInOut(t) { return t < 0.5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2; }
  function fxEaseOut(t) { return 1 - Math.pow(1 - t, 3); }
  function fxPath(ctx, curve, t0, t1) {
    ctx.beginPath();
    var steps = 26;
    for (var i = 0; i <= steps; i++) {
      var p = fxPoint(curve, t0 + (t1 - t0) * i / steps);
      if (i === 0) ctx.moveTo(p[0], p[1]); else ctx.lineTo(p[0], p[1]);
    }
  }
  function fxFinishLeg(leg) {
    if (leg.done) return;
    leg.done = true;
    var i = fx.legs.indexOf(leg);
    if (i >= 0) fx.legs.splice(i, 1);
    leg.resolve();
  }
  function fxLeg(from, to, dur, kind) {
    return new Promise(function (resolve) {
      var leg = { from: from, to: to, start: performance.now(), dur: dur,
                  kind: kind || 'append', done: false, resolve: resolve };
      fx.legs.push(leg);
      fxStart();
      // Resolve on the clock, not on RAF, so pacing holds even if frames
      // are throttled; the landing ring covers the final visual beat.
      setTimeout(function () { fxFinishLeg(leg); }, dur + 30);
    });
  }
  // A connection that visibly establishes between two nodes: the link
  // draws itself slowly from source to target, then stays lit (pulsing
  // glow) while the packet, save and acknowledgement complete over it.
  function fxEstablishLink(from, to, dur, kind) {
    return new Promise(function (resolve) {
      var leg = { from: from, to: to, start: performance.now(), dur: dur,
                  kind: kind || 'append', mode: 'link', done: false,
                  resolve: function () {
                    fx.links.push({ from: from, to: to, kind: kind || 'append' });
                    resolve();
                  } };
      fx.legs.push(leg);
      fxStart();
      setTimeout(function () { fxFinishLeg(leg); }, dur + 30);
    });
  }
  function fxReleaseLink(from, to) {
    fx.links = fx.links.filter(function (l) {
      return !(l.from === from && l.to === to);
    });
  }
  function fxRing(id, rgb, delay, maxR) {
    fx.rings.push({ id: id, start: performance.now() + (delay || 0), dur: 1100,
                    rgb: rgb, maxR: maxR || 84 });
    fxStart();
  }
  function fxFlash(id, rgb, maxR) {
    fx.flashes.push({ id: id, start: performance.now(), dur: 1200,
                      rgb: rgb, maxR: maxR || 155 });
    fxStart();
  }
  function fxStart() {
    if (fx.raf) return;
    fxResize();
    var step = function (now) {
      fxDraw(now);
      if (fx.legs.length || fx.rings.length || fx.flashes.length || fx.links.length) {
        fx.raf = requestAnimationFrame(step);
      } else {
        fx.raf = 0;
        els.replicationCanvas.getContext('2d').clearRect(0, 0, fx.w, fx.h);
      }
    };
    fx.raf = requestAnimationFrame(step);
  }
  function fxDraw(now) {
    var ctx = els.replicationCanvas.getContext('2d');
    ctx.clearRect(0, 0, fx.w, fx.h);
    ctx.lineCap = 'round';
    fx.flashes = fx.flashes.filter(function (f) {
      var t = (now - f.start) / f.dur;
      if (t >= 1) return false;
      if (t < 0) return true;
      var c = fxCenter(f.id);
      var r = f.maxR * (0.35 + 0.65 * fxEaseOut(t));
      var g = ctx.createRadialGradient(c[0], c[1], 0, c[0], c[1], r);
      g.addColorStop(0, 'rgba(' + f.rgb + ',' + (0.32 * (1 - t)).toFixed(3) + ')');
      g.addColorStop(1, 'rgba(' + f.rgb + ',0)');
      ctx.fillStyle = g;
      ctx.beginPath(); ctx.arc(c[0], c[1], r, 0, Math.PI * 2); ctx.fill();
      return true;
    });
    fx.rings = fx.rings.filter(function (ring) {
      var t = (now - ring.start) / ring.dur;
      if (t >= 1) return false;
      if (t < 0) return true;
      var c = fxCenter(ring.id);
      var r = 30 + fxEaseOut(t) * (ring.maxR - 30);
      ctx.strokeStyle = 'rgba(' + ring.rgb + ',' + (0.8 * (1 - t)).toFixed(3) + ')';
      ctx.lineWidth = 2.6 * (1 - t) + 0.6;
      ctx.shadowColor = 'rgba(' + ring.rgb + ',0.8)';
      ctx.shadowBlur = 12;
      ctx.beginPath(); ctx.arc(c[0], c[1], r, 0, Math.PI * 2); ctx.stroke();
      ctx.shadowBlur = 0;
      ctx.strokeStyle = 'rgba(' + ring.rgb + ',' + (0.4 * (1 - t)).toFixed(3) + ')';
      ctx.lineWidth = 1.2;
      ctx.beginPath(); ctx.arc(c[0], c[1], r * 0.72, 0, Math.PI * 2); ctx.stroke();
      return true;
    });
    fx.links.forEach(function (link) {
      var colors = FX_COLORS[link.kind] || FX_COLORS.append;
      var pulse = 0.42 + 0.22 * Math.sin(now / 190);
      fxPath(ctx, fxCurve(link.from, link.to), 0, 1);
      ctx.strokeStyle = 'rgba(' + colors[0] + ',' + pulse.toFixed(3) + ')';
      ctx.lineWidth = 2.6;
      ctx.shadowColor = 'rgba(' + colors[0] + ',0.9)';
      ctx.shadowBlur = 14;
      ctx.stroke();
      ctx.shadowBlur = 0;
    });
    var finished = [];
    fx.legs.slice().forEach(function (leg) {
      var colors = FX_COLORS[leg.kind] || FX_COLORS.append;
      var rgb = colors[0], core = colors[1];
      var tRaw = Math.min(1, (now - leg.start) / leg.dur);
      var t = fxEaseInOut(tRaw);
      var curve = fxCurve(leg.from, leg.to);
      var scale = (leg.kind === 'ack' || leg.kind === 'grant' || leg.kind === 'deny') ? 0.72 : 1;
      fxPath(ctx, curve, 0, 1);
      ctx.strokeStyle = 'rgba(' + rgb + ',0.16)';
      ctx.lineWidth = 1.5;
      ctx.stroke();
      var t0 = leg.mode === 'link' ? 0 : Math.max(0, t - 0.42);
      var pStart = fxPoint(curve, t0), pHead = fxPoint(curve, t);
      var grad = ctx.createLinearGradient(pStart[0], pStart[1], pHead[0], pHead[1]);
      grad.addColorStop(0, 'rgba(' + rgb + ',0)');
      grad.addColorStop(1, 'rgba(' + rgb + ',0.95)');
      fxPath(ctx, curve, t0, t);
      ctx.strokeStyle = grad;
      ctx.lineWidth = 3.6 * scale;
      ctx.shadowColor = 'rgba(' + rgb + ',0.9)';
      ctx.shadowBlur = 15;
      ctx.stroke();
      var glowR = 19 * scale;
      var glow = ctx.createRadialGradient(pHead[0], pHead[1], 0, pHead[0], pHead[1], glowR);
      glow.addColorStop(0, 'rgba(' + rgb + ',0.6)');
      glow.addColorStop(1, 'rgba(' + rgb + ',0)');
      ctx.fillStyle = glow;
      ctx.beginPath(); ctx.arc(pHead[0], pHead[1], glowR, 0, Math.PI * 2); ctx.fill();
      ctx.fillStyle = core;
      ctx.shadowBlur = 18;
      ctx.beginPath(); ctx.arc(pHead[0], pHead[1], 5.6 * scale, 0, Math.PI * 2); ctx.fill();
      ctx.shadowBlur = 0;
      ctx.strokeStyle = 'rgba(' + rgb + ',0.85)';
      ctx.lineWidth = 1.6;
      ctx.beginPath(); ctx.arc(pHead[0], pHead[1], 9.5 * scale, 0, Math.PI * 2); ctx.stroke();
      if (tRaw >= 1) finished.push(leg);
    });
    finished.forEach(fxFinishLeg);
  }
  function fxCommitBurst(leaderId, savedIds) {
    fxFlash(leaderId, '246,194,107', 165);
    fxRing(leaderId, '246,194,107', 0, 96);
    fxRing(leaderId, '246,194,107', 190, 128);
    fxRing(leaderId, '47,191,143', 380, 158);
    savedIds.forEach(function (id) {
      if (id !== leaderId) fxRing(id, '47,191,143', 90, 88);
    });
  }

  function entrySig(e) { return e.index + ':' + e.key + '=' + e.value + ':' + e.term; }
  function snapshotPre(state) {
    var pre = {};
    state.nodes.forEach(function (n) {
      var kv = {};
      Object.keys(n.kv || {}).forEach(function (k) { kv[k] = n.kv[k]; });
      var sigs = {};
      (n.log || []).forEach(function (e) { sigs[entrySig(e)] = true; });
      pre[n.id] = {
        kv: kv, sigs: sigs,
        logLength: n.logLength != null ? n.logLength : (n.log || []).length,
        commitIndex: n.commitIndex || 0,
        lastApplied: n.lastApplied != null ? n.lastApplied : (n.commitIndex || 0)
      };
    });
    return pre;
  }
  function isStagedEntry(e, nodeId) {
    if (!staging) return false;
    var pre = staging.pre[nodeId];
    return e.key === staging.key && String(e.value) === String(staging.value) &&
      !(pre && pre.sigs[entrySig(e)]);
  }
  function stagingSig() {
    if (!staging) return '';
    return Object.keys(staging.saved).sort().join(',') + '|' +
      (staging.committed ? '1' : '0') + '|' +
      Object.keys(staging.status).sort().map(function (id) {
        return id + ':' + staging.status[id];
      }).join(',');
  }
  function stagedView(n) {
    if (!staging || !staging.pre[n.id]) return null;
    var pre = staging.pre[n.id];
    var saved = !!staging.saved[n.id];
    var entries = (n.log || []).filter(function (e) { return !isStagedEntry(e, n.id); });
    if (saved) {
      var actual = (n.log || []).filter(function (e) {
        return isStagedEntry(e, n.id);
      })[0];
      var entry = actual
        ? { index: actual.index, term: actual.term, key: actual.key,
            value: actual.value, committed: staging.committed }
        : { index: staging.entryIndex, term: staging.entryTerm, key: staging.key,
            value: staging.value, committed: staging.committed };
      entries = entries.concat([entry]).sort(function (a, b) { return a.index - b.index; });
    }
    var kv;
    if (saved && staging.committed) {
      kv = {};
      Object.keys(n.kv || {}).forEach(function (k) { kv[k] = n.kv[k]; });
      kv[staging.key] = staging.value;
    } else kv = pre.kv;
    var applied = saved && staging.committed;
    return {
      log: entries, kv: kv,
      logLength: n.log ? entries.length : pre.logLength + (saved ? 1 : 0),
      commitIndex: applied ? Math.max(pre.commitIndex, staging.entryIndex) : pre.commitIndex,
      lastApplied: applied ? Math.max(pre.lastApplied, staging.entryIndex) : pre.lastApplied
    };
  }
  async function stageReplication(staged, res, onProgress) {
    try {
      var state = currentState;
      if (!state || staging !== staged) return;
      var body = res.body || {};
      var leaderId = typeof body.leader === 'number' ? body.leader : state.leaderId;
      if (leaderId == null || !state.nodes[leaderId]) return;
      var leaderNode = state.nodes[leaderId];
      staged.leaderId = leaderId;
      staged.majority = state.majority || 3;
      staged.total = state.nodes.length;
      var targets = state.nodes.filter(function (n) {
        return !n.down && n.id !== leaderId &&
          (!state.partitioned || n.group === leaderNode.group);
      });
      var holders = targets.filter(function (n) {
        return (n.log || []).some(function (e) { return isStagedEntry(e, n.id); });
      });
      var rest = targets.filter(function (n) { return holders.indexOf(n) < 0; });
      var ringOrder = function (a, b) {
        return ((a.id - leaderId + 5) % 5) - ((b.id - leaderId + 5) % 5);
      };
      holders.sort(ringOrder); rest.sort(ringOrder);
      var followers = holders.concat(rest);
      var leaderEntry = (leaderNode.log || []).filter(function (e) {
        return isStagedEntry(e, leaderId);
      })[0];
      staged.entryIndex = leaderEntry ? leaderEntry.index
        : Math.max(leaderNode.commitIndex || 0, staged.pre[leaderId].commitIndex + 1);
      staged.entryTerm = leaderEntry ? leaderEntry.term : leaderNode.term;
      var viaForward = staged.viaId != null && staged.viaId !== leaderId &&
        state.nodes[staged.viaId] && !state.nodes[staged.viaId].down;
      // Choreography (paced so every state is readable, ~13-15s for a
      // five-node write): the entry appears PENDING on the leader and is
      // visibly saved there first. Then, strictly one follower at a time,
      // a connection establishes leader -> follower (the link draws and
      // stays lit), the AppendEntries packet travels over it, the
      // follower saves and shows COMMITTED, and the acknowledgement
      // returns over the same connection before the next follower's leg
      // begins. The entry is globally committed when the acknowledgement
      // that reaches majority (3/5) returns to the leader.
      var T = { forward: 850, pending: 600, leaderSave: 700, leaderHold: 450,
                connect: 650, out: 700, savedHold: 400, committedHold: 350,
                ack: 600, legPause: 200, commitPause: 650, final: 500 };
      var announce = function (phase, text) {
        els.stageNote.textContent = text;
        if (onProgress) onProgress(phase, text);
      };
      var name = function (id) { return nodeLabel(id, currentState); };
      var kvLabel = staged.key + ' = ' + staged.value;
      if (viaForward) {
        staged.status[staged.viaId] = 'forwarding';
        if (currentState) render(currentState);
        announce('forwarding', 'Write received by ' + name(staged.viaId) +
          ' — forwarding to leader ' + name(leaderId) + '…');
        await fxLeg(staged.viaId, leaderId, T.forward, 'forward');
        delete staged.status[staged.viaId];
      }
      // 1) Leader first: PENDING, visibly saving, then saved on the leader.
      staged.status[leaderId] = 'pending';
      if (currentState) render(currentState);
      announce('pending', 'Write received — leader ' + name(leaderId) +
        ' holds ' + kvLabel + ' as pending…');
      fxRing(leaderId, '246,194,107', 0, 88);
      await sleep(T.pending);
      staged.status[leaderId] = 'appending';
      if (currentState) render(currentState);
      announce('appending', 'Leader ' + name(leaderId) +
        ' is saving ' + kvLabel + ' to its log…');
      fxRing(leaderId, '246,194,107', 0, 96);
      await sleep(T.leaderSave);
      staged.saved[leaderId] = true;
      staged.savedCount = 1;
      staged.status[leaderId] = 'saved';
      fxRing(leaderId, '47,191,143', 0, 88);
      if (currentState) render(currentState);
      announce('saved', 'Saved on leader ' + name(leaderId) + ' (1/' +
        staged.total + ') — now replicating to followers, one at a time…');
      await sleep(T.leaderHold);

      // 2) Sequential round trips: leader -> follower -> leader.
      for (var i = 0; i < followers.length; i++) {
        var f = followers[i];
        staged.status[f.id] = 'connecting';
        if (currentState) render(currentState);
        announce('connecting', 'Leader ' + name(leaderId) +
          ' establishing a connection to ' + name(f.id) + '…');
        await fxEstablishLink(leaderId, f.id, T.connect, 'append');
        fxRing(f.id, '246,194,107', 0, 80);
        staged.status[f.id] = 'saving';
        if (currentState) render(currentState);
        announce('replicating', 'Connection established — sending ' + kvLabel +
          ' to ' + name(f.id) + ' via AppendEntries…');
        await fxLeg(leaderId, f.id, T.out, 'append');
        staged.saved[f.id] = true;
        staged.savedCount += 1;
        staged.status[f.id] = 'saved';
        fxRing(f.id, '246,194,107', 0, 88);
        fxRing(f.id, '47,191,143', 160, 72);
        if (currentState) render(currentState);
        announce('saved', name(f.id) + ' saved its copy (' + staged.savedCount +
          '/' + staged.total + ')…');
        await sleep(T.savedHold);
        staged.status[f.id] = 'committed';
        if (currentState) render(currentState);
        announce('ack', name(f.id) + ' committed its copy (' + staged.savedCount +
          '/' + staged.total + ') — acknowledgement returning to leader ' +
          name(leaderId) + '…');
        await sleep(T.committedHold);
        await fxLeg(f.id, leaderId, T.ack, 'ack');
        fxReleaseLink(leaderId, f.id);
        fxRing(leaderId, '47,191,143', 0, 80);
        if (!staged.committed && staged.savedCount >= staged.majority) {
          staged.committed = true;
          Object.keys(staged.saved).forEach(function (id) {
            staged.status[id] = 'committed';
          });
          els.stage.classList.add('commit-flash');
          setTimeout(function () { els.stage.classList.remove('commit-flash'); }, 1350);
          fxCommitBurst(leaderId, Object.keys(staged.saved).map(Number));
          if (currentState) render(currentState);
          announce('committed', 'Majority reached (' + staged.majority + '/' +
            staged.total + ') — ' + kvLabel + ' is committed.' +
            (i < followers.length - 1 ? ' Remaining replicas completing…' : ''));
          await sleep(T.commitPause);
        } else {
          announce(staged.committed ? 'committed' : 'ack',
            'Acknowledgement received from ' + name(f.id) + ' (' +
            staged.savedCount + '/' + staged.total + ' copies committed)' +
            (i < followers.length - 1 ? ' — next follower…' : '.'));
          await sleep(T.legPause);
        }
      }
      if (!staged.committed) {
        // The service committed, but some majority copies sit on nodes that are
        // no longer reachable for the visual sequence; flip honestly now.
        staged.committed = true;
        Object.keys(staged.saved).forEach(function (id) {
          staged.status[id] = 'committed';
        });
        fxCommitBurst(leaderId, Object.keys(staged.saved).map(Number));
        if (currentState) render(currentState);
        announce('committed', 'Majority reached (' +
          Math.max(staged.majority, body.copies || 0) + '/' + staged.total +
          ') — ' + kvLabel + ' is committed.');
        await sleep(T.commitPause);
      }
      announce('complete', 'Replication complete — ' + staged.savedCount + '/' +
        staged.total + ' reachable replicas hold ' + kvLabel + ' (committed).');
      await sleep(T.final);
    } finally {
      if (staging === staged) staging = null;
      if (currentState) render(currentState);
      refreshControlStates();
      if (demoActive) {
        els.stageNote.textContent = 'Guided demo in progress — manual controls are ' +
          'disabled so the walkthrough state is not disturbed.';
      }
      pumpElectionQueue();
    }
  }

  // --------------------------------------------------- election staging
  // Leader election is staged visually, exactly like replication: the
  // sequence is driven by the real election outcome reported by the
  // cluster (candidate, term, vote count and the actual voters named in
  // the event), never by an invented result. The moment the leader goes
  // down, a "heartbeat lost" phase masks the stage; when the election
  // event lands, the candidate stands, RequestVote packets travel to
  // each reachable node, grants/denials return one by one and the vote
  // count builds on the candidate, majority flips the candidate to
  // leader, and heartbeats resume. Rendering consults electionNodeView()
  // so the new leader is not revealed before the coronation moment, and
  // the timeline holds the election event back until the sequence ends.
  function electionSig() {
    if (!election) return '';
    return [election.phase, election.candidateId, election.count,
      Object.keys(election.decisions).sort().map(function (id) {
        return id + ':' + election.decisions[id];
      }).join(',')].join('|');
  }
  function electionNodeView(n) {
    if (!election || election.phase === 'done') return null;
    if (n.id === election.downLeaderId && n.down) {
      return { role: 'DOWN', badge: 'heartbeat lost', badgeCls: 'denied', cls: '' };
    }
    if (election.candidateId == null) {
      // Waiting phase: nobody may be shown as leader yet.
      return n.down ? null : { role: 'FOLLOWER' };
    }
    if (n.id === election.candidateId) {
      if (election.phase === 'coronation' || election.phase === 'heartbeats') {
        return { role: 'LEADER', term: election.term,
                 badge: 'leader ✓ ' + election.count + '/' + election.total + ' votes',
                 badgeCls: 'granted', cls: 'committed-flip' };
      }
      if (election.phase === 'failed') {
        return { role: 'FOLLOWER', term: election.term,
                 badge: 'no majority · ' + election.count + '/' + election.total,
                 badgeCls: 'denied', cls: '' };
      }
      return { role: 'CANDIDATE', term: election.term,
               badge: 'candidate · votes ' + election.count + '/' + election.total,
               badgeCls: 'candidate', cls: '' };
    }
    if (n.down) return null;
    var decision = election.decisions[n.id];
    if (decision === 'granted') {
      return { role: 'FOLLOWER', badge: 'vote granted ✓', badgeCls: 'granted', cls: 'just-saved' };
    }
    if (decision === 'denied') {
      return { role: 'FOLLOWER', badge: 'vote denied ✕', badgeCls: 'denied', cls: '' };
    }
    if (decision === 'asked') {
      return { role: 'FOLLOWER', badge: 'voting…', badgeCls: 'candidate', cls: 'saving' };
    }
    // Alive but not asked (down-side / other partition) or not yet asked:
    // shown as a plain follower so no stale leader crown survives.
    return { role: 'FOLLOWER' };
  }
  function parseElectionEvent(text) {
    var m = /^Node ([A-E]) elected leader for term (\d+) with (\d+)\/5 votes/.exec(text || '');
    var won = true;
    if (!m) {
      m = /^Node ([A-E]) did not win the election for term (\d+): received (\d+)\/5 votes/.exec(text || '');
      won = false;
    }
    if (!m) return null;
    var voters = [];
    var vm = /Votes received from: ([^.]+)\./.exec(text);
    if (vm) {
      vm[1].split(',').forEach(function (part) {
        var nm = /Node ([A-E])/.exec(part);
        if (nm) voters.push(LETTERS.indexOf(nm[1]));
      });
    }
    return {
      candidateId: LETTERS.indexOf(m[1]), term: Number(m[2]),
      votes: Number(m[3]), won: won, voters: voters
    };
  }
  function observeElections(state) {
    var events = (state.events || []).slice().sort(function (a, b) {
      return (a.id || 0) - (b.id || 0);
    });
    var maxEventId = events.reduce(function (mx, e) {
      return Math.max(mx, e.id || 0);
    }, 0);
    if (lastElectionEventId == null) {
      // First snapshot: existing elections are history, not to be replayed.
      lastElectionEventId = maxEventId;
      prevLeaderId = state.leaderId;
      return;
    }
    if (maxEventId < lastElectionEventId) lastElectionEventId = 0; // reset
    var fresh = [];
    events.forEach(function (e) {
      if ((e.id || 0) > lastElectionEventId) {
        var parsed = parseElectionEvent(e.text);
        if (parsed) { parsed.eventId = e.id; fresh.push(parsed); }
      }
    });
    if (maxEventId > lastElectionEventId) lastElectionEventId = maxEventId;

    var leaderNow = state.leaderId;
    var prevLeaderNode = prevLeaderId != null ? state.nodes[prevLeaderId] : null;
    var leaderJustDown = prevLeaderId != null && prevLeaderNode && prevLeaderNode.down &&
      leaderNow !== prevLeaderId;
    prevLeaderId = leaderNow;
    if (REDUCED_MOTION) return;

    // Leader went down and no outcome is known yet: open the heartbeat-lost
    // phase immediately so the failure is readable while timers run.
    if (leaderJustDown && leaderNow == null && !election && !staging && !fresh.length) {
      beginElectionWait(state, prevLeaderNode.id, maxEventId);
    }
    fresh.forEach(function (outcome) {
      // Stale outcome (e.g. replayed after a service restart renumbered
      // events): a candidate that is down now cannot be staged as leader.
      if (state.nodes[outcome.candidateId] &&
          state.nodes[outcome.candidateId].down) return;
      // A failed election while a leader already serves (e.g. the minority
      // side of a partition retrying) is timeline material, not a staged
      // sequence — staging every retry would lock the controls forever.
      // Stage failures only when the cluster truly has no leader, and at
      // most once per cooldown window.
      if (!outcome.won && leaderNow != null && !election) return;
      if (!outcome.won && Date.now() - lastFailedElectionStagedAt < 15000 && !election) return;
      electionQueue.push(outcome);
    });
    pumpElectionQueue();
  }
  function beginElectionWait(state, downLeaderId, preEventMaxId) {
    election = {
      phase: 'waiting', candidateId: null, term: null, count: 0, total: 5,
      majority: state.majority || 3, decisions: {}, downLeaderId: downLeaderId,
      preEventMaxId: preEventMaxId, startedAt: Date.now()
    };
    els.stage.classList.add('election-active');
    els.stageNote.textContent = 'Heartbeat lost — leader ' +
      nodeLabel(downLeaderId, state) + ' is down. Followers are no longer ' +
      'receiving heartbeats; their randomized election timers are running…';
    fxRing(downLeaderId, '240,82,106', 0, 92);
    refreshControlStates();
    // Safety release: if no outcome arrives (should not happen — a failed
    // election still reports), never lock the controls indefinitely.
    var mine = election;
    setTimeout(function () {
      if (election === mine && mine.phase === 'waiting' && !electionQueue.length) {
        finishElection(mine, 'No election outcome was reported — showing live cluster state.');
      }
    }, 10000);
  }
  function pumpElectionQueue() {
    if (!electionQueue.length) return;
    if (staging) { setTimeout(pumpElectionQueue, 400); return; }
    if (election && election.phase !== 'waiting') return; // sequence running
    var outcome = electionQueue.shift();
    // Drop stale queued outcomes if a newer one is already waiting: only
    // the latest real result is worth staging.
    while (electionQueue.length && electionQueue[0].eventId > outcome.eventId) {
      outcome = electionQueue.shift();
    }
    // A queued failure that a serving leader has already superseded is
    // timeline material only.
    if (!outcome.won && currentState && currentState.leaderId != null &&
        !(election && election.phase === 'waiting')) return;
    stageElection(outcome);
  }
  function finishElection(mine, note) {
    if (election !== mine) return;
    election = null;
    els.stage.classList.remove('election-active');
    if (note) els.stageNote.textContent = note;
    if (currentState) render(currentState);
    refreshControlStates();
    var waiters = electionWaiters;
    electionWaiters = [];
    waiters.forEach(function (resolve) { resolve(); });
    pumpElectionQueue();
  }
  function waitForElection() {
    if (!election) return Promise.resolve();
    return new Promise(function (resolve) { electionWaiters.push(resolve); });
  }
  async function stageElection(outcome) {
    var state = currentState;
    if (!state) { electionQueue.unshift(outcome); return; }
    var waiting = election && election.phase === 'waiting' ? election : null;
    var downNodes = state.nodes.filter(function (n) { return n.down; });
    var downLeaderId = waiting ? waiting.downLeaderId
      : (downNodes.length === 1 ? downNodes[0].id : null);
    var candidateNode = state.nodes[outcome.candidateId];
    var asked = state.nodes.filter(function (n) {
      return !n.down && n.id !== outcome.candidateId &&
        (!state.partitioned || n.group === candidateNode.group);
    }).map(function (n) { return n.id; });
    // Granters are exactly the voters the cluster named (minus self-vote).
    var granters = outcome.voters.filter(function (id) {
      return id !== outcome.candidateId;
    });
    var mine = election = {
      phase: 'intro', candidateId: outcome.candidateId, term: outcome.term,
      count: 1, total: state.nodes.length, majority: state.majority || 3,
      decisions: {}, downLeaderId: downLeaderId,
      preEventMaxId: waiting ? waiting.preEventMaxId : outcome.eventId - 1,
      startedAt: Date.now()
    };
    if (!outcome.won) lastFailedElectionStagedAt = Date.now();
    els.stage.classList.add('election-active');
    refreshControlStates();
    var name = function (id) { return nodeLabel(id, currentState); };
    var announce = function (text) {
      if (election === mine) els.stageNote.textContent = text;
    };
    var abortNote = null;
    var checkCandidateAlive = function () {
      if (currentState && currentState.nodes[outcome.candidateId] &&
          currentState.nodes[outcome.candidateId].down) {
        abortNote = name(outcome.candidateId) +
          ' went down during the election sequence — showing live cluster state.';
        throw new Error('election-aborted');
      }
    };
    try {
      if (!waiting && downLeaderId != null && state.nodes[downLeaderId].down) {
        announce('Heartbeat lost — leader ' + name(downLeaderId) +
          ' is down. The remaining nodes must elect a new leader…');
        fxRing(downLeaderId, '240,82,106', 0, 92);
        if (currentState) render(currentState);
        await sleep(850);
      }
      // Candidate stands: election timeout expired, term incremented,
      // self-vote cast. Paced like the slowed replication (~6s total).
      mine.phase = 'candidate';
      announce('Election timeout — ' + name(outcome.candidateId) +
        ' stands as candidate for term ' + outcome.term +
        ' and votes for itself (1/' + mine.total + '). Requesting votes…');
      fxRing(outcome.candidateId, '155,123,255', 0, 92);
      fxRing(outcome.candidateId, '155,123,255', 220, 122);
      if (currentState) render(currentState);
      await sleep(650);
      checkCandidateAlive();

      // RequestVote packets travel to every reachable node, staggered so
      // each request can be followed; decisions return one by one and the
      // count builds on the candidate.
      mine.phase = 'voting';
      var legs = asked.map(function (voterId, i) {
        return (async function () {
          await sleep(i * 360);
          mine.decisions[voterId] = 'asked';
          if (currentState) render(currentState);
          // Announce only the first request; later ones would overwrite
          // the grant/denial captions before they can be read.
          if (i === 0) {
            announce(name(outcome.candidateId) + ' requests votes ' +
              '(RequestVote, term ' + outcome.term + ')…');
          }
          await fxLeg(outcome.candidateId, voterId, 680, 'vote');
          var granted = granters.indexOf(voterId) >= 0;
          await sleep(240);
          if (granted) {
            fxRing(voterId, '47,191,143', 0, 80);
            await fxLeg(voterId, outcome.candidateId, 540, 'grant');
            mine.decisions[voterId] = 'granted';
            mine.count += 1;
            fxRing(outcome.candidateId, '47,191,143', 0, 84);
            announce(name(voterId) + ' granted its vote — ' +
              name(outcome.candidateId) + ' now holds ' + mine.count + '/' +
              mine.total + ' votes' +
              (mine.count >= mine.majority ? ' (majority reached).' : '.'));
          } else {
            fxRing(voterId, '240,82,106', 0, 80);
            await fxLeg(voterId, outcome.candidateId, 540, 'deny');
            mine.decisions[voterId] = 'denied';
            announce(name(voterId) + ' denied its vote — ' +
              name(outcome.candidateId) + ' still holds ' + mine.count + '/' +
              mine.total + ' votes.');
          }
          if (currentState) render(currentState);
          checkCandidateAlive();
        })();
      });
      await Promise.all(legs);
      checkCandidateAlive();
      // The staged count must land on the cluster's reported total; if a
      // voter was unreachable by the time state was read, trust the event.
      mine.count = outcome.votes;

      if (outcome.won) {
        mine.phase = 'coronation';
        els.stage.classList.add('commit-flash');
        setTimeout(function () { els.stage.classList.remove('commit-flash'); }, 1350);
        fxFlash(outcome.candidateId, '246,194,107', 175);
        fxRing(outcome.candidateId, '246,194,107', 0, 100);
        fxRing(outcome.candidateId, '246,194,107', 200, 134);
        fxRing(outcome.candidateId, '47,191,143', 400, 164);
        announce(name(outcome.candidateId) + ' elected leader · term ' +
          outcome.term + ' · ' + outcome.votes + '/' + mine.total +
          ' votes (majority: ' + mine.majority + ').');
        if (currentState) render(currentState);
        await sleep(1050);
        mine.phase = 'heartbeats';
        var followers = asked.filter(function (id) {
          return currentState && !currentState.nodes[id].down;
        });
        announce('Heartbeats resumed — leader ' + name(outcome.candidateId) +
          ' is sending AppendEntries heartbeats to its followers…');
        if (currentState) render(currentState);
        await Promise.all(followers.map(function (fid, i) {
          return (async function () {
            await sleep(i * 200);
            await fxLeg(outcome.candidateId, fid, 620, 'append');
            fxRing(fid, '246,194,107', 0, 76);
          })();
        }));
        await sleep(420);
        announce(name(outcome.candidateId) + ' is leader for term ' +
          outcome.term + ' — heartbeats flowing, cluster available for writes.');
      } else {
        mine.phase = 'failed';
        fxRing(outcome.candidateId, '240,82,106', 0, 96);
        announce(name(outcome.candidateId) + ' did not win term ' + outcome.term +
          ': ' + outcome.votes + '/' + mine.total + ' votes, short of the ' +
          'majority of ' + mine.majority + '. Randomized election timeouts ' +
          'stagger the next round so a majority can form.');
        if (currentState) render(currentState);
        await sleep(1100);
      }
    } catch (err) {
      if (!abortNote) throw err;
    } finally {
      finishElection(mine, abortNote);
    }
  }

  // ---------------------------------------------------------- manual actions
  function setResult(el, kind, text) {
    el.className = 'result' + (kind ? ' ' + kind : '');
    el.textContent = text;
  }
  function busy(btn, on, label) {
    if (!btn.dataset.label) btn.dataset.label = btn.textContent;
    btn.disabled = on || !currentState || demoActive || !!staging;
    btn.textContent = on ? (label || 'Sending…') : btn.dataset.label;
    if (!on) { delete btn.dataset.label; refreshControlStates(); }
  }

  function doWrite(key, value, via, onProgress) {
    // Never overlap the election sequence: the write staging mask and the
    // election mask share the stage, badges and captions.
    if (election) {
      return waitForElection().then(function () {
        return doWrite(key, value, via, onProgress);
      });
    }
    var body = { key: key, value: value };
    var viaId = null;
    if (via !== 'auto' && via != null && via !== '') {
      body.via = Number(via);
      viaId = Number(via);
    }
    var staged = null;
    if (currentState && !staging && !REDUCED_MOTION) {
      staged = staging = {
        key: key, value: value, viaId: viaId, leaderId: null,
        pre: snapshotPre(currentState), saved: {}, status: {},
        committed: false, savedCount: 0,
        majority: currentState.majority || 3, total: currentState.nodes.length,
        entryIndex: 0, entryTerm: 0,
        preEventMaxId: (currentState.events || []).reduce(function (m, e) {
          return Math.max(m, e.id || 0);
        }, 0)
      };
      refreshControlStates();
      render(currentState);
    }
    return apiFetch('/api/write', { method: 'POST', body: body, timeout: 10000 })
      .then(function (res) {
        if (!staged) return res;
        if (!(res.ok && res.body && res.body.committed)) {
          if (staging === staged) staging = null;
          refreshControlStates();
          if (currentState) render(currentState);
          return res;
        }
        return fetchState()
          .then(function () { return stageReplication(staged, res, onProgress); })
          .then(function () { return res; }, function () {
            if (staging === staged) staging = null;
            refreshControlStates();
            if (currentState) render(currentState);
            return res;
          });
      });
  }
  function describeWrite(res, key, value) {
    var b = res.body || {};
    if (res.ok && b.committed) {
      var leaderName = typeof b.leader === 'number' ? nodeLabel(b.leader, currentState)
        : (b.leader || (currentState && currentState.leaderId != null
            ? nodeLabel(currentState.leaderId, currentState) : 'leader'));
      return {
        ok: true,
        text: '✓ Committed: ' + key + ' = ' + value +
          (b.copies != null ? ' · ' + b.copies + ' replicas' : '') +
          ' · leader ' + leaderName + (b.message ? ' — ' + b.message : '')
      };
    }
    return { ok: false, text: '✕ Write rejected: ' + bodyMessage(res, 'the cluster did not accept the write') };
  }

  els.writeBtn.addEventListener('click', function () {
    var key = els.keyInput.value.trim();
    var value = els.valueInput.value.trim();
    if (!key || !value) {
      setResult(els.writeResult, 'bad', '✕ Both key and value are required — empty writes are rejected.');
      return;
    }
    busy(els.writeBtn, true, 'Submitting write…');
    setResult(els.writeResult, '', 'Submitting write — waiting for majority replication and commit…');
    doWrite(key, value, els.viaSelect.value, function (phase, text) {
      setResult(els.writeResult,
        phase === 'committed' || phase === 'complete' ? 'ok' : '', text);
    }).then(function (res) {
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
    els.stageNote.textContent = (n && n.down ? 'Starting ' : 'Stopping ') +
      nodeLabel(id, currentState) + '…';
    apiFetch('/api/nodes/' + id + '/toggle', { method: 'POST' }).then(function (res) {
      if (res.ok && res.body) {
        els.stageNote.textContent = nodeLabel(id, currentState) +
          (res.body.down ? ' is down. The remaining nodes will elect a new leader if required.' :
            ' is back up. The leader will replicate any missing entries to bring it up to date.');
      } else {
        els.stageNote.textContent = '✕ ' + bodyMessage(res, 'Node state change failed');
      }
      fetchState();
    });
  }

  els.killLeaderBtn.addEventListener('click', function () {
    busy(els.killLeaderBtn, true, 'Stopping leader…');
    apiFetch('/api/kill-leader', { method: 'POST' }).then(function (res) {
      busy(els.killLeaderBtn, false);
      if (res.ok) {
        var b = res.body || {};
        setResult(els.chaosResult, 'ok', b.message ||
          ((typeof b.node === 'number' ? nodeLabel(b.node, currentState) : 'Leader') +
            ' stopped — heartbeats will cease and a new election will follow.'));
      } else setResult(els.chaosResult, 'bad', '✕ ' + bodyMessage(res, 'Could not stop the leader'));
      fetchState();
    });
  });

  els.partitionBtn.addEventListener('click', function () {
    var enable = !(currentState && currentState.partitioned);
    busy(els.partitionBtn, true, enable ? 'Partitioning network…' : 'Healing partition…');
    apiFetch('/api/partition', { method: 'POST', body: { enabled: enable } }).then(function (res) {
      busy(els.partitionBtn, false);
      if (res.ok) {
        setResult(els.chaosResult, 'ok', enable
          ? '✂ Network partitioned: minority [A, B] is isolated from majority [C, D, E]. The minority cannot commit writes.'
          : 'Network healed — replicas should converge to a consistent log.');
      } else setResult(els.chaosResult, 'bad', '✕ ' + bodyMessage(res, 'Partition change failed'));
      fetchState();
    });
  });

  function healCluster() {
    // Heal = remove the partition and restart any down nodes. Returns a summary string.
    return fetchState().then(function (state) {
      if (!state) throw new Error('Could not fetch cluster state — heal aborted.');
      var jobs = [];
      if (state.partitioned) {
        jobs.push(apiFetch('/api/partition', { method: 'POST', body: { enabled: false } }));
      }
      var downIds = state.nodes.filter(function (n) { return n.down; })
        .map(function (n) { return n.id; });
      downIds.forEach(function (id) {
        jobs.push(apiFetch('/api/nodes/' + id + '/toggle', { method: 'POST' }));
      });
      if (!jobs.length) return 'Cluster is already healthy — no partition and no nodes down.';
      return Promise.all(jobs).then(function (results) {
        var failed = results.filter(function (r) { return !r.ok; });
        return fetchState().then(function () {
          if (failed.length) {
            throw new Error('Heal incomplete: ' + bodyMessage(failed[0], 'a heal request failed'));
          }
          return 'Heal complete: partition removed' +
            (downIds.length ? ', ' + downIds.length + ' down node(s) restarted' : '') +
            '. The leader will replicate missing entries until all replicas converge.';
        });
      });
    });
  }
  els.healBtn.addEventListener('click', function () {
    busy(els.healBtn, true, 'Healing cluster…');
    healCluster().then(function (msg) {
      busy(els.healBtn, false);
      setResult(els.chaosResult, 'ok', msg);
    }).catch(function (err) {
      busy(els.healBtn, false);
      setResult(els.chaosResult, 'bad', '✕ ' + err.message);
    });
  });

  els.resetBtn.addEventListener('click', function () {
    busy(els.resetBtn, true, 'Resetting cluster…');
    apiFetch('/api/reset', { method: 'POST' }).then(function (res) {
      busy(els.resetBtn, false);
      if (res.ok) {
        lastMessageId = 0;
        setResult(els.writeResult, '', '');
        setResult(els.chaosResult, 'ok', (res.body && res.body.message) ||
          'Cluster reset — a fresh election will follow.');
        els.stageNote.textContent = '';
        resetDemoPanel('Cluster has been reset. Run the guided demo again, or use the fault-injection controls directly.');
      } else {
        setResult(els.chaosResult, 'bad', '✕ ' + bodyMessage(res, 'Reset failed'));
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
          throw new Error('Timed out after ' + Math.round(timeoutMs / 1000) +
            's waiting for: ' + label + '. This condition was not observed in live cluster ' +
            'state, so the demo will not proceed. Verify the cluster service is running and ' +
            'healthy, then retry this step or exit the demo.');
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
      title: 'Step 1 of 8 — Reset and Leader Election',
      before: 'The cluster is first reset so the walkthrough starts from a clean state. One of ' +
        'the five nodes must then be elected leader. A candidate needs a majority of votes — at ' +
        'least 3 of 5 — so two leaders can never hold a majority in the same term, because any ' +
        'two majorities overlap. Watch the cluster view: a violet candidate issues RequestVote ' +
        'RPCs, green packets are vote responses, and the elected leader is highlighted in gold.',
      actionLabel: 'Reset and Run Election →',
      run: function () {
        demoStatus('Resetting cluster — waiting for leader election…');
        return apiFetch('/api/reset', { method: 'POST' }).then(function (res) {
          if (!res.ok) throw new Error('Reset failed: ' + bodyMessage(res, 'the cluster did not accept the reset'));
          lastMessageId = 0;
          setResult(els.writeResult, '', '');
          return waitFor(function (s) {
            return !!aliveLeader(s) && s.nodes.every(function (n) { return !n.down; }) && !s.partitioned;
          }, 20000, 'a leader to be elected with all five nodes alive and no partition after reset');
        }).then(function (state) {
          var leader = aliveLeader(state);
          demo.ctx.firstLeaderId = leader.id;
          return leader.name + ' was elected leader for term ' + leader.term +
            '. The other four nodes are followers and expect periodic heartbeats ' +
            '(AppendEntries) from the leader; as long as heartbeats arrive, no new ' +
            'election is triggered.';
        });
      }
    },
    {
      title: 'Step 2 of 8 — Write: balance = 5000',
      before: 'A write is submitted through the leader: balance = 5000. The leader appends the ' +
        'entry to its log and replicates it to followers via AppendEntries — watch each gold ' +
        'packet travel, each follower save its copy, and each acknowledgement return. Once the ' +
        'entry is stored on a majority of nodes (3 of 5), the leader advances the commit index ' +
        'and the entry flips to committed. A committed entry survives any single node failure.',
      actionLabel: 'Write balance = 5000 →',
      run: function () {
        demoStatus('Submitting write to the leader — waiting for majority replication and commit…');
        els.keyInput.value = 'balance';
        els.valueInput.value = '5000';
        els.viaSelect.value = 'auto';
        return doWrite('balance', '5000', 'auto', function (phase, text) {
          demoStatus(text, 'running');
        }).then(function (res) {
          var d = describeWrite(res, 'balance', '5000');
          setResult(els.writeResult, d.ok ? 'ok' : 'bad', d.text);
          if (!d.ok) throw new Error('Write was not committed. Cluster response: ' + d.text);
          demo.ctx.writeResult = d.text;
          return waitFor(function (s) {
            return s.nodes.filter(function (n) {
              return !n.down && n.kv && String(n.kv.balance) === '5000';
            }).length >= 3;
          }, 15000, 'balance = 5000 to appear in the applied state of a majority of nodes');
        }).then(function () {
          return demo.ctx.writeResult + ' See the replicated log below: the entry is marked ' +
            'committed, at or below the commit index on every replica that saved it.';
        });
      }
    },
    {
      title: 'Step 3 of 8 — Verify Replica Consistency',
      before: 'This step verifies that every alive node holds an identical log. That is the ' +
        'core guarantee of a replicated state machine: any node that has applied the same ' +
        'committed entries returns the same state. Each node log is compared directly against ' +
        'live cluster state.',
      actionLabel: 'Compare Replica Logs →',
      run: function () {
        demoStatus('Comparing per-node logs from live cluster state…');
        return waitFor(function (s) {
          return logsAllIdentical(s) && s.nodes.every(function (n) {
            return n.down || (n.kv && String(n.kv.balance) === '5000');
          });
        }, 15000, 'all alive replicas to hold identical logs with balance = 5000 applied')
          .then(function (state) {
            var alive = state.nodes.filter(function (n) { return !n.down; });
            document.getElementById('logsSection').classList.add('highlight');
            setTimeout(function () {
              document.getElementById('logsSection').classList.remove('highlight');
            }, 2600);
            return '✓ ' + alive.length + ' alive nodes hold identical logs, with balance = 5000 ' +
              'applied on each. The per-node log cards below show the entries and commit index ' +
              'for every replica. Next, the leader is stopped to test fault tolerance.';
          });
      }
    },
    {
      title: 'Step 4 of 8 — Stop the Leader: Does Committed Data Survive?',
      before: 'The leader is stopped, simulating a node crash. Followers stop receiving ' +
        'heartbeats; after an election timeout, one follower becomes a candidate, requests ' +
        'votes, and a new leader is elected by majority. The committed value balance = 5000 ' +
        'must survive, because it was replicated to a majority — not stored on a single node.',
      actionLabel: 'Stop the Leader →',
      run: function () {
        return fetchState().then(function (state) {
          var leader = aliveLeader(state);
          if (!leader) throw new Error('No leader is currently elected — wait for the election to complete, then retry this step.');
          if (demo.ctx.killedLeaderId == null) demo.ctx.killedLeaderId = leader.id;
          demoStatus('Stopping ' + nodeLabel(demo.ctx.killedLeaderId, state) +
            ' (leader) — waiting for a new election…');
          if (leader.id !== demo.ctx.killedLeaderId) return null; // retry: already replaced
          return apiFetch('/api/kill-leader', { method: 'POST' }).then(function (res) {
            if (!res.ok) throw new Error('Could not stop the leader: ' + bodyMessage(res, 'the cluster rejected the request'));
            return null;
          });
        }).then(function () {
          return waitFor(function (s) {
            var l = aliveLeader(s);
            return l && l.id !== demo.ctx.killedLeaderId &&
              l.kv && String(l.kv.balance) === '5000';
          }, 25000, 'a new leader (other than the stopped node) holding balance = 5000 to be elected');
        }).then(function (state) {
          var leader = aliveLeader(state);
          return nodeLabel(demo.ctx.killedLeaderId, state) +
            ' is down, yet ' + leader.name + ' was elected leader for term ' + leader.term +
            ' with balance = 5000 intact in its state. A single node failure did not ' +
            'interrupt the system — this is Raft fault tolerance.';
        });
      }
    },
    {
      title: 'Step 5 of 8 — Partition the Network: [A, B] | [C, D, E]',
      before: 'Any down node is first restarted, then the network is partitioned into a ' +
        'minority of two nodes [A, B] and a majority of three [C, D, E]. The two sides cannot ' +
        'exchange messages. The majority side can still elect a leader; the minority can never ' +
        'collect the three votes a majority requires, so it cannot commit writes. Watch the ' +
        'nodes separate into two groups.',
      actionLabel: 'Partition Network (2 | 3) →',
      run: function () {
        demoStatus('Restarting down nodes, applying the partition, waiting for a majority-side leader…');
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
            if (!res.ok) throw new Error('Partition failed: ' + bodyMessage(res, 'the cluster rejected the request'));
          });
        }).then(function () {
          return waitFor(function (s) {
            return s.partitioned && s.nodes.some(function (n) {
              return !n.down && n.group === 1 && n.role === 'LEADER';
            });
          }, 25000, 'a leader to be elected on the majority side [C, D, E] after partitioning');
        }).then(function (state) {
          var majLeader = state.nodes.filter(function (n) {
            return !n.down && n.group === 1 && n.role === 'LEADER';
          })[0];
          demo.ctx.majorityLeaderId = majLeader.id;
          return 'Network partitioned. The majority side [C, D, E] elected ' + majLeader.name +
            ' as leader for term ' + majLeader.term + '. The minority side [A, B] holds only ' +
            'two votes and can never reach the three-vote majority required to commit.';
        });
      }
    },
    {
      title: 'Step 6 of 8 — Attempt a Write on the Minority Side',
      before: 'This is the critical safety test: a write of balance = 9999 is submitted ' +
        'through a minority-side node [A, B]. If it committed, the cluster would hold two ' +
        'conflicting values. A correct consensus protocol must reject it, because the entry ' +
        'cannot be replicated to a majority. The cluster response is shown below.',
      actionLabel: 'Write balance = 9999 via Minority →',
      run: function () {
        return fetchState().then(function (state) {
          if (!state || !state.partitioned) {
            throw new Error('The partition is no longer active — the previous step must be repeated. Exit the demo and start again.');
          }
          var minority = state.nodes.filter(function (n) { return n.group === 0 && !n.down; });
          var viaNode = minority.filter(function (n) { return n.role === 'LEADER'; })[0] || minority[0];
          if (!viaNode) throw new Error('No alive node found on the minority side.');
          demo.ctx.minorityViaId = viaNode.id;
          demoStatus('Submitting balance = 9999 via ' + viaNode.name + ' (minority)…');
          els.keyInput.value = 'balance';
          els.valueInput.value = '9999';
          els.viaSelect.value = String(viaNode.id);
          return doWrite('balance', '9999', viaNode.id);
        }).then(function (res) {
          var d = describeWrite(res, 'balance', '9999');
          setResult(els.writeResult, d.ok ? 'ok' : 'bad', d.text);
          if (d.ok) {
            throw new Error('Unexpected result: the minority write committed. ' +
              'Cluster response: ' + d.text + ' — this violates the expected safety ' +
              'property and is reported as-is.');
          }
          return fetchState().then(function () {
            return 'Write correctly rejected. Cluster response: "' +
              bodyMessage(res, 'rejected') + '" Without a majority, the minority cannot ' +
              'commit, so the protocol rejects the write rather than risk divergent state. ' +
              'Safety takes precedence over availability on the minority side.';
          });
        });
      }
    },
    {
      title: 'Step 7 of 8 — Write via the Majority: balance = 7000',
      before: 'The same write path is now exercised on the majority side: balance = 7000 is ' +
        'submitted through the leader on [C, D, E]. With three nodes available, the entry can ' +
        'be replicated to a majority and should commit despite the partition — watch the ' +
        'replication sequence and the commit flip at 3 of 5. This is the quorum property: ' +
        'progress continues wherever a majority is reachable.',
      actionLabel: 'Write balance = 7000 via Majority →',
      run: function () {
        return waitFor(function (s) {
          return s.partitioned && s.nodes.some(function (n) {
            return !n.down && n.group === 1 && n.role === 'LEADER';
          });
        }, 20000, 'a leader on the majority side before submitting the write')
          .then(function (state) {
            var leader = state.nodes.filter(function (n) {
              return !n.down && n.group === 1 && n.role === 'LEADER';
            })[0];
            demo.ctx.majorityLeaderId = leader.id;
            demoStatus('Submitting balance = 7000 via ' + leader.name + ' (majority leader)…');
            els.keyInput.value = 'balance';
            els.valueInput.value = '7000';
            els.viaSelect.value = String(leader.id);
            return doWrite('balance', '7000', leader.id, function (phase, text) {
              demoStatus(text, 'running');
            });
          }).then(function (res) {
            var d = describeWrite(res, 'balance', '7000');
            setResult(els.writeResult, d.ok ? 'ok' : 'bad', d.text);
            if (!d.ok) {
              throw new Error('Majority write was not committed, which was not expected. ' +
                'Cluster response: ' + d.text);
            }
            return waitFor(function (s) {
              return s.nodes.filter(function (n) {
                return !n.down && n.group === 1 && n.kv && String(n.kv.balance) === '7000';
              }).length >= 2;
            }, 15000, 'balance = 7000 to appear on the majority-side nodes');
          }).then(function () {
            return 'Committed: balance = 7000 is durably stored on the majority side. The ' +
              'minority side [A, B] still holds the older value — its state is stale, but not ' +
              'incorrect, because the balance = 9999 write was never committed.';
          });
      }
    },
    {
      title: 'Step 8 of 8 — Heal the Partition and Verify Convergence',
      before: 'Finally, the partition is removed and any down nodes are restarted. The leader ' +
        'replicates the entries the minority side missed, overwriting any uncommitted ' +
        'conflicting entries. All five replicas should converge to identical logs with ' +
        'balance = 7000 applied everywhere.',
      actionLabel: 'Heal Partition and Verify Convergence →',
      run: function () {
        demoStatus('Healing the cluster — waiting for all replicas to converge…');
        return healCluster().then(function () {
          return waitFor(function (s) {
            return !s.partitioned &&
              s.nodes.every(function (n) { return !n.down; }) &&
              logsAllIdentical(s) &&
              s.nodes.every(function (n) { return n.kv && String(n.kv.balance) === '7000'; });
          }, 30000, 'all five replicas to converge to identical logs with balance = 7000 after healing');
        }).then(function (state) {
          var leader = aliveLeader(state);
          return 'Walkthrough complete. The partition is healed, all five nodes are alive, ' +
            'every replica holds an identical log, and balance = 7000 is applied on each node' +
            (leader ? ' (leader: ' + leader.name + ', term ' + leader.term + ')' : '') +
            '. Leader failure was tolerated without data loss, and the partition could not ' +
            'produce a conflicting committed value. That is the safety and liveness guarantee ' +
            'of Raft consensus. The fault-injection controls are now available for free ' +
            'exploration.';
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
    demoStatus('Run this step when ready. It executes against the live cluster.', '');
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
    els.demoHeading.textContent = 'Raft Consensus, Step by Step — Against the Live Cluster';
    els.demoBody.textContent = note ||
      'Every step runs against the live five-node cluster: leader election, a replicated ' +
      'write, leader failure, a network partition, minority-write rejection, and healing ' +
      'with convergence. Each step explains the expected protocol behavior first, then ' +
      'reports what actually happened in cluster state.';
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
    els.demoActionBtn.textContent = 'Running step…';
    els.demoRetryBtn.hidden = true;
    demoStatus('Step running against the live cluster — watch the cluster view…', 'running');
    step.run().then(function (afterText) {
      demo.phase = 'done';
      els.demoBody.textContent = afterText;
      var last = demo.step === DEMO_STEPS.length - 1;
      demoStatus(last ? 'Demo complete ✓' : 'Step complete ✓ — continue when ready.', 'ok');
      els.demoActionBtn.disabled = false;
      els.demoActionBtn.textContent = last ? 'Finish Demo ✓' : 'Next Step →';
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
      demoStatus('Cluster service unreachable — start the service before running the demo. The demo only runs against live cluster state.', 'bad');
      return;
    }
    demoActive = true;
    demo = { step: 0, phase: 'ready', ctx: {} };
    setResult(els.chaosResult, '', '');
    els.stageNote.textContent = 'Guided demo in progress — manual controls are disabled so the walkthrough state is not disturbed.';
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
        resetDemoPanel('Guided demo complete. Run it again, or use the fault-injection ' +
          'controls to stop nodes and partition the network and observe how the cluster responds.');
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
    resetDemoPanel('Demo exited. The cluster was left in its current state — use ' +
      '"Heal Cluster" to restore all nodes and remove any partition, or start the demo again.');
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
