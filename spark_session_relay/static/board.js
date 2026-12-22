// Read-only connection monitor. Only known fields from direct links are rendered.
// App inventories, commands, raw error reports and message bodies stay off the page.
(function () {
  'use strict';

  const POLL_MS = 5000;
  const RECONNECT_MS = 30000;
  const SIDE = { claude: 'Claude', codex: 'Codex', antigravity: 'Antigravity' };
  const APPS = Object.keys(SIDE);
  const byId = id => document.getElementById(id);
  const obj = value => value && typeof value === 'object' && !Array.isArray(value) ? value : {};
  const list = value => Array.isArray(value) ? value : [];
  const text = (value, fallback) => typeof value === 'string' && value.trim() ? value : fallback;
  const members = pair => APPS.filter(app => Object.hasOwn(pair, app));

  let snapshot = null;
  let mode = 'connecting';
  let source = null;
  let pollTimer = null;
  let reconnectTimer = null;
  let pendingPoll = null;
  let ages = [];

  function el(tag, className, content) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (content) node.textContent = content;
    return node;
  }

  function age(timestamp) {
    if (!Number.isFinite(timestamp) || timestamp <= 0) return '';
    const minutes = Math.floor((Date.now() / 1000 - timestamp) / 60);
    if (minutes < 1) return 'Just now';
    if (minutes < 60) return minutes + ' min';
    if (minutes < 1440) return Math.floor(minutes / 60) + ' hr';
    const days = Math.floor(minutes / 1440);
    return days + (days === 1 ? ' day' : ' days');
  }

  function endpoint(app, title) {
    const block = el('div', 'endpoint ' + app);
    const label = el('div');
    label.append(el('p', 'app-name', SIDE[app]), el('p', 'session', text(title, 'Untitled')));
    block.append(byId('icon-' + app).content.cloneNode(true), label);
    return block;
  }

  function connection(pair) {
    const [a, b] = members(pair);
    const row = el('article', 'connection');
    const bridge = el('div', 'bridge');
    const code = text(pair.short, '—');
    row.setAttribute('aria-label', SIDE[a] + ' and ' + SIDE[b] + ', link ' + code);
    const duration = el('span', 'age', age(pair.since));
    ages.push([duration, pair.since]);
    bridge.append(el('span', 'code', code), el('span', 'wire'), duration);
    row.append(endpoint(a, pair[a]), bridge, endpoint(b, pair[b]));

    // Monitor alerts start with the observation. Instructions belong to the desktop notification.
    const alert = text(pair.attention, '').split('. ')[0];
    const waiting = [a, b].filter(app => list(pair.waiting_for).includes(app));
    if (alert) row.append(el('p', 'notice warn', alert));
    else if (waiting.length) {
      row.append(el('p', 'notice', 'Awaiting reply from ' + waiting.map(app => SIDE[app]).join(' and ')));
    }
    return row;
  }

  function group(name, pairs, team) {
    const block = el('section', 'group');
    if (name) {
      const head = el('div', 'group-head');
      head.append(el('h3', '', name));
      if (team && pairs.length === 2) {
        // The shared session occurs twice. The other two have no direct link.
        const missing = APPS.filter(app => pairs.filter(pair => Object.hasOwn(pair, app)).length === 1);
        if (missing.length === 2) {
          head.append(el('span', 'missing', missing.map(app => SIDE[app]).join(' and ') + ' unlinked'));
        }
      }
      block.append(head);
    }
    const links = el('div', 'links');
    links.append(...pairs.map(connection));
    block.append(links);
    return block;
  }

  function drawLinks(pairs) {
    ages = [];
    const teams = new Map();
    const single = [];
    for (const pair of pairs) {
      if (!pair.team) {
        single.push(pair);
        continue;
      }
      if (!teams.has(pair.team)) teams.set(pair.team, []);
      teams.get(pair.team).push(pair);
    }
    const blocks = [];
    for (const [id, links] of teams) blocks.push(group('Team ' + id, links, true));
    if (single.length) blocks.push(group(teams.size ? 'Other connections' : '', single, false));
    if (!blocks.length) blocks.push(el('p', 'links empty', 'No active connections'));
    byId('pairs').replaceChildren(...blocks);
  }

  function drawApps() {
    const inbox = obj(snapshot.claude_inbox).configured;
    const codex = obj(snapshot.codex);
    const ag = obj(snapshot.antigravity);
    function indicator(name, tone, state) {
      const node = el('span', 'app ' + tone, name + ' ');
      node.append(el('span', 'app-state', state));
      return node;
    }
    function availability(state, yes = 'connected', no = 'offline', unknown = 'unknown') {
      if (state === true) return ['ok', yes];
      if (state === false) return ['bad', no];
      return ['', unknown];
    }
    const open = inbox === 'open' ? true : inbox === 'closed' ? false : undefined;
    const codexState = codex.reachable && codex.warning ? ['warn', 'check pending']
      : availability(codex.reachable);
    byId('apps').replaceChildren(
      indicator('Claude', ...availability(open, 'inbox open', 'inbox closed',
        inbox === 'conditional' ? 'varies by mode' : 'inbox unknown')),
      indicator('Codex', ...codexState),
      indicator('Antigravity', ...availability(ag.online))
    );
  }

  function showState(next) {
    mode = next;
    const relay = obj(snapshot && snapshot.relay);
    let label = 'Live', tone = 'ok', note = '';
    if (mode === 'offline') {
      label = 'Offline';
      tone = 'bad';
      note = snapshot ? 'Showing the last known connections.' : 'Spark Session Relay is unavailable.';
    } else if (relay.degraded) {
      label = 'Degraded';
      tone = 'bad';
      note = 'Connection status is unavailable.';
    } else if (relay.paused) {
      label = 'Paused';
      tone = 'warn';
      note = 'Delivery is paused.';
    } else if (mode === 'polling') {
      label = 'Updating every 5 s';
      tone = '';
    } else if (mode === 'connecting') {
      label = 'Connecting…';
      tone = '';
    }
    byId('link-text').className = 'health ' + tone;
    byId('link-text').textContent = label;
    byId('banner').hidden = !note;
    byId('banner').textContent = note;
    const unavailable = relay.degraded || (!snapshot && mode === 'offline');
    byId('pairs').hidden = Boolean(unavailable);
    byId('count').hidden = Boolean(unavailable);
    byId('apps').hidden = !snapshot || mode === 'offline' || Boolean(relay.degraded);
    const count = byId('count').textContent;
    const suffix = note ? label : count && count + (count === '1' ? ' connection' : ' connections');
    document.title = 'Spark Session Relay' + (suffix ? ' · ' + suffix : '');
  }

  function apply(data, next) {
    snapshot = obj(data);
    const pairs = list(snapshot.pairs).filter(pair => members(obj(pair)).length === 2);
    byId('count').textContent = String(pairs.length);
    byId('updated').textContent = 'Updated ' + new Date().toLocaleTimeString([], { hour12: false });
    drawLinks(pairs);
    drawApps();
    showState(next);
  }

  async function poll() {
    if (pendingPoll) return;
    const ticket = {};
    pendingPoll = ticket;
    try {
      const resp = await fetch('/status.json', { cache: 'no-store' });
      if (!resp.ok) throw new Error('status unavailable');
      const data = await resp.json();
      if (pendingPoll === ticket) apply(data, 'polling');
    } catch {
      if (pendingPoll === ticket) showState('offline');
    } finally {
      if (pendingPoll === ticket) pendingPoll = null;
    }
  }

  function startPolling() {
    if (pollTimer !== null) return;
    pollTimer = setInterval(poll, POLL_MS);
    poll();
  }

  function connect() {
    reconnectTimer = null;
    if (typeof EventSource === 'undefined') {
      startPolling();
      return;
    }
    source = new EventSource('/events');
    source.onmessage = event => {
      let data;
      try { data = JSON.parse(event.data); }
      catch { startPolling(); return; }
      // A slow fallback response must never overwrite a newer live snapshot.
      pendingPoll = null;
      clearInterval(pollTimer);
      pollTimer = null;
      apply(data, 'live');
    };
    source.onerror = () => {
      if (mode === 'live') showState('polling');
      startPolling();
      if (source && source.readyState === EventSource.CLOSED) {
        source.close();
        source = null;
        if (reconnectTimer === null) reconnectTimer = setTimeout(connect, RECONNECT_MS);
      }
    };
  }

  showState('connecting');
  connect();
  setInterval(() => {
    if (mode === 'offline') return;
    for (const [label, since] of ages) label.textContent = age(since);
  }, 15000);
})();
