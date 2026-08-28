/* app.js — Multi-Bot Control, Live Feed, Granular Bot Settings & Backtesting */

const WS_URL = `ws://${location.host}/ws`;
const DEFAULT_MAX_STEPS = { 1: 3, 2: 8, 3: 3, 4: 10, 5: 10 };
let MAX_STEPS = { ...DEFAULT_MAX_STEPS };

let ws = null;
let wsRetryDelay = 1000;
let botRunning = { 1: false, 2: false, 3: false, 4: false, 5: false };
let currentFilter = 0;
let configCache = {};
let equityChart = null;

// ── WebSocket Live Continuous Feed ───────────────────────────────────────

function connectWS() {
  setWsStatus("reconnecting", "Connecting...");
  ws = new WebSocket(WS_URL);

  ws.onopen = () => {
    wsRetryDelay = 1000;
    setWsStatus("connected", "Live Feed");
    setInterval(() => { if (ws && ws.readyState === WebSocket.OPEN) ws.send("ping"); }, 20000);
  };

  ws.onmessage = (evt) => {
    try {
      const data = JSON.parse(evt.data);
      handleLiveSnapshot(data);
    } catch (e) {}
  };

  ws.onclose = () => {
    setWsStatus("disconnected", `Reconnecting in ${wsRetryDelay / 1000}s...`);
    setTimeout(() => {
      wsRetryDelay = Math.min(wsRetryDelay * 2, 30000);
      connectWS();
    }, wsRetryDelay);
  };

  ws.onerror = () => ws.close();
}

function setWsStatus(state, label) {
  const dot = document.getElementById("ws-dot");
  const lbl = document.getElementById("ws-label");
  if (dot) dot.className = `ws-dot ${state}`;
  if (lbl) lbl.textContent = label;
}

// ── State Snapshot Handler (Live Feed) ───────────────────────────────────

let brokerServerTimeOffsetMs = 3 * 3600 * 1000; // default +3h EET offset

function handleLiveSnapshot(data) {
  if (data.broker_time || data.timestamp) {
    const raw = data.timestamp || data.broker_time;
    const serverDate = new Date(raw);
    if (!isNaN(serverDate.getTime())) {
      brokerServerTimeOffsetMs = serverDate.getTime() - Date.now();
    }
  }

  // 0. Trading Mode Badge
  if (data.trading_mode === 'paper') {
    const badge = document.getElementById('trading-mode-badge');
    const btn = document.getElementById('btn-paper-reset');
    if (badge) badge.style.display = 'inline';
    if (btn) btn.style.display = 'inline';
  }

  // 1. Continuous Account Feed Strip
  if (data.account) {
    const ac = data.account;
    setText("feed-balance", `$${fmt(ac.balance)}`);
    setText("feed-equity",  `$${fmt(ac.equity)}`);
    
    const floatPnl = parseFloat(ac.floating_profit) || 0.0;
    const fEl = document.getElementById("feed-floating");
    if (fEl) {
      fEl.textContent = (floatPnl >= 0 ? "+" : "") + "$" + fmt(floatPnl);
      fEl.className = `f-val pnl-val ${floatPnl > 0 ? 'positive' : floatPnl < 0 ? 'negative' : 'zero'}`;
    }
    
    setText("feed-margin", `$${fmt(ac.margin)}`);
    setText("feed-free-margin", `$${fmt(ac.free_margin)}`);
    setText("feed-margin-level", `${fmt(ac.margin_level)}%`);
  }
  
  setPnl("feed-realized", data.total_pnl);
  
  // 2. Open Positions Feed Table
  const openPos = data.live_positions || [];
  setText("feed-open-count", openPos.length);
  renderLivePositions(openPos);

  // 3. Account selector sync
  updateAccountUI(data);

  // 4. Individual Bot Cards
  if (data.bots) {
    for (let id = 1; id <= 5; id++) {
      if (data.bots[id]) updateBotCard(id, data.bots[id]);
    }
  }
}

function renderLivePositions(positions) {
  const tbody = document.getElementById("positions-tbody");
  if (!tbody) return;
  if (!positions.length) {
    tbody.innerHTML = `<tr><td colspan="13" class="empty-row">No open running trades in active account</td></tr>`;
    return;
  }
  tbody.innerHTML = positions.map(p => {
    const pnl = parseFloat(p.profit) || 0;
    const pnlStr = pnl >= 0 ? `<span style="color:var(--win-color)">+$${fmt(pnl)}</span>`
                            : `<span style="color:var(--loss-color)">-$${fmt(Math.abs(pnl))}</span>`;
    const dir = p.type === "BUY"
      ? `<span class="dir-buy">▲ BUY</span>`
      : `<span class="dir-sell">▼ SELL</span>`;

    const botId = p.bot_id || 0;
    const botName = p.bot_name || "Manual / Unknown";
    const botBadge = `<span class="bot-badge bot-${botId}" style="display:inline-block; padding:2px 6px; border-radius:4px; font-size:10px; font-weight:bold; background:rgba(255,255,255,0.08);">${botName}</span>`;

    const openTimeDisplay = p.open_time || p.time || "—";
    const durationDisplay = p.duration || "—";

    return `<tr>
      <td>${p.ticket}</td>
      <td><span style="font-family:monospace; font-size:11px; color:#94a3b8;">${openTimeDisplay}</span></td>
      <td><span style="font-family:monospace; font-size:11px; color:#00d4aa; font-weight:bold;">${durationDisplay}</span></td>
      <td>${botBadge}</td>
      <td><strong>${p.symbol}</strong></td>
      <td>${dir}</td>
      <td>${fmt(p.volume)}</td>
      <td>${fmt(p.price_open)}</td>
      <td>${fmt(p.price_current)}</td>
      <td>${p.sl ? fmt(p.sl) : '—'}</td>
      <td>${p.tp ? fmt(p.tp) : '—'}</td>
      <td>${pnlStr}</td>
      <td>
        <button onclick="manualCloseTrade(${p.ticket})" style="background:#ef4444; color:white; border:none; padding:4px 10px; border-radius:6px; font-weight:bold; cursor:pointer; font-size:11px; transition:all 0.15s ease;">🔴 Close</button>
      </td>
    </tr>`;
  }).join("");
}

async function manualCloseTrade(ticket) {
  if (!confirm(`Are you sure you want to manually close position #${ticket}?`)) return;
  try {
    const res = await fetch("/api/trade/close", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ticket: ticket })
    });
    const json = await res.json();
    if (!res.ok) throw new Error(json.detail || "Close trade failed");
    alert(json.message || `Position #${ticket} closed.`);
  } catch (e) {
    alert("Error closing trade: " + e.message);
  }
}

async function manualCloseBotTrades(botId) {
  if (!confirm(`Are you sure you want to close all open trades for Bot ${botId}?`)) return;
  try {
    const res = await fetch("/api/trade/close", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ bot_id: botId })
    });
    const json = await res.json();
    if (!res.ok) throw new Error(json.detail || "Close bot trades failed");
    alert(json.message || `Trades for Bot ${botId} closed.`);
  } catch (e) {
    alert("Error closing bot trades: " + e.message);
  }
}

async function manualCloseAllTrades() {
  if (!confirm("🚨 EMERGENCY: Are you sure you want to CLOSE ALL running positions across ALL bots immediately?")) return;
  try {
    const res = await fetch("/api/trade/close", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ close_all: true })
    });
    const json = await res.json();
    if (!res.ok) throw new Error(json.detail || "Close all failed");
    alert(json.message || "All running positions closed.");
  } catch (e) {
    alert("Error closing all trades: " + e.message);
  }
}

function updateAccountUI(data) {
  const sel = document.getElementById("account-select");
  const badge = document.getElementById("account-type-badge");
  if (data.accounts && sel && sel.options.length !== data.accounts.length) {
    sel.innerHTML = data.accounts.map(a => 
      `<option value="${a.id}">${a.type === 'live' ? '🔴' : '🟢'} ${a.label}</option>`
    ).join("");
  }
  if (data.active_account && sel) {
    sel.value = data.active_account.id;
    if (badge) {
      badge.textContent = (data.active_account.type || "DEMO").toUpperCase();
      badge.className = `acc-badge ${data.active_account.type || 'demo'}`;
    }
  }
}

async function switchAccount(accountId) {
  try {
    const res = await fetch("/api/account/switch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ account_id: accountId })
    });
    const json = await res.json();
    if (!res.ok) throw new Error(json.detail || "Switch failed");
  } catch (e) {
    alert("Error switching account: " + e.message);
  }
}

function updateBotCard(id, b) {
  const badge = document.getElementById(`status-${id}`);
  if (badge) {
    badge.textContent = b.status;
    badge.className = `status-badge ${b.status}`;
  }

  setText(`open-${id}`, `${b.open_trades || 0} open`);
  setPnl(`pnl-${id}`, b.total_pnl);
  setText(`wr-${id}`, `${b.win_rate ?? 0}%`);

  const totalBotTrades = (b.win_count || 0) + (b.loss_count || 0) + (b.open_trades || 0);
  setText(`trades-${id}`, totalBotTrades);

  if (document.getElementById(`wl-${id}`)) {
    setText(`wl-${id}`, `${b.win_count || 0} / ${b.loss_count || 0}`);
  }

  if (document.getElementById(`step-${id}`)) {
    const max = MAX_STEPS[id] || 8;
    setText(`step-${id}`, `${b.current_step} / ${max}`);
    const pct = (b.current_step / max) * 100;
    const fill = document.getElementById(`stepfill-${id}`);
    if (fill) fill.style.width = `${pct}%`;
  }

  if (document.getElementById(`cb-${id}`)) {
    setText(`cb-${id}`, `CB hits: ${b.circuit_breaker_hits || 0}`);
  }

  const stakeKey = id === 3 ? (b.anti_martingale_size || b.current_stake) : b.current_stake;
  setText(`stake-${id}`, `$${fmt(stakeKey)}`);
  setText(`sig-${id}`, b.last_signal || "—");

  // Bot 2 Velocity Telemetry update
  if (id === 2 && b.velocity_stats) {
    const vs = b.velocity_stats;
    setText("v2-current", `${vs.current_velocity || 0.0} t/s`);
    setText("v2-normal", `${vs.normal_baseline || 0.0} t/s`);

    const high = vs.highest_velocity;
    if (high) {
      setText("v2-highest", `${high.ticks_per_sec} t/s (${high.direction || ''})`);
      setText("v2-highest-time", high.time || "—");
    } else {
      setText("v2-highest", "—");
      setText("v2-highest-time", "—");
    }

    const badge = document.getElementById("v2-status-badge");
    if (badge) {
      const st = vs.status || "NORMAL";
      if (st === "ANOMALOUS_HIGH_SPIKE") {
        badge.textContent = "⚡ HIGH SPIKE";
        badge.style.background = "#f59e0b";
        badge.style.color = "#000000";
      } else if (st === "STAGNANT_LOW") {
        badge.textContent = "💤 LOW SPEED";
        badge.style.background = "rgba(148,163,184,0.2)";
        badge.style.color = "#94a3b8";
      } else {
        badge.textContent = "NORMAL";
        badge.style.background = "rgba(16,185,129,0.2)";
        badge.style.color = "#10b981";
      }
    }
  }

  const running = b.status === "RUNNING" || b.status === "SLEEPING";
  botRunning[id] = running;
  const btn = document.getElementById(`btn-${id}`);
  if (btn) {
    if (running) {
      btn.textContent = "⏹ STOP";
      btn.classList.add("stopping");
    } else {
      btn.textContent = "▶ START";
      btn.classList.remove("stopping");
    }
  }

  const card = document.getElementById(`card-${id}`);
  if (card) {
    card.style.borderColor = (b.status === "ERROR" || b.status === "HALTED") ? "var(--error)" : "";
  }
}

async function toggleBot(id) {
  const action = botRunning[id] ? "stop" : "start";
  try {
    const res = await fetch(`/api/bot/${id}/${action}`, { method: "POST" });
    if (!res.ok) throw new Error(await res.text());
  } catch (e) {
    alert(`Failed to ${action} Bot ${id}: ${e.message}`);
  }
}

// ── Granular Bot Settings & Global Variables ─────────────────────────────

function toggleBotSettings(botId) {
  const drawer = document.getElementById(`bot-settings-${botId}`);
  if (!drawer) return;
  const open = drawer.style.display !== "none";
  drawer.style.display = open ? "none" : "block";
}

async function fetchConfig() {
  try {
    const res = await fetch(`/api/config?t=${Date.now()}`);
    configCache = await res.json();
    populateConfigFields(configCache);
  } catch (e) {}
}

function populateConfigFields(cfg) {
  // Global fields
  const g = cfg.global || {};
  setVal("gcfg-symbol", g.symbol);
  setVal("gcfg-acct-cap", g.Account_Cap);
  setVal("gcfg-spread-cap", g.Spread_Cap_Pips);
  setVal("gcfg-time-filter", String(g.Time_Filter_Enable));
  setVal("gcfg-start-hour", g.Start_Hour_UTC);
  setVal("gcfg-end-hour", g.End_Hour_UTC);
  setVal("gcfg-anti-cannibalism", String(g.anti_cannibalism_enable !== false));
  setVal("gcfg-anti-cannibalism-dist", g.anti_cannibalism_distance_pts || 3.0);
  setVal("gcfg-basket-tp-enable", String(g.basket_tp_enable !== false));
  setVal("gcfg-basket-tp-target", g.basket_tp_target_usd || 15.0);
  setVal("gcfg-basket-trail-enable", String(g.basket_trail_enable !== false));
  setVal("gcfg-basket-trail-lock-pct", g.basket_trail_lock_pct || 70.0);
  setVal("gcfg-basket-trail-distance", g.basket_trail_distance_usd || 5.0);
  setVal("gcfg-dynamic-sl-enable", String(g.dynamic_sl_compression_enable !== false));
  setVal("gcfg-sl-comp-exp", g.sl_compression_exponent || 0.6);
  setVal("gcfg-min-sl-dist", g.min_sl_distance_pts || 1.2);
  updatePtsUsdCalculator();

  // Bot 1
  const b1 = cfg.bot1 || {};
  setVal("b1-base-stake", b1.base_stake);
  setVal("b1-target-rr", b1.target_rr);
  setVal("b1-use-mart", String(b1.use_martingale));
  setVal("b1-mart-mult", b1.martingale_multiplier);
  setVal("b1-max-steps", b1.max_recovery_steps);
  setVal("b1-cooldown", b1.cooldown_seconds);
  setVal("b1-trail-enable", String(b1.trailing_stop_enable));
  setVal("b1-trail-mult", b1.trailing_atr_multiplier);
  setVal("b1-be-trigger", b1.breakeven_trigger_rr);
  setVal("b1-be-enable", String(b1.breakeven_enable !== false));
  setVal("b1-be-buf", b1.breakeven_buffer_pips);
  setVal("b1-ptp-enable", String(b1.partial_tp_enable));
  setVal("b1-ptp-rr", b1.partial_tp_rr);
  setVal("b1-ptp-pct", b1.partial_tp_pct);
  setVal("b1-bp", b1.Bot1_Breakout_Period);
  setVal("b1-atrp", b1.Bot1_ATR_Period);
  setVal("b1-spread", b1.max_spread_pips);
  setVal("b1-adx-enable", String(b1.adx_filter_enable !== false));
  setVal("b1-adx-thresh", b1.adx_threshold || 22.0);
  setVal("b1-mtf-enable", String(b1.mtf_trend_gate_enable !== false));
  setVal("b1-mtf-ema", b1.mtf_ema_period || 50);

  // Bot 2
  const b2 = cfg.bot2 || {};
  setVal("b2-base-stake", b2.base_stake);
  setVal("b2-target-rr", b2.target_rr);
  setVal("b2-use-mart", String(b2.use_martingale));
  setVal("b2-mart-mult", b2.martingale_multiplier);
  setVal("b2-max-steps", b2.max_recovery_steps);
  setVal("b2-cooldown", b2.cooldown_seconds);
  setVal("b2-trail-enable", String(b2.trailing_stop_enable));
  setVal("b2-trail-mult", b2.trailing_atr_multiplier);
  setVal("b2-be-trigger", b2.breakeven_trigger_rr);
  setVal("b2-be-enable", String(b2.breakeven_enable !== false));
  setVal("b2-be-buf", b2.breakeven_buffer_pips);
  setVal("b2-ptp-enable", String(b2.partial_tp_enable));
  setVal("b2-ptp-rr", b2.partial_tp_rr);
  setVal("b2-ptp-pct", b2.partial_tp_pct);
  setVal("b2-tick-thresh", b2.Bot2_Tick_Velocity_Threshold);
  setVal("b2-spread", b2.max_spread_pips);

  // Bot 3
  const b3 = cfg.bot3 || {};
  setVal("b3-base-stake", b3.base_stake);
  setVal("b3-target-rr", b3.target_rr);
  setVal("b3-use-mart", String(b3.use_martingale));
  setVal("b3-mart-mult", b3.martingale_multiplier);
  setVal("b3-max-steps", b3.max_recovery_steps);
  setVal("b3-cooldown", b3.cooldown_seconds);
  setVal("b3-trail-enable", String(b3.trailing_stop_enable));
  setVal("b3-trail-mult", b3.trailing_atr_multiplier);
  setVal("b3-be-trigger", b3.breakeven_trigger_rr);
  setVal("b3-be-enable", String(b3.breakeven_enable !== false));
  setVal("b3-be-buf", b3.breakeven_buffer_pips);
  setVal("b3-ptp-enable", String(b3.partial_tp_enable));
  setVal("b3-ptp-rr", b3.partial_tp_rr);
  setVal("b3-ptp-pct", b3.partial_tp_pct);
  setVal("b3-imb-ratio", b3.Bot3_DOM_Imbalance_Ratio);
  setVal("b3-depth-lvls", b3.Bot3_Depth_Levels_Scanned);
  setVal("b3-wall-min", b3.Bot3_Wall_Min_Volume);
  setVal("b3-spread", b3.max_spread_pips);

  // Bot 4
  const b4 = cfg.bot4 || {};
  setVal("b4-base-stake", b4.base_stake);
  setVal("b4-target-rr", b4.target_rr);
  setVal("b4-use-mart", String(b4.use_martingale));
  setVal("b4-mart-mult", b4.martingale_multiplier);
  setVal("b4-max-steps", b4.max_recovery_steps);
  setVal("b4-cooldown", b4.cooldown_seconds);
  setVal("b4-trail-enable", String(b4.trailing_stop_enable));
  setVal("b4-trail-mult", b4.trailing_atr_multiplier);
  setVal("b4-be-trigger", b4.breakeven_trigger_rr);
  setVal("b4-be-enable", String(b4.breakeven_enable !== false));
  setVal("b4-be-buf", b4.breakeven_buffer_pips);
  setVal("b4-ptp-enable", String(b4.partial_tp_enable));
  setVal("b4-ptp-rr", b4.partial_tp_rr);
  setVal("b4-ptp-pct", b4.partial_tp_pct);
  setVal("b4-atr-thresh", b4.Bot4_ATR_Filter_Threshold);
  setVal("b4-max-dd", b4.Bot4_Max_Equity_Drawdown_Pct);
  setVal("b4-spread", b4.max_spread_pips);

  // Bot 5
  const b5 = cfg.bot5 || {};
  setVal("b5-base-stake", b5.base_stake);
  setVal("b5-target-rr", b5.target_rr);
  setVal("b5-use-mart", String(b5.use_martingale));
  setVal("b5-mart-mult", b5.martingale_multiplier);
  setVal("b5-max-steps", b5.max_recovery_steps);
  setVal("b5-cooldown", b5.cooldown_seconds);
  setVal("b5-trail-enable", String(b5.trailing_stop_enable));
  setVal("b5-trail-mult", b5.trailing_atr_multiplier);
  setVal("b5-be-trigger", b5.breakeven_trigger_rr);
  setVal("b5-be-enable", String(b5.breakeven_enable !== false));
  setVal("b5-be-buf", b5.breakeven_buffer_pips);
  setVal("b5-ptp-enable", String(b5.partial_tp_enable));
  setVal("b5-ptp-rr", b5.partial_tp_rr);
  setVal("b5-ptp-pct", b5.partial_tp_pct);
  setVal("b5-h4-ema", b5.Bot5_H4_EMA_Period || 50);
  setVal("b5-atr-buf", b5.Bot5_ATR_SL_Buffer || 0.5);
  setVal("b5-spread", b5.max_spread_pips);

  // Modal Accounts
  const accounts = cfg.accounts || [];
  const demoAcct = accounts.find(a => a.id === "demo1") || {};
  const liveAcct = accounts.find(a => a.id === "live1") || {};
  setVal("acc-demo-login", demoAcct.mt5_login || "");
  setVal("acc-demo-pass", demoAcct.mt5_password || "");
  setVal("acc-demo-server", demoAcct.mt5_server || "");
  setVal("acc-live-login", liveAcct.mt5_login || "");
  setVal("acc-live-pass", liveAcct.mt5_password || "");
  setVal("acc-live-server", liveAcct.mt5_server || "");

  // Sync MAX_STEPS from config so the step bars match each bot's real recovery limit
  for (let id = 1; id <= 5; id++) {
    const bc = cfg[`bot${id}`] || {};
    MAX_STEPS[id] = parseInt(bc.max_recovery_steps) || DEFAULT_MAX_STEPS[id] || 8;
  }
}

async function saveGlobalConfig() {
  const payload = {
    symbol: document.getElementById("gcfg-symbol").value.trim(),
    Account_Cap: parseFloat(document.getElementById("gcfg-acct-cap").value),
    Spread_Cap_Pips: parseFloat(document.getElementById("gcfg-spread-cap").value),
    Time_Filter_Enable: document.getElementById("gcfg-time-filter").value === "true",
    Start_Hour_UTC: parseInt(document.getElementById("gcfg-start-hour").value),
    End_Hour_UTC: parseInt(document.getElementById("gcfg-end-hour").value),
    anti_cannibalism_enable: document.getElementById("gcfg-anti-cannibalism").value === "true",
    anti_cannibalism_distance_pts: parseFloat(document.getElementById("gcfg-anti-cannibalism-dist").value) || 3.0,
    basket_tp_enable: document.getElementById("gcfg-basket-tp-enable").value === "true",
    basket_tp_target_usd: parseFloat(document.getElementById("gcfg-basket-tp-target").value) || 15.0,
    basket_trail_enable: document.getElementById("gcfg-basket-trail-enable").value === "true",
    basket_trail_lock_pct: parseFloat(document.getElementById("gcfg-basket-trail-lock-pct").value) || 70.0,
    basket_trail_distance_usd: parseFloat(document.getElementById("gcfg-basket-trail-distance").value) || 5.0,
    dynamic_sl_compression_enable: document.getElementById("gcfg-dynamic-sl-enable").value === "true",
    sl_compression_exponent: parseFloat(document.getElementById("gcfg-sl-comp-exp").value) || 0.6,
    min_sl_distance_pts: parseFloat(document.getElementById("gcfg-min-sl-dist").value) || 1.2
  };

  try {
    const res = await fetch("/api/config/global", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    const json = await res.json();
    showFeedback("global-cfg-msg", json.message || "Global variables saved!");
  } catch (e) {
    alert("Error saving global variables: " + e.message);
  }
}

// ── Points to USD Loss Translation Calculator ─────────────────────────────

function updatePtsUsdCalculator() {
  const container = document.getElementById("calc-matrix-output");
  if (!container) return;

  const baseDistPts = parseFloat(document.getElementById("calc-pts-input")?.value) || 4.0;
  const baseLot = parseFloat(document.getElementById("calc-lot-input")?.value) || 0.01;
  const martMult = parseFloat(document.getElementById("calc-mart-input")?.value) || 1.4;
  const compEnabled = document.getElementById("gcfg-dynamic-sl-enable")?.value === "true";
  const exponent = parseFloat(document.getElementById("gcfg-sl-comp-exp")?.value) || 0.6;
  const minDist = parseFloat(document.getElementById("gcfg-min-sl-dist")?.value) || 1.2;

  let rowsHtml = `
    <table style="width:100%; border-collapse:collapse; text-align:right; font-size:10px;">
      <thead>
        <tr style="border-bottom:1px solid #334155; color:#94a3b8;">
          <th style="text-align:left; padding:4px 6px;">Step</th>
          <th style="padding:4px 6px;">Lot Size</th>
          <th style="padding:4px 6px;">Std SL Dist</th>
          <th style="padding:4px 6px; color:#f87171;">Std Risk ($)</th>
          <th style="padding:4px 6px; color:#38bdf8;">Compressed SL</th>
          <th style="padding:4px 6px; color:#4ade80;">Protected Risk ($)</th>
          <th style="padding:4px 6px;">Savings ($)</th>
        </tr>
      </thead>
      <tbody>
  `;

  for (let s = 1; s <= 8; s++) {
    const lot = roundTo2(baseLot * Math.pow(martMult, s - 1));
    const stdRiskUsd = lot * 100.0 * baseDistPts;

    let compDist = baseDistPts;
    if (compEnabled && s > 1) {
      compDist = Math.max(baseDistPts * Math.pow(1.0 / s, exponent), minDist);
    }
    const compRiskUsd = lot * 100.0 * compDist;
    const savings = Math.max(0, stdRiskUsd - compRiskUsd);

    rowsHtml += `
      <tr style="border-bottom:1px solid rgba(255,255,255,0.03); ${s % 2 === 0 ? 'background:rgba(255,255,255,0.01);' : ''}">
        <td style="text-align:left; padding:3px 6px; font-weight:bold; color:#f1f5f9;">Step ${s}</td>
        <td style="padding:3px 6px;">${lot.toFixed(2)}</td>
        <td style="padding:3px 6px;">${baseDistPts.toFixed(2)} pts</td>
        <td style="padding:3px 6px; color:#f87171; font-weight:bold;">$${stdRiskUsd.toFixed(2)}</td>
        <td style="padding:3px 6px; color:#38bdf8; font-weight:bold;">${compDist.toFixed(2)} pts</td>
        <td style="padding:3px 6px; color:#4ade80; font-weight:bold;">$${compRiskUsd.toFixed(2)}</td>
        <td style="padding:3px 6px; color:${savings > 0 ? '#fbbf24' : '#64748b'}; font-weight:bold;">+$${savings.toFixed(2)}</td>
      </tr>
    `;
  }

  rowsHtml += `
      </tbody>
    </table>
    <div style="margin-top:6px; font-size:9px; color:#94a3b8; display:flex; justify-content:space-between;">
      <span>💡 Formula: 1.0 Point on 0.01 Lot = $1.00 USD | Risk ($) = Lot × 100 × SL_Pts</span>
      <span>${compEnabled ? '🛡️ Protection ACTIVE' : '⚠️ Protection DISABLED'}</span>
    </div>
  `;

  container.innerHTML = rowsHtml;
}

function roundTo2(num) {
  return Math.round(num * 100) / 100;
}

async function saveBotConfig(botId) {
  let payload = {};
  if (botId === 1) {
    payload = {
      base_stake: parseFloat(document.getElementById("b1-base-stake").value),
      target_rr: parseFloat(document.getElementById("b1-target-rr").value),
      use_martingale: document.getElementById("b1-use-mart").value === "true",
      martingale_multiplier: parseFloat(document.getElementById("b1-mart-mult").value),
      max_recovery_steps: parseInt(document.getElementById("b1-max-steps").value),
      cooldown_seconds: parseInt(document.getElementById("b1-cooldown").value),
      trailing_stop_enable: document.getElementById("b1-trail-enable").value === "true",
      trailing_atr_multiplier: parseFloat(document.getElementById("b1-trail-mult").value),
      breakeven_trigger_rr: parseFloat(document.getElementById("b1-be-trigger").value),
      breakeven_enable: document.getElementById("b1-be-enable").value === "true",
      breakeven_buffer_pips: parseFloat(document.getElementById("b1-be-buf").value),
      partial_tp_enable: document.getElementById("b1-ptp-enable").value === "true",
      partial_tp_rr: parseFloat(document.getElementById("b1-ptp-rr").value),
      partial_tp_pct: parseFloat(document.getElementById("b1-ptp-pct").value),
      Bot1_Breakout_Period: parseInt(document.getElementById("b1-bp").value),
      Bot1_ATR_Period: parseInt(document.getElementById("b1-atrp").value),
      max_spread_pips: parseFloat(document.getElementById("b1-spread").value),
      adx_filter_enable: document.getElementById("b1-adx-enable").value === "true",
      adx_threshold: parseFloat(document.getElementById("b1-adx-thresh").value) || 22.0,
      mtf_trend_gate_enable: document.getElementById("b1-mtf-enable").value === "true",
      mtf_ema_period: parseInt(document.getElementById("b1-mtf-ema").value) || 50
    };
  } else if (botId === 2) {
    payload = {
      base_stake: parseFloat(document.getElementById("b2-base-stake").value),
      target_rr: parseFloat(document.getElementById("b2-target-rr").value),
      use_martingale: document.getElementById("b2-use-mart").value === "true",
      martingale_multiplier: parseFloat(document.getElementById("b2-mart-mult").value),
      max_recovery_steps: parseInt(document.getElementById("b2-max-steps").value),
      cooldown_seconds: parseInt(document.getElementById("b2-cooldown").value),
      trailing_stop_enable: document.getElementById("b2-trail-enable").value === "true",
      trailing_atr_multiplier: parseFloat(document.getElementById("b2-trail-mult").value),
      breakeven_trigger_rr: parseFloat(document.getElementById("b2-be-trigger").value),
      breakeven_enable: document.getElementById("b2-be-enable").value === "true",
      breakeven_buffer_pips: parseFloat(document.getElementById("b2-be-buf").value),
      partial_tp_enable: document.getElementById("b2-ptp-enable").value === "true",
      partial_tp_rr: parseFloat(document.getElementById("b2-ptp-rr").value),
      partial_tp_pct: parseFloat(document.getElementById("b2-ptp-pct").value),
      Bot2_Tick_Velocity_Threshold: parseInt(document.getElementById("b2-tick-thresh").value),
      max_spread_pips: parseFloat(document.getElementById("b2-spread").value)
    };
  } else if (botId === 3) {
    payload = {
      base_stake: parseFloat(document.getElementById("b3-base-stake").value),
      target_rr: parseFloat(document.getElementById("b3-target-rr").value),
      use_martingale: document.getElementById("b3-use-mart").value === "true",
      martingale_multiplier: parseFloat(document.getElementById("b3-mart-mult").value),
      max_recovery_steps: parseInt(document.getElementById("b3-max-steps").value),
      cooldown_seconds: parseInt(document.getElementById("b3-cooldown").value),
      trailing_stop_enable: document.getElementById("b3-trail-enable").value === "true",
      trailing_atr_multiplier: parseFloat(document.getElementById("b3-trail-mult").value),
      breakeven_trigger_rr: parseFloat(document.getElementById("b3-be-trigger").value),
      breakeven_enable: document.getElementById("b3-be-enable").value === "true",
      breakeven_buffer_pips: parseFloat(document.getElementById("b3-be-buf").value),
      partial_tp_enable: document.getElementById("b3-ptp-enable").value === "true",
      partial_tp_rr: parseFloat(document.getElementById("b3-ptp-rr").value),
      partial_tp_pct: parseFloat(document.getElementById("b3-ptp-pct").value),
      Bot3_DOM_Imbalance_Ratio: parseFloat(document.getElementById("b3-imb-ratio").value),
      Bot3_Depth_Levels_Scanned: parseInt(document.getElementById("b3-depth-lvls").value),
      Bot3_Wall_Min_Volume: parseInt(document.getElementById("b3-wall-min").value),
      max_spread_pips: parseFloat(document.getElementById("b3-spread").value)
    };
  } else if (botId === 4) {
    payload = {
      base_stake: parseFloat(document.getElementById("b4-base-stake").value),
      target_rr: parseFloat(document.getElementById("b4-target-rr").value),
      use_martingale: document.getElementById("b4-use-mart").value === "true",
      martingale_multiplier: parseFloat(document.getElementById("b4-mart-mult").value),
      max_recovery_steps: parseInt(document.getElementById("b4-max-steps").value),
      cooldown_seconds: parseInt(document.getElementById("b4-cooldown").value),
      trailing_stop_enable: document.getElementById("b4-trail-enable").value === "true",
      trailing_atr_multiplier: parseFloat(document.getElementById("b4-trail-mult").value),
      breakeven_trigger_rr: parseFloat(document.getElementById("b4-be-trigger").value),
      breakeven_enable: document.getElementById("b4-be-enable").value === "true",
      breakeven_buffer_pips: parseFloat(document.getElementById("b4-be-buf").value),
      partial_tp_enable: document.getElementById("b4-ptp-enable").value === "true",
      partial_tp_rr: parseFloat(document.getElementById("b4-ptp-rr").value),
      partial_tp_pct: parseFloat(document.getElementById("b4-ptp-pct").value),
      Bot4_ATR_Filter_Threshold: parseFloat(document.getElementById("b4-atr-thresh").value),
      Bot4_Max_Equity_Drawdown_Pct: parseFloat(document.getElementById("b4-max-dd").value),
      max_spread_pips: parseFloat(document.getElementById("b4-spread").value)
    };
  } else if (botId === 5) {
    payload = {
      base_stake: parseFloat(document.getElementById("b5-base-stake").value),
      target_rr: parseFloat(document.getElementById("b5-target-rr").value),
      use_martingale: document.getElementById("b5-use-mart").value === "true",
      martingale_multiplier: parseFloat(document.getElementById("b5-mart-mult").value),
      max_recovery_steps: parseInt(document.getElementById("b5-max-steps").value),
      cooldown_seconds: parseInt(document.getElementById("b5-cooldown").value),
      trailing_stop_enable: document.getElementById("b5-trail-enable").value === "true",
      trailing_atr_multiplier: parseFloat(document.getElementById("b5-trail-mult").value),
      breakeven_trigger_rr: parseFloat(document.getElementById("b5-be-trigger").value),
      breakeven_enable: document.getElementById("b5-be-enable").value === "true",
      breakeven_buffer_pips: parseFloat(document.getElementById("b5-be-buf").value),
      partial_tp_enable: document.getElementById("b5-ptp-enable").value === "true",
      partial_tp_rr: parseFloat(document.getElementById("b5-ptp-rr").value),
      partial_tp_pct: parseFloat(document.getElementById("b5-ptp-pct").value),
      Bot5_H4_EMA_Period: parseInt(document.getElementById("b5-h4-ema").value) || 50,
      Bot5_ATR_SL_Buffer: parseFloat(document.getElementById("b5-atr-buf").value) || 0.5,
      max_spread_pips: parseFloat(document.getElementById("b5-spread").value)
    };
  }

  try {
    const res = await fetch(`/api/config/bot/${botId}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    const json = await res.json();
    alert(json.message || `Bot ${botId} parameters updated.`);
  } catch (e) {
    alert(`Error updating Bot ${botId}: ` + e.message);
  }
}

// ── Account Modal ────────────────────────────────────────────────────────

function openAccountModal() {
  document.getElementById("account-modal").style.display = "flex";
}

function closeAccountModal() {
  document.getElementById("account-modal").style.display = "none";
}

async function saveAccountCredentials() {
  const demoPayload = {
    id: "demo1",
    label: "Demo Account",
    type: "demo",
    mt5_login: parseInt(document.getElementById("acc-demo-login").value) || 0,
    mt5_password: document.getElementById("acc-demo-pass").value,
    mt5_server: document.getElementById("acc-demo-server").value.trim()
  };

  const livePayload = {
    id: "live1",
    label: "Live Account",
    type: "live",
    mt5_login: parseInt(document.getElementById("acc-live-login").value) || 0,
    mt5_password: document.getElementById("acc-live-pass").value,
    mt5_server: document.getElementById("acc-live-server").value.trim()
  };

  const msgEl = document.getElementById("acc-save-msg");

  try {
    // 1. Save both account credentials to config
    await fetch("/api/account/update", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(demoPayload)
    });
    await fetch("/api/account/update", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(livePayload)
    });

    showFeedback("acc-save-msg", "✅ Credentials saved! Reconnecting to MT5...");

    // 2. Trigger reconnect by switching to the currently active account
    const sel = document.getElementById("account-select");
    const activeId = sel ? sel.value : "demo1";

    const switchRes = await fetch("/api/account/switch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ account_id: activeId })
    });
    const switchData = await switchRes.json();

    if (switchData.mt5_connected) {
      showFeedback("acc-save-msg", `✅ Connected! Logged into ${switchData.label} (${switchData.type.toUpperCase()})`);
    } else {
      showFeedback("acc-save-msg", "⚠️ Credentials saved but MT5 terminal is not open. Please open MetaTrader 5 desktop app first, then save again.");
    }

    // 3. Refresh config fields in UI
    await fetchConfig();
    setTimeout(closeAccountModal, 4000);
  } catch (e) {
    if (msgEl) msgEl.textContent = "❌ Save error: " + e.message;
    alert("Save error: " + e.message);
  }
}

// ── Backtesting Suite ────────────────────────────────────────────────────

function openBacktestForBot(botId) {
  const sel = document.getElementById("bt-bot-id");
  if (sel) sel.value = botId;
  const body = document.getElementById("bt-body");
  const arrow = document.getElementById("bt-arrow");
  if (body) body.style.display = "block";
  if (arrow) arrow.textContent = "▼";
  document.querySelector(".backtest-panel").scrollIntoView({ behavior: 'smooth' });
}

async function executeBacktest() {
  const botId    = parseInt(document.getElementById("bt-bot-id").value);
  const symbol   = document.getElementById("bt-symbol").value.trim() || "XAUUSD";
  const fromVal  = document.getElementById("bt-from").value;
  const toVal    = document.getElementById("bt-to").value;
  const initBal  = parseFloat(document.getElementById("bt-init-bal").value) || 100.0;
  const timeframe = document.getElementById("bt-timeframe").value || "M15";

  // Build overrides from optional fields
  const overrides = {};
  const stakeVal = document.getElementById("ov-stake").value;
  const rrVal    = document.getElementById("ov-rr").value;
  const startH   = document.getElementById("ov-start-h").value;
  const endH     = document.getElementById("ov-end-h").value;
  const pptVal   = document.getElementById("ov-partial-pct").value;
  const trailVal = document.getElementById("ov-trail").value;
  if (stakeVal) overrides.base_stake = parseFloat(stakeVal);
  if (rrVal)    overrides.target_rr = parseFloat(rrVal);
  if (startH)   overrides.start_hour = parseInt(startH);
  if (endH)     overrides.end_hour = parseInt(endH);
  if (pptVal)   overrides.partial_tp_pct = parseInt(pptVal);
  if (trailVal) overrides.trailing_atr_multiplier = parseFloat(trailVal);

  const mcEnabled = document.getElementById("bt-mc-enabled").checked;
  const mcSims    = parseInt(document.getElementById("bt-mc-sims").value) || 1000;

  if (!fromVal || !toVal) {
    alert("Please select both Start Date and End Date for the backtest.");
    return;
  }

  const spinner = document.getElementById("bt-spinner");
  const resBox  = document.getElementById("bt-results-container");
  const btn     = document.getElementById("btn-run-bt");

  spinner.style.display = "block";
  resBox.style.display  = "none";
  btn.disabled = true;

  try {
    const body = {
      bot_id: botId,
      symbol: symbol,
      date_from: fromVal,
      date_to: toVal,
      initial_balance: initBal,
      timeframe: timeframe,
      monte_carlo: mcEnabled,
      mc_simulations: mcSims,
    };
    if (Object.keys(overrides).length > 0) body.overrides = overrides;

    const res = await fetch("/api/backtest/run", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body)
    });

    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || "Backtest run failed.");

    renderBacktestResults(data);
  } catch (err) {
    alert("Backtest Failed:\n" + err.message);
  } finally {
    spinner.style.display = "none";
    btn.disabled = false;
  }
}

function renderBacktestResults(data) {
  const resBox = document.getElementById("bt-results-container");
  resBox.style.display = "block";

  // Primary metrics
  const netEl = document.getElementById("btr-net");
  const sign = data.net_pnl >= 0 ? "+" : "";
  netEl.textContent = `${sign}$${fmt(data.net_pnl)} (${sign}${data.total_return_pct}%)`;
  netEl.className = `bt-val pnl-val ${data.net_pnl >= 0 ? 'positive' : 'negative'}`;

  setText("btr-trades", `${data.total_trades} (${data.win_count}W / ${data.loss_count}L)`);
  setText("btr-wr", `${data.win_rate}%`);
  setText("btr-pf", data.profit_factor);
  setText("btr-dd", `${data.max_drawdown_pct}% ($${fmt(data.max_drawdown_usd)})`);
  setText("btr-sharpe", data.sharpe_ratio);

  // Extended metrics
  setText("btr-sortino", data.sortino_ratio || "0.000");
  setText("btr-calmar", data.calmar_ratio || "0.000");
  setText("btr-cagr", `${data.cagr_pct || 0}%`);
  setText("btr-expect", `$${fmt(data.expectancy)}`);
  setText("btr-streaks", `${data.max_win_streak || 0}W / ${data.max_loss_streak || 0}L`);
  setText("btr-duration", `${data.avg_trade_duration || 0} bars`);
  setText("btr-source", `${(data.data_source || "mt5").toUpperCase()} (${data.timeframe || "M15"})`);
  setText("btr-bars", (data.data_bars || 0).toLocaleString());

  // Notes
  const notesEl = document.getElementById("bt-notes");
  notesEl.textContent = data.notes || "";

  // Monte Carlo results
  const mcBox = document.getElementById("bt-mc-results");
  const mc = data.monte_carlo || {};
  if (mc && mc.simulations && mc.probability_of_profit !== undefined) {
    mcBox.style.display = "block";
    setText("mc-prob", `${mc.probability_of_profit}%`);
    setText("mc-median", `$${fmt(mc.final_balance?.median || 0)}`);
    setText("mc-worst", `$${fmt(mc.final_balance?.worst_5pct || 0)}`);
    setText("mc-best", `$${fmt(mc.final_balance?.best_5pct || 0)}`);
    setText("mc-dd-mean", `$${fmt(mc.max_drawdown?.mean || 0)}`);
    setText("mc-dd-worst", `$${fmt(mc.max_drawdown?.worst_5pct || 0)}`);
  } else {
    mcBox.style.display = "none";
  }

  // Equity Curve Chart
  const ctx = document.getElementById("equityChart").getContext("2d");
  const labels = data.equity_curve.map(pt => pt.t.substring(0, 16));
  const points = data.equity_curve.map(pt => pt.equity);

  if (equityChart) equityChart.destroy();

  equityChart = new Chart(ctx, {
    type: 'line',
    data: {
      labels: labels,
      datasets: [{
        label: `Bot ${data.bot_id} ${data.timeframe || "M15"} Equity ($)`,
        data: points,
        borderColor: data.net_pnl >= 0 ? '#00d4aa' : '#ef4444',
        backgroundColor: data.net_pnl >= 0 ? 'rgba(0, 212, 170, 0.1)' : 'rgba(239, 68, 68, 0.1)',
        fill: true,
        tension: 0.1,
        pointRadius: labels.length > 100 ? 0 : 2
      }]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: {
        x: { ticks: { color: '#64748b', maxTicksLimit: 15, maxRotation: 45 }, grid: { color: '#1e293b' } },
        y: { ticks: { color: '#64748b' }, grid: { color: '#1e293b' } }
      },
      plugins: {
        legend: { labels: { color: '#e2e8f0' } },
        title: { display: true, text: `Equity Curve — ${data.total_trades} trades over ${data.start_date} → ${data.end_date}`, color: '#94a3b8', font: { size: 11 } }
      }
    }
  });
}

// ── Trade Log ────────────────────────────────────────────────────────────

let currentSessionId = 0;  // 0 = current unarchived session

async function loadTrades(botId = 0) {
  const sessionId = currentSessionId;
  let url = sessionId === 0
    ? `/api/trades?limit=200&t=${Date.now()}`
    : `/api/trades?limit=200&session_id=${sessionId}&t=${Date.now()}`;
  if (botId) url += `&bot_id=${botId}`;
  try {
    const res = await fetch(url);
    const json = await res.json();
    let trades = json.trades || [];
    // Client-side session filter for current session (session_id=0 or null)
    if (sessionId === 0) {
      trades = trades.filter(t => !t.session_id || t.session_id === 0);
    }
    renderTrades(trades);
  } catch (e) {}
}

function renderTrades(trades) {
  const tbody = document.getElementById("trades-tbody");
  if (!tbody) return;
  if (!trades.length) {
    tbody.innerHTML = `<tr><td colspan="12" class="empty-row">No closed trades logged yet for this session</td></tr>`;
    return;
  }
  tbody.innerHTML = trades.map(t => {
    const pnlStr = t.pnl >= 0 ? `<span style="color:var(--win-color);font-weight:600;">+$${fmt(t.pnl)}</span>`
                               : `<span style="color:var(--loss-color);font-weight:600;">-$${fmt(Math.abs(t.pnl))}</span>`;
    const dir = t.direction === "BUY"
      ? `<span class="dir-buy">▲ BUY</span>`
      : `<span class="dir-sell">▼ SELL</span>`;
    const statusCls = t.status === "OPEN" ? "status-open"
                    : (t.status === "WIN" || t.pnl > 0) ? "status-win" : "status-loss";

    let reason = t.close_reason || t.notes || "";
    if (!reason) {
      if (t.status === "WIN" || t.pnl > 0) reason = "TAKE PROFIT 🎯";
      else if (t.status === "LOSS" || t.pnl < 0) reason = "STOPPED OUT 🛑";
      else reason = "OPEN 🟢";
    }

    const openTimeDisplay = t.open_time || t.timestamp || "—";
    const closeTimeDisplay = t.close_time || (t.status === "OPEN" ? "🟢 LIVE" : (t.exit_time || "—"));
    const durationDisplay = t.duration || "—";
    const botLabel = MAGIC_BOT_MAP_JS[t.bot_id] || `Bot ${t.bot_id}`;

    return `<tr>
      <td><span style="font-family:monospace; font-size:11px; color:#94a3b8;">${openTimeDisplay}</span></td>
      <td><span style="font-family:monospace; font-size:11px; color:#94a3b8;">${closeTimeDisplay}</span></td>
      <td><span style="font-family:monospace; font-size:11px; color:#00d4aa; font-weight:bold;">${durationDisplay}</span></td>
      <td><span class="bot-badge bot-${t.bot_id}">${botLabel}</span></td>
      <td>${dir}</td>
      <td>${t.entry_price ? t.entry_price.toFixed(2) : "—"}</td>
      <td>${t.exit_price && t.exit_price > 0 ? t.exit_price.toFixed(2) : "—"}</td>
      <td>${fmt(t.volume)} lots</td>
      <td>Step ${t.step_number || 1}</td>
      <td>${pnlStr}</td>
      <td><span class="${statusCls}">${t.status || 'CLOSED'}</span></td>
      <td style="font-size:0.82rem;color:#94a3b8;">${reason}</td>
    </tr>`;
  }).join("");
}

const MAGIC_BOT_MAP_JS = {
  1: "B1 Breakout",
  2: "B2 Scalper",
  3: "B3 DOM",
  4: "B4 Volatility",
  5: "B5 FVG Sweep"
};

function filterTrades(botId, btn) {
  currentFilter = botId;
  const buttons = document.querySelectorAll(".table-filters .filter-btn");
  buttons.forEach(b => b.classList.remove("active"));
  if (btn) {
    btn.classList.add("active");
  } else {
    // Try to find the button by matching text or index
    buttons.forEach(b => {
      if (botId === 0 && b.textContent.includes("All")) b.classList.add("active");
      else if (b.textContent.includes(`Bot ${botId}`)) b.classList.add("active");
    });
  }
  loadTrades(botId);
}

function onSessionChange(val) {
  currentSessionId = parseInt(val) || 0;
  loadTrades(currentFilter || 0);
}

async function resetSession() {
  const confirmed = confirm(
    "🔄 Reset Session?\n\n" +
    "This will:\n" +
    "• Archive all current trades into a saved session package (they stay safely in the DB)\n" +
    "• Reset all bot P&L, win/loss counters, and activity log to zero\n" +
    "• Start a 100% fresh session on the dashboard\n\n" +
    "Click OK to proceed."
  );
  if (!confirmed) return;
  try {
    const res = await fetch("/api/session/reset", { method: "POST" });
    const json = await res.json();
    if (!json.ok) throw new Error(json.error || "Reset failed");

    // Add the archived session to the dropdown
    const sel = document.getElementById("session-select");
    if (sel && json.session_id) {
      const ts = new Date(json.session_id * 1000).toLocaleString("en-GB", { timeZone: "UTC" });
      const opt = document.createElement("option");
      opt.value = json.session_id;
      opt.textContent = `📦 Session ${ts} UTC (${json.trades_archived} trades)`;
      sel.appendChild(opt);
    }

    // Switch view to current (fresh) session
    currentSessionId = 0;
    if (sel) sel.value = "0";
    loadTrades(0);

    alert(`✅ Session reset!\n${json.trades_archived} trades archived.\nDashboard stats have been cleared.`);
  } catch (e) {
    alert("Error resetting session: " + e.message);
  }
}

async function purgeDatabaseHistory() {
  const confirmed = confirm(
    "🗑️ PURGE DATABASE HISTORY?\n\n" +
    "⚠️ WARNING: This will permanently delete ALL old trades from the database log file.\n\n" +
    "Click OK to wipe old trade logs permanently."
  );
  if (!confirmed) return;
  try {
    const res = await fetch("/api/session/purge", { method: "POST" });
    const json = await res.json();
    if (!json.ok) throw new Error(json.error || "Purge failed");

    // Clear session dropdown
    const sel = document.getElementById("session-select");
    if (sel) {
      sel.innerHTML = `<option value="0">▶ Current Session</option>`;
    }
    currentSessionId = 0;
    loadTrades(0);

    alert(`🗑️ Database Purged!\nDeleted ${json.deleted} trade records.`);
  } catch (e) {
    alert("Error purging database: " + e.message);
  }
}

function downloadSessionReport() {
  const sessionId = currentSessionId || 0;
  const url = `/api/session/report?session_id=${sessionId}&fmt=csv`;
  // Trigger browser download
  const a = document.createElement("a");
  a.href = url;
  a.download = "";
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
}


// ── Helpers ──────────────────────────────────────────────────────────────

function togglePanel(bodyId, arrowId) {
  const body  = document.getElementById(bodyId);
  const arrow = document.getElementById(arrowId);
  const open  = body.style.display !== "none";
  body.style.display = open ? "none" : "block";
  if (arrow) arrow.textContent = open ? "▶" : "▼";
}

function showFeedback(elementId, text) {
  const el = document.getElementById(elementId);
  if (el) {
    el.textContent = text;
    setTimeout(() => { el.textContent = ""; }, 3000);
  }
}

function setText(id, val) {
  const el = document.getElementById(id);
  if (el) el.textContent = val;
}

function setVal(id, val) {
  const el = document.getElementById(id);
  if (el && val !== undefined) el.value = val;
}

function fmt(n) {
  return (parseFloat(n) || 0).toFixed(2);
}

function setPnl(id, val) {
  const el = document.getElementById(id);
  if (!el) return;
  const v = parseFloat(val) || 0;
  el.textContent = (v >= 0 ? "+" : "") + "$" + Math.abs(v).toFixed(2);
  el.className = `f-val pnl-val ${v > 0 ? "positive" : v < 0 ? "negative" : "zero"}`;
}

function updateClock() {
  const brokerNow = new Date(Date.now() + brokerServerTimeOffsetMs);
  const hh = brokerNow.getUTCHours().toString().padStart(2, "0");
  const mm = brokerNow.getUTCMinutes().toString().padStart(2, "0");
  const ss = brokerNow.getUTCSeconds().toString().padStart(2, "0");
  setText("server-time", `${hh}:${mm}:${ss} Broker Server Time`);
}


// ── Backtest Override Helpers ────────────────────────────────────────────────

function onBotChange() {
  // Could adjust default timeframes per bot in future
}

function toggleBtOverrides() {
  const body = document.getElementById("bt-overrides-body");
  const arrow = document.getElementById("bt-override-arrow");
  if (body.style.display === "none") {
    body.style.display = "block";
    arrow.textContent = "▼";
  } else {
    body.style.display = "none";
    arrow.textContent = "▶";
  }
}

// ── Init ─────────────────────────────────────────────────────────────────

document.addEventListener("DOMContentLoaded", () => {
  runSimulation();
  if (simIsPlaying) simAnimTimer = setInterval(runSimulation, 3000);
  loadStreakAnalytics(0);
  fetchSessionAnalytics(0);
  connectWS();
  updateClock();
  setInterval(updateClock, 1000);
  fetchConfig();
  loadTrades(0);
  setInterval(() => {
    loadTrades(currentFilter);
    fetchSessionAnalytics(currentSessionAnalyticsId);
  }, 5000);

  const now = new Date();
  const past = new Date();
  past.setDate(now.getDate() - 30);
  const fmtDate = (d) => d.toISOString().split("T")[0];
  
  const fromEl = document.getElementById("bt-from");
  const toEl   = document.getElementById("bt-to");
  if (fromEl) fromEl.value = fmtDate(past);
  if (toEl)   toEl.value   = fmtDate(now);
});


// ── 🎲 Dynamic Interactive System Simulator (Monte-Carlo Engine) ───────────

let simChart = null;
let simStreakFreqChart = null;
let simBalProgChart = null;

let simParams = {
  mart: 1.4,
  rr: 3.0,
  runs: 150,
  stake: 0.50,
  vol: 'balanced' // aggressive | balanced | conservative
};

let simAnimTimer = null;
let simIsPlaying = true;
let simCurveData = [];
let simCurIndex = 0;

function updateSimParam(type, val) {
  if (type === 'mart') {
    simParams.mart = parseFloat(val);
    document.getElementById('val-sim-mart').textContent = `${simParams.mart.toFixed(2)}x`;
  } else if (type === 'rr') {
    simParams.rr = parseFloat(val);
    document.getElementById('val-sim-rr').textContent = `1:${simParams.rr.toFixed(1)}`;
  } else if (type === 'runs') {
    simParams.runs = parseInt(val);
    document.getElementById('val-sim-runs').textContent = `${simParams.runs} Runs`;
  } else if (type === 'stake') {
    simParams.stake = parseFloat(val);
    document.getElementById('val-sim-stake').textContent = `$${simParams.stake.toFixed(2)}`;
  }
  runSimulation();
}

function setVolFilter(mode) {
  simParams.vol = mode;
  document.getElementById('vol-agg').className = `vol-btn ${mode==='aggressive'?'active':''}`;
  document.getElementById('vol-bal').className = `vol-btn ${mode==='balanced'?'active':''}`;
  document.getElementById('vol-con').className = `vol-btn ${mode==='conservative'?'active':''}`;
  runSimulation();
}

function runSimulation() {
  if (simAnimTimer) clearInterval(simAnimTimer);

  // Baseline win rate modeled on empirical market mechanics & R:R
  // Theoretical neutral win rate at 1:R is 1 / (1 + R).
  // Strategy filter gives positive edge based on volatility environment
  let baseEdge = 0.08;
  if (simParams.vol === 'aggressive') baseEdge = 0.02;     // choppier, lower win rate
  else if (simParams.vol === 'conservative') baseEdge = 0.14; // cleaner breakouts

  const theoreticalWr = (1.0 / (1.0 + simParams.rr)) + baseEdge;
  const winProb = Math.min(Math.max(theoreticalWr, 0.20), 0.75);

  let balance = 100.0;
  let peak = 100.0;
  let maxDdPct = 0.0;
  let marginCallOccurred = false;
  
  let currentStep = 1;
  let currentLossStreak = 0;
  let maxLossStreak = 0;
  let streakFreq = {};

  simCurveData = [100.0];

  for (let i = 0; i < simParams.runs; i++) {
    const isWin = Math.random() < winProb;
    const currentStake = simParams.stake * Math.pow(simParams.mart, currentStep - 1);

    if (isWin) {
      const profit = currentStake * simParams.rr;
      balance += profit;
      if (balance > peak) peak = balance;
      
      if (currentLossStreak > 0) {
        const k = String(currentLossStreak);
        streakFreq[k] = (streakFreq[k] || 0) + 1;
        currentLossStreak = 0;
      }
      currentStep = 1; // reset on win
    } else {
      balance -= currentStake;
      currentLossStreak += 1;
      if (currentLossStreak > maxLossStreak) maxLossStreak = currentLossStreak;
      currentStep += 1;
    }

    if (balance <= 20.0) {
      marginCallOccurred = true;
    }

    const dd = peak > 0 ? ((peak - balance) / peak) * 100.0 : 0;
    if (dd > maxDdPct) maxDdPct = dd;

    simCurveData.push(Math.max(0, balance));
    if (balance <= 0) break;
  }

  if (currentLossStreak > 0) {
    const k = String(currentLossStreak);
    streakFreq[k] = (streakFreq[k] || 0) + 1;
  }

  // Update Simulator Stats UI
  const survChance = marginCallOccurred ? (balance <= 0 ? "0.0%" : "35.0%") : "100.0%";
  const survEl = document.getElementById("sim-survival-val");
  survEl.textContent = survChance;
  survEl.className = `sim-s-val ${marginCallOccurred ? 'negative' : 'positive'}`;

  const ddEl = document.getElementById("sim-dd-val");
  ddEl.textContent = `-${maxDdPct.toFixed(1)}%`;
  
  const capEl = document.getElementById("sim-capital-val");
  capEl.textContent = `$${balance.toFixed(2)}`;
  capEl.className = `sim-s-val ${balance >= 100 ? 'positive' : 'negative'}`;

  setText("sim-max-streak-val", maxLossStreak);
  setText("sim-total-runs-val", simParams.runs);

  // Render Streak Frequency Chips
  const chipsList = document.getElementById("sim-streak-chips");
  if (chipsList) {
    const keys = Object.keys(streakFreq).sort((a,b) => parseInt(a) - parseInt(b));
    if (keys.length === 0) {
      chipsList.innerHTML = `<span style="font-size:11px; color:#64748b;">No loss streaks in run</span>`;
    } else {
      chipsList.innerHTML = keys.map(k => `
        <div class="streak-chip">
          <strong>${k} Losses:</strong> ${streakFreq[k]}x 
          <span>(${((streakFreq[k]/simParams.runs)*100).toFixed(0)}%)</span>
        </div>
      `).join("");
    }
  }

  // Animate the Trail on Chart
  initSimChart();
}

function initSimChart() {
  const ctx = document.getElementById("simChart");
  if (!ctx) return;

  const labels = simCurveData.map((_, i) => i === 0 ? "Start" : `Run ${i}`);

  if (simChart) simChart.destroy();

  simChart = new Chart(ctx.getContext("2d"), {
    type: 'line',
    data: {
      labels: labels,
      datasets: [
        {
          label: 'Simulated Equity ($)',
          data: simCurveData,
          borderColor: '#0ea5e9',
          backgroundColor: 'rgba(14, 165, 233, 0.1)',
          fill: true,
          tension: 0.2,
          pointRadius: 0
        },
        {
          label: 'Margin Call Limit ($20)',
          data: labels.map(() => 20),
          borderColor: 'rgba(239, 68, 68, 0.6)',
          borderDash: [5, 5],
          pointRadius: 0,
          fill: false
        }
      ]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: 400 },
      scales: {
        x: { ticks: { color: '#64748b', maxTicksLimit: 8 }, grid: { color: '#1e293b' } },
        y: { ticks: { color: '#64748b' }, grid: { color: '#1e293b' } }
      },
      plugins: { legend: { display: false } }
    }
  });

  const lastPrice = simCurveData[simCurveData.length - 1];
  const priceLbl = document.getElementById("sim-live-price-label");
  if (priceLbl) {
    priceLbl.textContent = `$${lastPrice.toFixed(2)}`;
    priceLbl.style.color = lastPrice >= 100 ? '#00d4aa' : '#ef4444';
  }
}

function toggleSimAnimation() {
  simIsPlaying = !simIsPlaying;
  const btn = document.getElementById("btn-sim-play");
  if (btn) btn.textContent = simIsPlaying ? "⏸ Pause Trail" : "▶ Live Auto-Trail";
  if (simIsPlaying) {
    simAnimTimer = setInterval(runSimulation, 2500);
  } else {
    clearInterval(simAnimTimer);
  }
}

// ── 📉 Deep Losing Streak & Real Balance Analytics ───────────────────────────

let currentStreakFilter = 0;

async function refreshStreakAnalytics() {
  await loadStreakAnalytics(currentStreakFilter);
}

function filterStreakAnalytics(botId, btn) {
  currentStreakFilter = botId;
  document.querySelectorAll(".streak-filter-row .filter-btn").forEach(b => b.classList.remove("active"));
  btn.classList.add("active");
  loadStreakAnalytics(botId);
}

async function loadStreakAnalytics(botId = 0) {
  try {
    const url = botId > 0 ? `/api/analytics/streaks?bot_id=${botId}` : `/api/analytics/streaks`;
    const res = await fetch(url);
    const data = await res.json();
    renderStreakAnalytics(data);
  } catch (e) {}
}

function renderStreakAnalytics(data) {
  setText("stk-max", data.max_losing_streak);
  setText("stk-current", data.current_losing_streak);
  setText("stk-avg", data.avg_losing_streak);
  setText("stk-total", data.total_trades);

  // 1. Frequency Histogram Chart
  const freqKeys = Object.keys(data.streak_frequency || {}).sort((a,b) => parseInt(a) - parseInt(b));
  const freqVals = freqKeys.map(k => data.streak_frequency[k]);

  const freqCtx = document.getElementById("streakFreqChart");
  if (freqCtx) {
    if (simStreakFreqChart) simStreakFreqChart.destroy();
    simStreakFreqChart = new Chart(freqCtx.getContext("2d"), {
      type: 'bar',
      data: {
        labels: freqKeys.map(k => `${k} Losses in a Row`),
        datasets: [{
          label: 'Occurrences',
          data: freqVals,
          backgroundColor: 'rgba(239, 68, 68, 0.7)',
          borderColor: '#ef4444',
          borderRadius: 4
        }]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        scales: {
          x: { ticks: { color: '#64748b' }, grid: { color: '#1e293b' } },
          y: { ticks: { color: '#64748b', stepSize: 1 }, grid: { color: '#1e293b' } }
        },
        plugins: { legend: { display: false } }
      }
    });
  }

  // 2. Cumulative Balance Progression Chart
  const balCurve = data.cumulative_balance_curve || [];
  const balCtx = document.getElementById("balanceProgressionChart");
  if (balCtx) {
    if (simBalProgChart) simBalProgChart.destroy();
    simBalProgChart = new Chart(balCtx.getContext("2d"), {
      type: 'line',
      data: {
        labels: balCurve.map((pt, i) => i === 0 ? "Start" : `#${pt.id || i}`),
        datasets: [{
          label: 'Balance ($)',
          data: balCurve.map(pt => pt.balance),
          borderColor: '#00d4aa',
          backgroundColor: 'rgba(0, 212, 170, 0.1)',
          fill: true,
          tension: 0.1,
          pointRadius: balCurve.length > 30 ? 0 : 3
        }]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        scales: {
          x: { ticks: { color: '#64748b', maxTicksLimit: 8 }, grid: { color: '#1e293b' } },
          y: { ticks: { color: '#64748b' }, grid: { color: '#1e293b' } }
        },
        plugins: { legend: { display: false } }
      }
    });
  }
}

// Paper Trading Reset
async function resetPaper() {
  if (!confirm('Reset paper trading engine? All simulated positions and P&L will be cleared.')) return;
  try {
    const res = await fetch('/api/paper/reset', { method: 'POST' });
    const json = await res.json();
    if (json.ok) alert('Paper engine reset! All positions cleared.');
  } catch (e) {
    alert('Reset failed: ' + e.message);
  }
}


// ── Activity Feed ──────────────────────────────────────────────────────
let _lastActivityTs = '';
let _activityPollInterval = null;

function startActivityPoll() {
    if (_activityPollInterval) return;
    fetchActivityFeed();
    _activityPollInterval = setInterval(fetchActivityFeed, 2000);
}

function stopActivityPoll() {
    if (_activityPollInterval) { clearInterval(_activityPollInterval); _activityPollInterval = null; }
}

async function fetchActivityFeed() {
    try {
        const filter = document.getElementById('activity-bot-filter');
        const botParam = filter ? filter.value : '';
        const url = '/api/bot/activity' + (botParam ? '?bot_id=' + botParam + '&limit=80' : '?limit=80');
        const resp = await fetch(url);
        const data = await resp.json();
        if (data.activities && data.activities.length > 0) {
            renderActivityFeed(data.activities);
        }
    } catch(e) { /* silent */ }
}

function filterActivity() { fetchActivityFeed(); }
function clearActivity() {
    const el = document.getElementById('activity-feed');
    if (el) el.innerHTML = '<div class="text-slate-400 text-center py-8">Cleared — waiting for activity...</div>';
}

const _catColors = {
    DATA: 'bg-blue-50 text-blue-700 border-blue-200',
    SIGNAL: 'bg-purple-50 text-purple-700 border-purple-200',
    FILTER: 'bg-amber-50 text-amber-700 border-amber-200',
    TRADE: 'bg-green-50 text-green-700 border-green-200',
    ERROR: 'bg-red-50 text-red-700 border-red-200',
    INFO: 'bg-slate-50 text-slate-600 border-slate-200',
};
const _catEmoji = { DATA: '📊', SIGNAL: '[>>]', FILTER: '🚫', TRADE: '💰', ERROR: '[!!]', INFO: 'ℹ️' };
const _botNames = { 1: 'B1', 2: 'B2', 3: 'B3', 4: 'B4', 5: 'B5' };

function renderActivityFeed(activities) {
    const el = document.getElementById('activity-feed');
    if (!el) return;
    el.innerHTML = activities.map(a => {
        const cat = a.cat || 'INFO';
        const color = _catColors[cat] || _catColors.INFO;
        const emoji = _catEmoji[cat] || '•';
        const botLabel = _botNames[a.bot] || ('B' + a.bot);
        const timeDisplay = a.ts ? (a.ts.includes("T") ? a.ts.split("T")[1].substring(0, 8) : a.ts.replace(" UTC", "")) : "";
        return `<div class="flex items-start gap-2 py-1.5 border-b border-slate-50 last:border-0">
            <span class="text-[10px] text-slate-400 whitespace-nowrap mt-0.5" style="font-family:monospace;">${timeDisplay}</span>
            <span class="text-[10px] font-black px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 whitespace-nowrap">${botLabel}</span>
            <span class="text-[10px] font-bold px-1.5 py-0.5 rounded border ${color} whitespace-nowrap">${cat}</span>
            <span class="text-[11px] text-slate-700 flex-1 break-words">${a.msg}</span>
        </div>`;
    }).join('');
    el.scrollTop = el.scrollHeight;
}

// Auto-start activity polling when page loads
document.addEventListener('DOMContentLoaded', () => { setTimeout(startActivityPoll, 1000); });


// ── 🤖 Bot Strategy Guide Modal & Info Drawer ──────────────────────────────

function openBotInfoModal(botId = 1) {
  const modal = document.getElementById("bot-strategy-modal");
  if (modal) {
    modal.style.display = "flex";
    switchBotModalTab(botId);
  }
}

function closeBotInfoModal() {
  const modal = document.getElementById("bot-strategy-modal");
  if (modal) modal.style.display = "none";
}

function switchBotModalTab(botId) {
  for (let i = 1; i <= 5; i++) {
    const tabBtn = document.getElementById(`tab-btn-${i}`);
    const tabContent = document.getElementById(`modal-tab-${i}`);
    if (tabBtn) tabBtn.className = `modal-tab-btn ${i === botId ? 'active' : ''}`;
    if (tabContent) tabContent.style.display = i === botId ? 'block' : 'none';
  }
}

function toggleBotInfo(botId) {
  const drawer = document.getElementById(`bot-info-${botId}`);
  if (!drawer) return;
  const open = drawer.style.display !== "none";
  drawer.style.display = open ? "none" : "block";
}


// ── 📊 Session Quantitative Analytics & Per-Bot Performance ────────────────

let currentSessionAnalyticsId = 0;

async function fetchSessionAnalytics(sessionId = null) {
  if (sessionId !== null) {
    currentSessionAnalyticsId = parseInt(sessionId);
  }
  const sid = currentSessionAnalyticsId;
  try {
    const url = `/api/analytics/session?session_id=${sid}&t=${Date.now()}`;
    const res = await fetch(url);
    const data = await res.json();
    renderSessionAnalytics(data);
  } catch (e) {
    console.error("Error loading session analytics:", e);
  }
}

function refreshSessionAnalytics() {
  fetchSessionAnalytics(currentSessionAnalyticsId);
}

function renderSessionAnalytics(data) {
  if (!data) return;

  // 1. Update Session Selector Dropdown options if available
  const sel = document.getElementById("session-select-dropdown");
  if (sel && data.sessions_meta && data.sessions_meta.length > 0) {
    const currentVal = sel.value;
    sel.innerHTML = `
      <option value="0">🟢 Current Live Session</option>
      <option value="-1">📊 All Historical Sessions Combined</option>
    ` + data.sessions_meta.filter(s => s.id > 0).map(s => 
      `<option value="${s.id}">${s.label}</option>`
    ).join("");
    if (currentVal && Array.from(sel.options).some(o => o.value === currentVal)) {
      sel.value = currentVal;
    }
  }

  // Update session active tag
  const tag = document.getElementById("session-active-tag");
  if (tag) {
    if (data.session_id === 0) {
      tag.textContent = "Live Active Session";
      tag.style.background = "rgba(16,185,129,0.15)";
      tag.style.color = "#10b981";
    } else if (data.session_id === -1) {
      tag.textContent = "All Historical Trades";
      tag.style.background = "rgba(56,189,248,0.15)";
      tag.style.color = "#38bdf8";
    } else {
      tag.textContent = `Archived Session #${data.session_id}`;
      tag.style.background = "rgba(245,158,11,0.15)";
      tag.style.color = "#f59e0b";
    }
  }

  // 2. Portfolio Overview Summary Cards
  setText("sa-tot-trades", `${data.total_trades || 0}`);
  setText("sa-tot-open", `${data.open_trades || 0} open`);
  
  const wins = data.wins || 0;
  const losses = data.losses || 0;
  setText("sa-tot-wl", `${wins}W / ${losses}L`);
  setText("sa-tot-wr", `${data.win_rate || 0}% win rate`);

  const grossP = data.gross_profit || 0;
  const grossL = data.gross_loss || 0;
  const netPnl = data.net_pnl || 0;
  
  setText("sa-tot-gp", `+$${fmt(grossP)}`);
  setText("sa-tot-gl", `-$${fmt(grossL)}`);
  
  const netEl = document.getElementById("sa-tot-net");
  if (netEl) {
    netEl.textContent = (netPnl >= 0 ? "+" : "") + "$" + fmt(netPnl);
    netEl.style.color = netPnl > 0 ? "var(--win-color)" : netPnl < 0 ? "var(--loss-color)" : "#f1f5f9";
  }

  const pfEl = document.getElementById("sa-tot-pf");
  if (pfEl) {
    pfEl.textContent = fmt(data.profit_factor || 0);
    pfEl.style.color = (data.profit_factor >= 1.5) ? "var(--win-color)" : (data.profit_factor < 1.0 && data.closed_trades > 0) ? "var(--loss-color)" : "#f59e0b";
  }

  setText("sa-tot-vol", `${fmt(data.total_volume || 0)} lots`);

  // 3. Render Per-Bot Visual Cards Grid (Bots 1 to 5)
  const cardsGrid = document.getElementById("session-bot-cards-grid");
  const bots = data.bots || {};

  if (cardsGrid) {
    cardsGrid.innerHTML = [1, 2, 3, 4, 5].map(bid => {
      const b = bots[bid] || {
        bot_id: bid,
        bot_name: `Bot ${bid}`,
        strategy_tag: "Strategy",
        total_trades: 0,
        closed_trades: 0,
        open_trades: 0,
        wins: 0,
        losses: 0,
        win_rate: 0.0,
        gross_profit: 0.0,
        gross_loss: 0.0,
        net_pnl: 0.0,
        profit_factor: 0.0,
        avg_win: 0.0,
        avg_loss: 0.0,
        payoff_ratio: 0.0,
        expectancy: 0.0,
        max_win_streak: 0,
        max_loss_streak: 0,
        largest_win: 0.0,
        largest_loss: 0.0,
        total_volume: 0.0
      };

      const totalClosed = b.closed_trades || 0;
      const bWins = b.wins || 0;
      const bLosses = b.losses || 0;
      const winPct = totalClosed > 0 ? (bWins / totalClosed) * 100 : 0;
      const lossPct = totalClosed > 0 ? (bLosses / totalClosed) * 100 : 0;

      const pnlSign = b.net_pnl >= 0 ? "+" : "";
      const pnlColor = b.net_pnl > 0 ? "#22c55e" : b.net_pnl < 0 ? "#ef4444" : "#94a3b8";

      const tagColors = {
        1: "rgba(56,189,248,0.15); color:#38bdf8;",
        2: "rgba(245,158,11,0.15); color:#f59e0b;",
        3: "rgba(168,85,247,0.15); color:#c084fc;",
        4: "rgba(16,185,129,0.15); color:#34d399;",
        5: "rgba(14,165,233,0.15); color:#38bdf8;"
      };

      return `
        <div class="session-bot-card">
          <div>
            <div class="sbc-header">
              <div>
                <div style="display:flex; align-items:center; gap:6px;">
                  <span style="font-family:monospace; font-weight:800; color:#64748b; font-size:11px;">0${bid}</span>
                  <span class="sbc-name">${b.bot_name}</span>
                </div>
                <span class="sbc-tag" style="display:inline-block; margin-top:2px; padding:1px 6px; border-radius:4px; font-size:9px; font-weight:700; background:${tagColors[bid] || 'rgba(255,255,255,0.05);'}">${b.strategy_tag}</span>
              </div>
              <div style="text-align:right;">
                <span style="font-size:15px; font-weight:800; font-family:monospace; color:${pnlColor};">${pnlSign}$${fmt(b.net_pnl)}</span>
                <div style="font-size:9px; color:#94a3b8;">PF: <strong style="color:${b.profit_factor >= 1.5 ? '#22c55e' : '#f59e0b'};">${fmt(b.profit_factor)}</strong></div>
              </div>
            </div>

            <div class="sbc-trades-row">
              <span style="color:#cbd5e1;">Trades: <strong>${b.total_trades}</strong> <span style="font-size:10px; color:#94a3b8;">(${b.closed_trades} closed / ${b.open_trades} open)</span></span>
              <span style="font-weight:700; color:#cbd5e1;">${b.win_rate}% WR</span>
            </div>

            <!-- Proportional Win vs Loss Visual Bar -->
            <div class="wl-progress-bar" title="${bWins} Wins (${winPct.toFixed(1)}%) / ${bLosses} Losses (${lossPct.toFixed(1)}%)">
              <div class="wl-bar-win" style="width:${winPct}%"></div>
              <div class="wl-bar-loss" style="width:${lossPct}%"></div>
            </div>

            <div class="sbc-profit-row">
              <div class="sbc-p-item">
                <span class="sbc-p-label">Gross Profit</span>
                <span class="sbc-p-val" style="color:#4ade80;">+$${fmt(b.gross_profit)}</span>
              </div>
              <div class="sbc-p-item" style="text-align:right;">
                <span class="sbc-p-label">Gross Loss</span>
                <span class="sbc-p-val" style="color:#f87171;">-$${fmt(b.gross_loss)}</span>
              </div>
            </div>

            <div class="sbc-metrics-grid">
              <div>Wins/Losses: <strong style="color:#4ade80;">${bWins}W</strong> / <strong style="color:#f87171;">${bLosses}L</strong></div>
              <div style="text-align:right;">Expectancy: <strong>$${fmt(b.expectancy)}</strong></div>
              <div>Avg Win: <strong style="color:#4ade80;">+$${fmt(b.avg_win)}</strong></div>
              <div style="text-align:right;">Avg Loss: <strong style="color:#f87171;">-$${fmt(b.avg_loss)}</strong></div>
              <div>Max Streaks: <strong style="color:#4ade80;">${b.max_win_streak}W</strong> / <strong style="color:#f87171;">${b.max_loss_streak}L</strong></div>
              <div style="text-align:right;">Volume: <strong>${fmt(b.total_volume)} lots</strong></div>
            </div>
          </div>

          <div class="sbc-footer-actions">
            <button class="sbc-btn-info" onclick="openBotInfoModal(${bid})">ℹ️ Strategy</button>
            <button class="sbc-btn-bt" onclick="openBacktestForBot(${bid})">📊 Backtest</button>
            <button class="sbc-btn-info" onclick="filterTrades(${bid}, null)">📋 Trades</button>
          </div>
        </div>
      `;
    }).join("");
  }

  // 4. Render Per-Bot Statistical Matrix Table
  const tbody = document.getElementById("session-per-bot-tbody");
  if (tbody) {
    tbody.innerHTML = [1, 2, 3, 4, 5].map(bid => {
      const b = bots[bid] || {
        bot_id: bid,
        bot_name: `Bot ${bid}`,
        strategy_tag: "Strategy",
        total_trades: 0,
        closed_trades: 0,
        open_trades: 0,
        wins: 0,
        losses: 0,
        win_rate: 0.0,
        gross_profit: 0.0,
        gross_loss: 0.0,
        net_pnl: 0.0,
        profit_factor: 0.0,
        avg_win: 0.0,
        avg_loss: 0.0,
        payoff_ratio: 0.0,
        expectancy: 0.0,
        max_win_streak: 0,
        max_loss_streak: 0,
        total_volume: 0.0
      };

      const pnlSign = b.net_pnl >= 0 ? "+" : "";
      const pnlColor = b.net_pnl > 0 ? "var(--win-color)" : b.net_pnl < 0 ? "var(--loss-color)" : "#94a3b8";

      return `
        <tr style="border-bottom:1px solid rgba(255,255,255,0.05);">
          <td style="text-align:left; padding:8px 12px;">
            <div style="display:flex; align-items:center; gap:6px;">
              <span class="bot-badge bot-${bid}">B${bid}</span>
              <strong>${b.bot_name}</strong>
              <button onclick="openBotInfoModal(${bid})" style="background:transparent; border:none; color:#38bdf8; cursor:pointer; font-size:11px; padding:0 2px;" title="Strategy Details">ℹ️</button>
            </div>
          </td>
          <td style="padding:8px 12px;"><strong>${b.total_trades}</strong> <span style="font-size:10px; color:#64748b;">(${b.closed_trades}/${b.open_trades})</span></td>
          <td style="padding:8px 12px; color:#4ade80; font-weight:bold;">${b.wins}</td>
          <td style="padding:8px 12px; color:#f87171; font-weight:bold;">${b.losses}</td>
          <td style="padding:8px 12px; font-weight:bold;">${b.win_rate}%</td>
          <td style="padding:8px 12px; color:#4ade80;">+$${fmt(b.gross_profit)}</td>
          <td style="padding:8px 12px; color:#f87171;">-$${fmt(b.gross_loss)}</td>
          <td style="padding:8px 12px; font-weight:bold; color:${pnlColor};">${pnlSign}$${fmt(b.net_pnl)}</td>
          <td style="padding:8px 12px; font-weight:bold; color:${b.profit_factor >= 1.5 ? '#4ade80' : b.profit_factor < 1.0 && b.closed_trades > 0 ? '#f87171' : '#f59e0b'};">${fmt(b.profit_factor)}</td>
          <td style="padding:8px 12px;"><span style="color:#4ade80;">+$${fmt(b.avg_win)}</span> / <span style="color:#f87171;">-$${fmt(b.avg_loss)}</span></td>
          <td style="padding:8px 12px; color:${b.expectancy >= 0 ? '#4ade80' : '#f87171'};">$${fmt(b.expectancy)}</td>
          <td style="padding:8px 12px;"><span style="color:#4ade80;">${b.max_win_streak}W</span> / <span style="color:#f87171;">${b.max_loss_streak}L</span></td>
          <td style="padding:8px 12px; color:#94a3b8;">${fmt(b.total_volume)} lots</td>
        </tr>
      `;
    }).join("");
  }

  // 5. Render Footer Total Row
  const tfoot = document.getElementById("session-per-bot-tfoot");
  if (tfoot) {
    const totPnlSign = netPnl >= 0 ? "+" : "";
    const totPnlColor = netPnl > 0 ? "var(--win-color)" : netPnl < 0 ? "var(--loss-color)" : "#94a3b8";

    tfoot.innerHTML = `
      <tr>
        <td style="text-align:left; padding:10px 12px; color:#f8fafc;">TOTAL PORTFOLIO</td>
        <td style="padding:10px 12px; color:#f8fafc;">${data.total_trades || 0} <span style="font-size:10px; color:#64748b;">(${data.closed_trades || 0}/${data.open_trades || 0})</span></td>
        <td style="padding:10px 12px; color:#4ade80;">${wins}</td>
        <td style="padding:10px 12px; color:#f87171;">${losses}</td>
        <td style="padding:10px 12px; color:#f8fafc;">${data.win_rate || 0}%</td>
        <td style="padding:10px 12px; color:#4ade80;">+$${fmt(grossP)}</td>
        <td style="padding:10px 12px; color:#f87171;">-$${fmt(grossL)}</td>
        <td style="padding:10px 12px; color:${totPnlColor}; font-size:13px;">${totPnlSign}$${fmt(netPnl)}</td>
        <td style="padding:10px 12px; color:#f59e0b;">${fmt(data.profit_factor || 0)}</td>
        <td style="padding:10px 12px; color:#94a3b8;">—</td>
        <td style="padding:10px 12px; color:#94a3b8;">—</td>
        <td style="padding:10px 12px; color:#94a3b8;">—</td>
        <td style="padding:10px 12px; color:#38bdf8;">${fmt(data.total_volume || 0)} lots</td>
      </tr>
    `;
  }
}
