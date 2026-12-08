/**
 * TradeBridge — Frontend Application
 * Connects to FastAPI backend via REST + WebSocket
 * Renders real-time trading dashboard
 *
 * PATCHES APPLIED:
 *  [1] Strategy now syncs from server on init; localStorage used only as fallback
 *  [2] renderMessages() ordering fixed — fragment built in correct order
 *  [3] renderPositions() upserts instead of full innerHTML rebuild (fixes timer flicker)
 *  [4] Timer flicker eliminated by [3]
 *  [5] exitPosition() no longer optimistically removes — waits for position_update WS event
 *  [6] esc() reuses a single cached DOM element instead of creating one per call
 *  [7] pingInterval cleared correctly on reconnect via ws._pingInterval
 *  [8] state.signals sorted by created_at before rendering
 *  [9] Duplicate position insertion guarded correctly using position_id
 * [10] renderTrades() debounced at 100ms
 * [11] Modal overlay close uses event delegation on document instead of per-modal binding
 * [12] compareMode added — spawns all 5 entry strategies simultaneously for comparison
 * [13] new_trade case indentation fixed — illegal break statement resolved
 * [FIX #20] loadStrategy() fetches from server first; localStorage only as offline fallback
 * [FIX #22] renderSignals() upserts by ID — no insertBefore on every render, timers no longer stutter
 * [FIX #24] entryTimerMins, exitTimerMins, signalTrailInitialSL, signalTrailInitialSLPoints added
 * [FIX #25] Settings panel: 5 fallback actions — reconnect market feed, reconnect telegram,
 *           resubscribe signals, restart backend (pm2), clear signal tracker
 */

// ── Globals ──────────────────────────────────────────────────────────────────
const API_BASE = window.location.origin;
const WS_URL = `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws`;

// ── API token (X-API-Token) — auto-attached to all /api/ POSTs ─────────────
// Stored in sessionStorage (cleared on tab close) to limit XSS persistence
// vs localStorage. Migrates any legacy localStorage value once.
const API_TOKEN_KEY = 'tradebridge_api_token';
function getApiToken() { try { return sessionStorage.getItem(API_TOKEN_KEY) || ''; } catch { return ''; } }
function setApiToken(t) { try { sessionStorage.setItem(API_TOKEN_KEY, t); } catch {} }
try {
    const legacy = localStorage.getItem(API_TOKEN_KEY);
    if (legacy && !sessionStorage.getItem(API_TOKEN_KEY)) {
        sessionStorage.setItem(API_TOKEN_KEY, legacy);
        localStorage.removeItem(API_TOKEN_KEY);
    }
} catch {}
const _origFetch = window.fetch.bind(window);
window.fetch = async (url, opts = {}) => {
    const isApiPost = typeof url === 'string' && url.includes('/api/')
        && (opts.method || 'GET').toUpperCase() !== 'GET';
    if (isApiPost) {
        const tok = getApiToken();
        opts.headers = { ...(opts.headers || {}), ...(tok ? { 'X-API-Token': tok } : {}) };
    }
    let res = await _origFetch(url, opts);
    if (res.status === 401 && isApiPost) {
        const entered = window.prompt('This action needs the API token (API_TOKEN from your .env). Enter it once — it will be saved in this browser:');
        if (entered) {
            setApiToken(entered.trim());
            opts.headers = { ...(opts.headers || {}), 'X-API-Token': entered.trim() };
            res = await _origFetch(url, opts);
        }
    }
    return res;
};

let ws = null;
let reconnectTimer = null;

const state = {
    messages: [],
    signals: [],
    trades: [],
    positions: [],
    mode: 'paper',
    lotSize: 1,
    strategy: {},
    strategies: null, // {default, NIFTY, SENSEX, EQUITY, COMMODITY} — server is source of truth
    strategyScope: 'default', // modal editing scope, one of STRATEGY_SCOPES
    tradeFilter: 'all',
    selectedDate: null,
    wsConnected: false,
    sensex_ltp: 0,
    index_ltp: {},
    stopTrading: false,
    kotakBalance: null,
};

// ── DOM Helpers ───────────────────────────────────────────────────────────────
const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => document.querySelectorAll(sel);
const esc = (str) => String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');

// ── Indian number notation (lakh/crore grouping: 1,03,869.46) ────────────────
const fmtINR = (v) => {
    const n = Number(v);
    if (!Number.isFinite(n)) return '0.00';
    return n.toLocaleString('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
};

// ── Timer tick (runs every second for countdown tags) ─────────────────────────
let timerTickInterval = null;
function startTimerTick() {
    if (timerTickInterval) return;
    timerTickInterval = setInterval(() => {
        document.querySelectorAll('.timer-tag').forEach(el => {
            const start = el.dataset.timerStart;
            const mins = parseFloat(el.dataset.timerMins || 10);
            const label = el.dataset.timerLabel || '';
            const tradeStatus = (el.dataset.tradeStatus || '').toLowerCase();
            const hideTimerStatuses = new Set(['filled', 'open', 'closed', 'cancelled', 'rejected', 'failed', 'expired']);
            if (tradeStatus && tradeStatus !== 'pending' && hideTimerStatuses.has(tradeStatus)) {
                // Keep timer visible for pending orders; hide only once trade is executed/terminal.
                el.style.display = 'none';
                return;
            }
            el.style.display = '';
            const remaining = getCountdown(start, mins);
            if (remaining === null) {
                el.textContent = `⌛ ${label}: expired`;
                el.style.opacity = '0.5';
            } else {
                el.textContent = `⏳ ${label}: ${remaining}`;
                el.style.opacity = '1';
            }
        });
    }, 1000);
}

// ── Debounced renderTrades ────────────────────────────────────────────────────
let renderTradesTimer = null;
function renderTradesDebounced() {
    clearTimeout(renderTradesTimer);
    renderTradesTimer = setTimeout(renderTrades, 150);
}

// ── Init ──────────────────────────────────────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
    loadStrategy();
    fetchInitialData();
    connectWebSocket();
    startTimerTick();
    bindEventListeners();
    fetchNSEHolidays();
    setInterval(() => {
        updateHealthBadge();
        updateOpsBadge();
        const panel = document.getElementById('health-panel');
        if (panel && panel.style.display !== 'none') renderHealthChecks();
        const ops = document.getElementById('ops-panel');
        if (ops && ops.style.display !== 'none') renderOpsChecks();
    }, 10000);

    // Runtime figures (loop lag, queue, feeds, candles, process) — cheap
    // in-memory payload, so 15 s keeps the panel honest without load.
    const pollRuntime = () => fetch(`${API_BASE}/api/status`)
        .then(r => r.ok ? r.json() : null)
        .then(d => {
            if (!d) return;
            if (d.runtime) healthState.runtime = d.runtime;
            if (typeof d.market_open === 'boolean') healthState.marketOpen = d.market_open;
            if (typeof d.feed_connected === 'boolean') healthState.feedConnected = d.feed_connected;
        })
        .catch(() => {});
    pollRuntime();
    setInterval(pollRuntime, 15000);

    // Host + security facts, refreshed by host-health.timer every 60 s.
    const pollOps = () => fetch(`${API_BASE}/api/health/ops`)
        .then(r => r.ok ? r.json() : null)
        .then(d => { opsState.data = d; opsState.fetchedAt = Date.now(); })
        .catch(() => { opsState.data = null; });
    pollOps();
    setInterval(pollOps, 30000);
    // engine-status runs sync pattern detection per book — poll it slowly,
    // the scheduler flag changes at most once a day. One immediate fetch so
    // the row is not yellow for the first minute after page load.
    const pollScheduler = () => fetch(`${API_BASE}/api/autotrender/engine-status`)
        .then(r => r.ok ? r.json() : null)
        .then(d => {
            healthState.schedulerRunning = d ? !!d.scheduler.running : null;
            healthState.schedulerEnabled = d ? !!d.scheduler.enabled : null;
            if (d) syncAtToggle(!!d.scheduler.running);
        })
        .catch(() => { healthState.schedulerRunning = null; });
    pollScheduler();
    setInterval(pollScheduler, 60000);
});

// Reflect the engine's real state on the on/off tile (and its tooltip).
function syncAtToggle(running) {
    const btn = $('#btn-at-toggle');
    if (!btn) return;
    btn.dataset.on = running ? '1' : '0';
    btn.setAttribute('aria-pressed', running ? 'true' : 'false');
    btn.title = running
        ? 'Autotrender engine: ON — tap to switch off'
        : 'Autotrender engine: OFF — tap to switch on';
}

async function toggleAutotrender() {
    const btn = $('#btn-at-toggle');
    if (!btn) return;
    const next = btn.dataset.on !== '1';
    btn.disabled = true;
    try {
        const res = await fetch(`${API_BASE}/api/autotrender/scheduler`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ enabled: next }),
        });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const d = await res.json();
        syncAtToggle(!!d.running);
        healthState.schedulerRunning = !!d.running;
        healthState.schedulerEnabled = !!d.enabled;
        toast(d.running
            ? 'Autotrender engine ON — books are being evaluated'
            : 'Autotrender engine OFF — no new auto calls', 
            d.running ? 'success' : 'warning');
    } catch (e) {
        toast(`Autotrender switch failed: ${e.message}`, 'error');
    } finally {
        btn.disabled = false;
    }
}

// ── Event Listeners ───────────────────────────────────────────────────────────
function bindEventListeners() {
    $('#btn-at-toggle')?.addEventListener('click', toggleAutotrender);
    const hamburger = $('#btn-hamburger');
    const menu = $('#header-menu');
    if (hamburger && menu) {
        hamburger.addEventListener('click', () => menu.classList.toggle('open'));
        document.addEventListener('click', (e) => {
            if (!hamburger.contains(e.target) && !menu.contains(e.target)) {
                menu.classList.remove('open');
            }
        });
    }

    $$('.mode-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            if (btn.dataset.mode === 'real') {
                $('#confirm-real-modal').style.display = 'flex';
            } else {
                setMode(btn.dataset.mode);
            }
        });
    });

    $('#btn-confirm-real')?.addEventListener('click', () => {
        const totpInput = $('#totp-real-input');
        const totp = totpInput?.value.trim() || '';
        if (totp.length !== 6 || !/^\d{6}$/.test(totp)) {
            toast('Enter a valid 6-digit TOTP code', 'warning');
            if (totpInput) totpInput.focus();
            return;
        }
        setMode('real', totp);
        $('#confirm-real-modal').style.display = 'none';
        if (totpInput) totpInput.value = '';
    });
    $('#btn-cancel-real')?.addEventListener('click', () => {
        $('#confirm-real-modal').style.display = 'none';
        const totpInput = $('#totp-real-input');
        if (totpInput) totpInput.value = '';
    });

    // Blocked mode switch modal buttons
    let _blockedSwitchTarget = 'paper';
    $('#btn-stay-real')?.addEventListener('click', () => {
        $('#blocked-mode-modal').style.display = 'none';
    });
    $('#btn-kill-and-switch')?.addEventListener('click', async () => {
        const btn = $('#btn-kill-and-switch');
        if (btn) { btn.disabled = true; btn.textContent = '⏳ Killing…'; }
        await setMode(_blockedSwitchTarget, null, true);
        $('#blocked-mode-modal').style.display = 'none';
        if (btn) { btn.disabled = false; btn.textContent = '🛑 Kill All & Switch'; }
    });
    // Expose setter so setMode() can store the target mode
    window._setBlockedSwitchTarget = (mode) => { _blockedSwitchTarget = mode; };

    $('#btn-clear')?.addEventListener('click', () => {
        // Reset modal state — no selection, confirm disabled
        document.querySelectorAll('input[name="clear-scope"]').forEach(r => r.checked = false);
        const dateRow = $('#clear-date-row');
        if (dateRow) dateRow.style.display = 'none';
        const confirmBtn = $('#btn-confirm-clear');
        if (confirmBtn) confirmBtn.disabled = true;
        const dateInput = $('#clear-date-input');
        if (dateInput) dateInput.value = '';

        // FIX: The clear-modal is incorrectly nested inside confirm-real-modal (HTML bug)
        // Move it out to body level by reparenting it
        const clearModal = $('#clear-modal');
        if (clearModal && clearModal.parentElement && clearModal.parentElement.id !== document.body.id) {
            document.body.appendChild(clearModal);
        }

        // Show modal
        if (clearModal) clearModal.style.display = 'flex';
    });

    $('#btn-kill')?.addEventListener('click', async () => {
        if (!confirm('⚠️ KILL SWITCH\n\nThis will:\n• Close ALL open positions at current price\n• Cancel ALL pending orders\n\nAre you sure?')) return;
        try {
            const res = await fetch(`${API_BASE}/api/kill`, { method: 'POST' });
            const data = await res.json();
            toast(`Killed: ${data.positions_closed} positions closed, ${data.orders_cancelled} orders cancelled`, 'warning');
            // Optimistic full repaint straight from the server — never wait on the socket echo.
            try { await fetchInitialData(); } catch { /* WS init will heal */ }
        } catch {
            toast('Kill switch failed', 'error');
        }
    });

    $('#btn-set-lots')?.addEventListener('click', setLotSize);
    $('#lot-input')?.addEventListener('keydown', (e) => { if (e.key === 'Enter') setLotSize(); });

    $('#btn-settings')?.addEventListener('click', () => {
        $('#settings-modal').style.display = 'flex';
    });
    $('#btn-close-settings')?.addEventListener('click', () => {
        $('#settings-modal').style.display = 'none';
    });

    $('#btn-kotak-login')?.addEventListener('click', kotakLogin);
    $('#btn-submit-otp')?.addEventListener('click', submitOTP);
    $('#btn-send-test')?.addEventListener('click', sendTestSignal);

    const tradeDatePicker = $('#trade-date-picker');
    if (tradeDatePicker) {
        tradeDatePicker.addEventListener('change', () => {
            if (tradeDatePicker.value) loadByDate(tradeDatePicker.value);
        });
    }
    $('#btn-load-all-trades')?.addEventListener('click', () => {
        const picker = $('#trade-date-picker');
        if (picker) picker.value = '';
        loadByDate('all');
    });

    $$('.filter-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            $$('.filter-btn').forEach(b => b.classList.remove('active'));
            btn.classList.add('active');
            state.tradeFilter = btn.dataset.filter;
            renderTrades();
        });
    });

    // [11] Modal overlay close via event delegation
    document.addEventListener('click', (e) => {
        if (e.target.classList.contains('modal-overlay')) {
            e.target.style.display = 'none';
        }
    });

    // Cancel pending order — event delegation for dynamically rendered buttons
    document.addEventListener('click', (e) => {
        const btn = e.target.closest('.btn-cancel-pending');
        if (!btn) return;
        e.stopPropagation();
        const tradeId = parseInt(btn.dataset.tradeId);
        const signalId = parseInt(btn.dataset.signalId);
        if (!tradeId) return;
        btn.disabled = true;
        btn.textContent = '⏳';
        cancelPendingOrder(tradeId, signalId);
    });

    // Tune pending order — event delegation for dynamically rendered buttons
    document.addEventListener('click', (e) => {
        const btn = e.target.closest('.btn-tune-pending');
        if (!btn) return;
        e.stopPropagation();
        openTuneModal(parseInt(btn.dataset.tradeId), parseInt(btn.dataset.signalId));
    });

    // Panel Toggle Logic
    $$('.panel-header').forEach(header => {
        header.addEventListener('click', (e) => {
            const panel = header.closest('.panel');
            if (panel) {
                panel.classList.toggle('collapsed');
            }
        });
    });

    bindStrategyModal();
    bindTuneModal();
    bindClearModal();
    bindStopTrading();
    bindFallbackActions();  // [FIX #25]
    setupMobileResizers();
}

// ── Mobile Resizers ───────────────────────────────────────────────────────────
function setupMobileResizers() {
    if (window.innerWidth > 768) return;

    $$('.panel').forEach(panel => {
        const resizer = document.createElement('div');
        resizer.className = 'panel-resizer';
        panel.appendChild(resizer);

        let startY, startHeight;

        resizer.addEventListener('touchstart', (e) => {
            startY = e.touches[0].clientY;
            startHeight = parseInt(window.getComputedStyle(panel).height, 10) || 350;
        }, { passive: true });

        resizer.addEventListener('touchmove', (e) => {
            if (panel.classList.contains('collapsed')) return;
            const newHeight = startHeight + (e.touches[0].clientY - startY);
            if (newHeight >= 150) {
                panel.style.height = `${newHeight}px`;
                panel.style.flex = 'none';
            }
        }, { passive: true });
    });
}

// ── WebSocket ─────────────────────────────────────────────────────────────────
function connectWebSocket() {
    if (ws && ws.readyState === WebSocket.OPEN) return;
    ws = new WebSocket(WS_URL);

    ws._pingInterval = setInterval(() => {
        if (ws && ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ type: 'ping' }));
        }
    }, 5000);

    ws.onopen = () => {
        state.wsConnected = true;
        updateBadge('badge-ws', true);
        updateHealthBadge();
        // First ping immediately — don't wait out the 5s interval for Heartbeat green.
        try { ws.send(JSON.stringify({ type: 'ping' })); } catch { /* will retry */ }
        if (reconnectTimer) { clearInterval(reconnectTimer); reconnectTimer = null; }
    };

    ws.onmessage = (event) => {
        try {
            handleWSMessage(JSON.parse(event.data));
        } catch (e) {
            console.error('WS parse error:', e);
        }
    };

    ws.onclose = () => {
        state.wsConnected = false;
        clearInterval(ws._pingInterval);
        updateBadge('badge-ws', false);
        updateHealthBadge();
        if (!reconnectTimer) {
            reconnectTimer = setInterval(() => {
                console.log('Reconnecting WebSocket...');
                connectWebSocket();
            }, 5000);
        }
    };

    ws.onerror = (err) => console.error('WS error:', err);
}

function handleWSMessage(msg) {
    try {
        if (!msg) return;
        if (msg.type !== 'instrument_ltp' && msg.type !== 'index_ltp') {
            console.log('WS Received:', msg.type, msg.data);
        }

        switch (msg.type) {
            case 'init':
                // Server is the source of truth — replace local state on every reconnect
                if (msg.data.trades) state.trades = msg.data.trades;
                if (msg.data.positions) state.positions = msg.data.positions;
                if (msg.data.messages) state.messages = msg.data.messages;
                if (msg.data.signals) {
                    state.signals = msg.data.signals;
                    state.signals.forEach(s => { if (s.last_ltp) s.live_ltp = s.last_ltp; });
                }
                updateStatusFromData(msg.data.status);
                if (msg.data.status?.strategies) {
                    applyStrategiesToState(msg.data.status.strategies);
                    persistStrategy();
                } else if (msg.data.strategy) {
                    applyStrategiesToState(msg.data.strategy);
                    persistStrategy();
                }
                if (msg.data.status?.stop_trading != null) {
                    state.stopTrading = msg.data.status.stop_trading;
                    updateStopTradingUI();
                }
                deriveSignalTradeStatuses();
                renderAll();
                updateHealthBadge();
                break;

            case 'new_message':
                state.messages.unshift(msg.data);
                renderMessages();
                break;

            case 'new_signal':
                console.log('Adding new signal:', msg.data);
                if (msg.data.strike && msg.data.option_type) {
                    const existingIdx = state.signals.findIndex(s =>
                        String(s.strike) === String(msg.data.strike) &&
                        String(s.option_type).toUpperCase() === String(msg.data.option_type).toUpperCase() &&
                        !['filled', 'closed', 'expired', 'replaced'].includes(s.trade_status)
                    );
                    if (existingIdx !== -1) {
                        state.signals[existingIdx].trade_status = 'replaced';
                        state.signals[existingIdx].status_note = 'Replaced by newer signal';
                    }
                }
                state.signals.unshift(msg.data);
                renderSignals();
                if (msg.data.status === 'valid') {
                    toast(`Signal: ${msg.data.index || msg.data.underlying || 'SENSEX'} ${msg.data.strike} ${msg.data.option_type} @ ${msg.data.entry_low}-${msg.data.entry_high}`, 'info');
                }
                break;

            case 'new_trade':
                if (msg.data) {
                    if (msg.data.status === 'closed') break;

                    const tradesToAdd = msg.data.compare_mode && Array.isArray(msg.data.variants)
                        ? msg.data.variants.map(v => ({ ...(v.order || {}), ...v }))
                        : [msg.data];

                    tradesToAdd.forEach(t => {
                        if (!t || t.status === 'closed') return;
                        // Guard: skip rows with no meaningful trade data — these are
                        // wrapper objects from the broadcast spread (no symbol = ghost row)
                        if (!t.trading_symbol && !t.trade_id && !t.id) return;
                        const tid = t.trade_id || t.id;
                        const idx = state.trades.findIndex(x => (x.trade_id || x.id) === tid);
                        if (idx !== -1) {
                            state.trades[idx] = { ...state.trades[idx], ...t };
                        } else {
                            state.trades.unshift(t);
                        }
                    });

                    const primaryTrade = tradesToAdd[0] || msg.data;

                    if (primaryTrade.status === 'open') {
                        const posId = primaryTrade.position_id;
                        if (posId && !state.positions.some(p => p.position_id === posId || p.id === posId)) {
                            const entryPrice = msg.data.entry_price || msg.data.fill_price;
                            if (!entryPrice) console.warn('[new_trade] No entry/fill price on trade:', primaryTrade);
                            state.positions.unshift({ ...primaryTrade, id: posId, entry_price: entryPrice || 0 });
                            renderPositions();
                        }
                        if (primaryTrade.signal_id) {
                            const sigIdx = state.signals.findIndex(s => s.id === primaryTrade.signal_id);
                            if (sigIdx !== -1) {
                                state.signals[sigIdx].trade_status = 'filled';
                                state.signals[sigIdx].status_note = `Filled @ ₹${fmtINR(msg.data.entry_price || msg.data.fill_price || 0)}`;
                                renderSignals();
                            }
                        }
                    }

                    // Pending trade — show cancel button on the signal card
                    if (primaryTrade.status === 'pending' && primaryTrade.signal_id) {
                        const sigIdx = state.signals.findIndex(s => s.id === primaryTrade.signal_id);
                        if (sigIdx !== -1) {
                            state.signals[sigIdx].trade_status = 'pending';
                            renderSignals();
                        }
                    }

                    renderTradesDebounced();
                    const tradeStatus = String(primaryTrade.status || 'pending').toLowerCase();
                    const tradeSymbol = primaryTrade.trading_symbol || msg.data.trading_symbol || '';
                    const tradeToastType = ['filled', 'open'].includes(tradeStatus)
                        ? 'success'
                        : (['rejected', 'cancelled', 'expired', 'failed'].includes(tradeStatus) ? 'warning' : 'info');
                    toast(`Trade ${tradeStatus}: ${tradeSymbol}`, tradeToastType);
                }
                break;

            case 'mode_change':
                state.mode = msg.data.new_mode;
                updateModeUI();
                toast(`Mode: ${msg.data.new_mode.toUpperCase()}`, 'warning');
                break;

            case 'order_update': {
                const upd = msg.data;
                if (upd.signal_id) {
                    const sigIdx = state.signals.findIndex(s => s.id === upd.signal_id);
                    if (sigIdx !== -1) {
                        if (upd.status) state.signals[sigIdx].trade_status = upd.status;
                        if (upd.status_note) state.signals[sigIdx].status_note = upd.status_note;
                        if (upd.min_ltp) state.signals[sigIdx].min_ltp = upd.min_ltp;
                        renderSignals();
                    }
                }
                const trdIdx = state.trades.findIndex(t => t.id === upd.id || t.trade_id === upd.id);
                if (trdIdx !== -1) {
                    state.trades[trdIdx] = { ...state.trades[trdIdx], ...upd };
                    renderTradesDebounced();
                }
                const orderStatus = String(upd.status || '').toLowerCase();
                const orderLabel = upd.trading_symbol || ('trade #' + (upd.id ?? '?'));
                if (orderStatus === 'replaced') {
                    toast(`Order replaced: ${orderLabel}`, 'info');
                } else if (orderStatus && !upd.tune) {
                    const orderToastType = ['filled', 'open'].includes(orderStatus)
                        ? 'success'
                        : (['rejected', 'cancelled', 'expired', 'failed'].includes(orderStatus) ? 'warning' : 'info');
                    const suffix = upd.status_note ? ` (${upd.status_note})` : '';
                    toast(`Order ${orderStatus}: ${orderLabel}${suffix}`, orderToastType);
                }
                break;
            }

            case 'instrument_ltp':
                healthState.lastInstrumentTick = Date.now();
                updateHealthBadge();
                if (msg.data.symbol) {
                    const incomingSymbol = msg.data.symbol.toUpperCase();
                    state.signals.forEach(s => {
                        const idxStr = (s.idx || s.index || 'SENSEX').toUpperCase().replace(/\s/g, '');
                        const suffixStr = `${s.strike}${s.option_type}`.toUpperCase().replace(/\s/g, '');
                        if (incomingSymbol.startsWith(idxStr) && incomingSymbol.endsWith(suffixStr)) {
                            s.live_ltp = msg.data.ltp;
                            const el = document.getElementById(`signal-ltp-${s.id}`);
                            if (el) el.textContent = `₹${s.live_ltp}`;
                        }
                    });
                }
                break;

            case 'index_ltp':
                healthState.lastSensexTick = Date.now();
                updateHealthBadge();
                {
                    const sym = String(msg.data.symbol || 'SENSEX').toUpperCase();
                    state.index_ltp[sym] = msg.data.ltp || 0;
                    if (sym === 'SENSEX') {
                        state.sensex_ltp = msg.data.ltp || 0;
                        document.querySelectorAll('.signal-sensex-ltp').forEach(el => {
                            el.textContent = fmtINR(state.sensex_ltp || 0);
                        });
                    }
                    document.querySelectorAll(`.signal-index-ltp[data-idx="${sym}"]`).forEach(el => {
                        el.textContent = String(state.index_ltp[sym] || 0);
                    });
                }
                break;

            case 'position_update': {
                const posIdx = state.positions.findIndex(p => p.id === msg.data.id);
                if (posIdx !== -1) {
                    state.positions[posIdx] = { ...state.positions[posIdx], ...msg.data };
                } else if (msg.data.status === 'open') {
                    state.positions.unshift(msg.data);
                }
                renderPositions();
                const pStatus = String(msg.data.status || '').toLowerCase();
                if (['closed', 'cancelled', 'rejected', 'failed'].includes(pStatus)) {
                    const sym = msg.data.trading_symbol || msg.data.symbol || ('position #' + (msg.data.id ?? '?'));
                    const pnl = msg.data.pnl != null ? ` | PnL: ₹${fmtINR(msg.data.pnl)}` : '';
                    const pType = pStatus === 'closed' ? 'info' : 'warning';
                    toast(`Position ${pStatus}: ${sym}${pnl}`, pType);
                }
                break;
            }

            case 'settings_update':
                if (msg.data.lot_size != null) {
                    state.lotSize = msg.data.lot_size;
                    const lotInput = $('#lot-input');
                    if (lotInput) lotInput.value = msg.data.lot_size;
                    toast(`Lot size updated to ${msg.data.lot_size}`, 'info');
                }
                if (msg.data.strategies) {
                    applyStrategiesToState(msg.data.strategies);
                    persistStrategy();
                    const scope = STRATEGY_SCOPES.includes(msg.data.scope) ? msg.data.scope : currentScope();
                    const s = scopeConfig(scope);
                    toast(`${scopeLabel(scope)} strategy updated: ${s.lots || 1} lot(s) | Bounce: ${s.bouncePoints || 5}pts${bufLabel}`, 'info');
                } else if (msg.data.strategy) {
                    applyStrategiesToState(msg.data.strategy);
                    persistStrategy();
                    const s = scopeConfig(currentScope());
                    const bufLabel = s.bufferEnabled ? ` | Buffer: +/-${s.bufferPoints || 2}` : '';
                    toast(`Strategy updated: ${s.lots || 1} lot(s) | Bounce: ${s.bouncePoints || 5}pts${bufLabel}`, 'info');
                }
                break;

            case 'stop_trading_update':
                state.stopTrading = !!msg.data.enabled;
                updateStopTradingUI();
                toast(state.stopTrading ? '⏸ Trading STOPPED — signals ignored' : '▶ Trading RESUMED', state.stopTrading ? 'warning' : 'success');
                break;

            case 'autotrender_update':
                healthState.schedulerRunning = !!msg.data.running;
                healthState.schedulerEnabled = !!msg.data.enabled;
                syncAtToggle(!!msg.data.running);
                break;

            case 'order_alert': {
                const level = msg.data.level || 'info';
                const alertMsg = msg.data.message || 'Order alert';
                const typeMap = { error: 'error', warning: 'warning', success: 'success', info: 'info' };
                toast(alertMsg, typeMap[level] || 'info');
                break;
            }

            case 'pong':
                healthState.lastPong = Date.now();
                // Repaint now — don't wait for the 10s badge timer.
                updateHealthBadge();
                if (document.getElementById('health-panel')?.style.display === 'block') renderHealthChecks();
                break;

            default:
                console.log('Unknown WS message:', msg);
        }
    } catch (err) {
        console.error('Error handling WS message:', err, msg);
    }
}

// ── REST API Calls ────────────────────────────────────────────────────────────
async function fetchInitialData() {
    try {
        const today = new Date().toLocaleDateString('en-CA');
        const [statusRes, msgsRes, sigsRes, tradesRes, posRes] = await Promise.all([
            fetch(`${API_BASE}/api/status`),
            fetch(`${API_BASE}/api/messages?date=${today}&limit=200`),
            fetch(`${API_BASE}/api/signals?date=${today}&limit=200`),
            fetch(`${API_BASE}/api/trades?date=${today}&limit=200`),
            fetch(`${API_BASE}/api/positions?status=`),
        ]);

        if (statusRes.ok) {
            const status = await statusRes.json();
            updateStatusFromData(status);
            if (status.lot_size) {
                const lotInput = $('#lot-input');
                if (lotInput) lotInput.value = status.lot_size;
            }
            if (status.strategies) {
                applyStrategiesToState(status.strategies);
                persistStrategy();
            } else if (status.strategy) {
                applyStrategiesToState(status.strategy);
                persistStrategy();
            }
            if (status.stop_trading != null) {
                state.stopTrading = status.stop_trading;
                updateStopTradingUI();
            }
        }
        if (msgsRes.ok) state.messages = await msgsRes.json();
        if (sigsRes.ok) {
            state.signals = await sigsRes.json();
            state.signals.forEach(s => { if (s.last_ltp) s.live_ltp = s.last_ltp; });
        }
        if (tradesRes.ok) state.trades = await tradesRes.json();
        deriveSignalTradeStatuses();

        if (!state.selectedDate) {
            state.selectedDate = today;
            const picker = $('#trade-date-picker');
            if (picker) picker.value = today;
        }
        if (posRes.ok) state.positions = await posRes.json();

        renderAll();
        updateHealthBadge();
    } catch (e) {
        console.error('Failed to fetch initial data:', e);
    }
}

async function setMode(mode, totp = null, force = false) {
    try {
        const body = { mode, force };
        if (totp) body.totp = totp;
        const res = await fetch(`${API_BASE}/api/mode`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(body),
        });
        const data = await res.json();
        if (data.status === 'ok') {
            state.mode = mode;
            updateModeUI();
            toast(`Switched to ${mode.toUpperCase()} mode`, mode === 'real' ? 'warning' : 'success');
        } else if (data.status === 'blocked') {
            // Show blocked modal with trade counts
            const msg = `You have <strong>${data.open_positions}</strong> open position(s) and <strong>${data.pending_orders}</strong> pending order(s) in Real mode.`;
            const msgEl = $('#blocked-mode-msg');
            if (msgEl) msgEl.innerHTML = msg;
            window._setBlockedSwitchTarget(mode);
            $('#blocked-mode-modal').style.display = 'flex';
        } else {
            toast(data.message || 'Failed to switch mode', 'error');
        }
    } catch { toast('Failed to switch mode', 'error'); }
}

async function kotakLogin() {
    try {
        const res = await fetch(`${API_BASE}/api/auth/login`, { method: 'POST' });
        const data = await res.json();
        if (data.status === 'ok') {
            $('#otp-row').style.display = 'none';
            $('#kotak-auth-status').textContent = '✅ Authenticated';
            updateBadge('badge-kotak', true);
            toast('Kotak Neo authenticated automatically!', 'success');
        } else {
            $('#kotak-auth-status').textContent = `Error: ${data.message}`;
            toast(data.message, 'error');
        }
    } catch { toast('Login failed', 'error'); }
}

async function submitOTP() {
    const otp = $('#otp-input').value.trim();
    try {
        const res = await fetch(`${API_BASE}/api/auth/2fa`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ otp: otp || null }),
        });
        const data = await res.json();
        if (data.status === 'ok') {
            $('#otp-row').style.display = 'none';
            $('#kotak-auth-status').textContent = '✅ Authenticated';
            updateBadge('badge-kotak', true);
            toast('Kotak Neo authenticated!', 'success');
        } else { toast(data.message, 'error'); }
    } catch { toast('2FA failed', 'error'); }
}

async function sendTestSignal() {
    const text = $('#test-signal-input').value.trim();
    if (!text) return toast('Enter a signal message', 'warning');
    try {
        const res = await fetch(`${API_BASE}/api/test-signal`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ text, sender: 'Test' }),
        });
        const result = await res.json();
        if (result.signal?.status === 'valid') {
            toast('Test signal sent and validated!', 'success');
            // Optimistic repaint so the card appears without waiting on the socket echo.
            try { await fetchInitialData(); } catch { /* WS will heal */ }
        } else if (result.signal?.status === 'ignored') {
            toast(`Signal ignored: ${result.signal.reason}`, 'warning');
        } else {
            toast('Test signal sent', 'success');
        }
        $('#test-signal-input').value = '';
    } catch { toast('Failed to send test', 'error'); }
}

// Convergence guard: optimistic repaints use confirmed server responses, and
// every later push/fetch overwrites them (last-write-wins). The only window
// for divergence is a dead socket + a concurrent change — which heals on the
// next reconnect (server init replaces full state). As a backstop, verify
// once from the server after mutations made while offline.
function scheduleVerifyOnDeadSocket() {
    setTimeout(() => {
        if (!state.wsConnected) {
            fetchInitialData().catch(() => { /* WS init will heal */ });
        }
    }, 8000);
}

async function exitPosition(positionId) {
    try {
        const res = await fetch(`${API_BASE}/api/positions/${positionId}/exit`, { method: 'POST' });
        const data = await res.json();
        if (data.status === 'closed') {
            // Optimistic repaint from the response — never wait on the socket echo.
            const pIdx = state.positions.findIndex(p => (p.id || p.position_id) === positionId);
            if (pIdx !== -1) {
                state.positions[pIdx] = { ...state.positions[pIdx], status: 'closed',
                    pnl: data.pnl ?? state.positions[pIdx].pnl,
                    exit_price: data.exit_price ?? state.positions[pIdx].current_price,
                    exit_reason: data.exit_reason || 'manual' };
                renderPositions();
            }
            toast(`Position closed${data.pnl != null ? ` | PnL: ₹${fmtINR(data.pnl)}` : ''}`, 'info');
            scheduleVerifyOnDeadSocket();
        } else if (data.status === 'ok') {
            toast('Exit submitted — awaiting confirmation', 'info');
        } else {
            toast(data.message || 'Failed to exit position', 'error');
        }
    } catch { toast('Exit failed', 'error'); }
}

// Manual SL edit from the open-position card: tap the SL value to snap it
// to LTP−1, or use the −/+ steppers (step 1, or 5 when LTP ≥ 1000).
// Repaints only on the confirmed response — never optimistically.
function slControlHTML(p) {
    const snapBadge = p.sl_mode === 'snap_levels'
        ? ` <span class="snap-level-badge">${getSnapLevelLabel(p)}</span>` : '';
    return `<span class="sl-stepper" data-sl-for="${p.id}">`
        + `<button class="sl-step" onclick="nudgePositionSL(${p.id},-1)" title="Lower SL">−</button>`
        + `<span class="sl-tag sl-tap" onclick="snapPositionSL(${p.id})" title="Tap: set SL to LTP−1">SL: ₹${fmtINR(p.trailing_sl || 0)}${snapBadge}</span>`
        + `<button class="sl-step" onclick="nudgePositionSL(${p.id},1)" title="Raise SL">+</button></span>`;
}

async function snapPositionSL(positionId) {
    const p = state.positions.find(x => x.id === positionId);
    if (!p) return;
    const ltp = p.current_price || 0;
    if (!(ltp > 0)) { toast('No live price — cannot snap SL', 'warning'); return; }
    await savePositionSL(positionId, Math.round((ltp - 1) * 100) / 100);
}

async function nudgePositionSL(positionId, dir) {
    const p = state.positions.find(x => x.id === positionId);
    if (!p) return;
    const step = (p.current_price || 0) >= 1000 ? 5 : 1;
    await savePositionSL(positionId, Math.round(((p.trailing_sl || 0) + dir * step) * 100) / 100);
}

async function savePositionSL(positionId, value) {
    if (!(value > 0)) { toast('SL must be above 0', 'error'); return; }
    try {
        const res = await fetch(`${API_BASE}/api/positions/${positionId}/stop-loss`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ stop_loss: value }),
        });
        const data = await res.json();
        if (data.status === 'ok') {
            const idx = state.positions.findIndex(x => x.id === positionId);
            if (idx !== -1) {
                state.positions[idx] = { ...state.positions[idx], trailing_sl: data.trailing_sl ?? value };
                renderPositions();
            }
            toast(`SL → ₹${fmtINR(data.trailing_sl ?? value)}`, 'info');
            scheduleVerifyOnDeadSocket();
        } else {
            toast(data.message || 'SL update failed', 'error');
        }
    } catch { toast('SL update failed', 'error'); }
}

async function cancelPendingOrder(tradeId, signalId) {
    try {
        const res = await fetch(`${API_BASE}/api/orders/${tradeId}/cancel`, { method: 'POST' });
        const data = await res.json();
        if (data.status === 'ok') {
            toast(`Cancelled: ${data.trading_symbol || 'pending order'}`, 'info');
            // Update local signal + trade state immediately (WS broadcast will also arrive)
            if (signalId) {
                const sigIdx = state.signals.findIndex(s => s.id === signalId);
                if (sigIdx !== -1) {
                    state.signals[sigIdx].trade_status = 'cancelled';
                    state.signals[sigIdx].status_note = 'Cancelled by user';
                    renderSignals();
                }
            }
            const trdIdx = state.trades.findIndex(t => (t.trade_id || t.id) === tradeId);
            if (trdIdx !== -1) {
                state.trades[trdIdx] = { ...state.trades[trdIdx], status: 'cancelled' };
                renderTradesDebounced();
            }
            scheduleVerifyOnDeadSocket();
        } else if (data.status === 'already_done') {
            // Order already filled/expired/cancelled — update UI to actual status
            // so the timer stops and cancel button disappears
            toast(`${data.trading_symbol || 'Order'}: ${data.message}`, 'warning');
            if (signalId) {
                const sigIdx = state.signals.findIndex(s => s.id === signalId);
                if (sigIdx !== -1) {
                    state.signals[sigIdx].trade_status = data.actual_status || 'cancelled';
                    state.signals[sigIdx].status_note = data.message || `Already ${data.actual_status}`;
                    renderSignals();
                }
            }
        } else {
            // Real failure (not a confirmed state): NEVER paint a final status.
            // The order may still be live — say so, restore the button for
            // retry, and verify from the server.
            toast(data.message || 'Cancel failed — order may still be live, verifying', 'error');
            document.querySelectorAll(`.btn-cancel-pending[data-trade-id="${tradeId}"]`).forEach(b => {
                b.disabled = false;
                b.textContent = '✕ Cancel';
            });
            scheduleVerifyOnDeadSocket();
            try { await fetchInitialData(); } catch { /* WS will heal */ }
        }
    } catch {
        // Network failure: state unknown — never claim cancelled. Restore for
        // retry and verify; the next server contact paints the truth.
        toast('Cancel request failed — order may still be live, verifying', 'error');
        document.querySelectorAll(`.btn-cancel-pending[data-trade-id="${tradeId}"]`).forEach(b => {
            b.disabled = false;
            b.textContent = '✕ Cancel';
        });
        scheduleVerifyOnDeadSocket();
        try { await fetchInitialData(); } catch { /* WS will heal */ }
    }
}

async function setLotSize() {
    const lots = parseInt($('#lot-input').value);
    if (!lots || lots < 1) return toast('Lot size must be at least 1', 'warning');
    try {
        const res = await fetch(`${API_BASE}/api/settings/lot-size`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ lots }),
        });
        const data = await res.json();
        if (data.status === 'ok') {
            state.lotSize = data.lot_size;
            toast(`Lot size set to ${data.lot_size}`, 'success');
        } else {
            // Revert the input — screen never shows an unconfirmed size.
            $('#lot-input').value = state.lotSize;
            toast(data.message || 'Failed to set lot size', 'error');
        }
    } catch {
        $('#lot-input').value = state.lotSize;
        toast('Failed to set lot size — reverted', 'error');
    }
}

// ── Fallback Actions [FIX #25] ────────────────────────────────────────────────
function setFallbackBtnState(btn, loading, label) {
    if (!btn) return;
    btn.disabled = loading;
    btn.textContent = loading ? '⏳ Working…' : label;
}

async function reconnectMarketFeed() {
    const btn = $('#btn-reconnect-market-feed');
    setFallbackBtnState(btn, true, '🔌 Reconnect Market Feed');
    try {
        const res = await fetch(`${API_BASE}/api/reconnect-market-feed`, { method: 'POST' });
        const data = await res.json();
        if (data.status === 'ok') {
            toast(`✅ ${data.message}`, 'success');
        } else {
            toast(`❌ ${data.message}`, 'error');
        }
    } catch {
        toast('Market feed reconnect request failed', 'error');
    } finally {
        setFallbackBtnState(btn, false, '🔌 Reconnect Market Feed');
    }
}

async function reconnectTelegram() {
    const btn = $('#btn-reconnect-telegram');
    setFallbackBtnState(btn, true, '📡 Reconnect Telegram');
    try {
        const res = await fetch(`${API_BASE}/api/reconnect-telegram`, { method: 'POST' });
        const data = await res.json();
        if (data.status === 'ok') {
            toast(`✅ ${data.message}`, 'success');
        } else {
            toast(`❌ ${data.message}`, 'error');
        }
    } catch {
        toast('Telegram reconnect request failed', 'error');
    } finally {
        setFallbackBtnState(btn, false, '📡 Reconnect Telegram');
    }
}

async function resubscribeSignals() {
    const btn = $('#btn-resubscribe-signals');
    setFallbackBtnState(btn, true, '🔔 Re-subscribe Signals');
    try {
        const res = await fetch(`${API_BASE}/api/resubscribe-signals`, { method: 'POST' });
        const data = await res.json();
        if (data.status === 'ok') {
            toast(`✅ ${data.message}`, 'success');
        } else {
            toast(`❌ ${data.message}`, 'error');
        }
    } catch {
        toast('Re-subscribe request failed', 'error');
    } finally {
        setFallbackBtnState(btn, false, '🔔 Re-subscribe Signals');
    }
}

async function restartBackend() {
    if (!confirm(
        '⚠️ Restart Backend\n\n' +
        'This will run: pm2 restart kotak-trader\n\n' +
        '• Expect ~10 seconds of downtime\n' +
        '• Open positions will resume being managed after restart\n' +
        '• The page will reconnect automatically\n\n' +
        'Continue?'
    )) return;

    const btn = $('#btn-restart-backend');
    setFallbackBtnState(btn, true, '🔄 Restart Backend');
    try {
        const res = await fetch(`${API_BASE}/api/restart-backend`, { method: 'POST' });
        const data = await res.json();
        toast(`🔄 ${data.message}`, 'warning');
        // Close settings modal — it'll reopen cleanly after reconnect
        $('#settings-modal').style.display = 'none';
    } catch {
        // Expected — server may go down before responding
        toast('🔄 Backend restarting… reconnecting shortly', 'warning');
        $('#settings-modal').style.display = 'none';
    } finally {
        // Re-enable after a delay (server will be back up by then)
        setTimeout(() => setFallbackBtnState(btn, false, '🔄 Restart Backend'), 15000);
    }
}

async function clearSignalTracker() {
    if (!confirm(
        '⚠️ Clear Signal Tracker\n\n' +
        'This resets _processed_signals in TradeManager.\n\n' +
        'Use this if valid signals are being blocked as duplicates.\n' +
        'After clearing, the same strike/option can re-enter immediately.\n\n' +
        'Continue?'
    )) return;

    const btn = $('#btn-clear-signal-tracker');
    setFallbackBtnState(btn, true, '🧹 Clear Signal Tracker');
    try {
        const res = await fetch(`${API_BASE}/api/clear-signal-tracker`, { method: 'POST' });
        const data = await res.json();
        if (data.status === 'ok') {
            toast(`✅ ${data.message}`, 'success');
        } else {
            toast(`❌ ${data.message}`, 'error');
        }
    } catch {
        toast('Signal tracker clear request failed', 'error');
    } finally {
        setFallbackBtnState(btn, false, '🧹 Clear Signal Tracker');
    }
}

function bindFallbackActions() {
    $('#btn-reconnect-market-feed')?.addEventListener('click', reconnectMarketFeed);
    $('#btn-reconnect-telegram')?.addEventListener('click', reconnectTelegram);
    $('#btn-resubscribe-signals')?.addEventListener('click', resubscribeSignals);
    $('#btn-restart-backend')?.addEventListener('click', restartBackend);
    $('#btn-clear-signal-tracker')?.addEventListener('click', clearSignalTracker);
}

// ── Rendering ─────────────────────────────────────────────────────────────────
async function loadByDate(date) {
    try {
        const dateParam = date === 'all' ? 'all' : date;
        const [msgsRes, sigsRes, tradesRes, posRes] = await Promise.all([
            fetch(`${API_BASE}/api/messages?date=${dateParam}&limit=200`),
            fetch(`${API_BASE}/api/signals?date=${dateParam}&limit=200`),
            fetch(`${API_BASE}/api/trades?date=${dateParam}&limit=500`),
            fetch(`${API_BASE}/api/positions?status=&date=${dateParam === 'all' ? '' : dateParam}`),
        ]);
        if (msgsRes.ok) state.messages = await msgsRes.json();
        if (sigsRes.ok) {
            state.signals = await sigsRes.json();
            state.signals.forEach(s => { if (s.last_ltp) s.live_ltp = s.last_ltp; });
        }
        if (tradesRes.ok) state.trades = await tradesRes.json();
        if (posRes.ok) state.positions = await posRes.json();
        // Derive AFTER both signals and trades are loaded
        deriveSignalTradeStatuses();
        state.selectedDate = date;
        renderMessages();
        renderSignals();
        renderPositions();
        renderTrades();
        toast(`Showing data for: ${date === 'all' ? 'all time' : date}`, 'info');
    } catch { toast('Failed to load data', 'error'); }
}

// ── Derive frontend-only signal states after load/refresh ─────────────────────
/**
 * trade_status is never persisted to DB — it's set by live WS events.
 * After a refresh those events are gone, so we re-derive from available data.
 *
 * Rules:
 *  1. Cross-reference state.trades to find the most recent trade for each signal
 *     and map its status → signal trade_status. This ensures a signal with a
 *     pending/filled/stopped trade correctly hides its countdown timer on load
 *     without needing to wait for a WS event.
 *  2. Mark older signals for the same strike+option_type as 'replaced'.
 */
function deriveSignalTradeStatuses() {
    // Step 1: build signal_id → most recent trade status from state.trades
    // Trades arrive newest-first (DESC by id), so first match per signal_id wins
    const sigTradeStatus = {};
    state.trades.forEach(t => {
        const sid = t.signal_id;
        if (!sid) return;
        if (sigTradeStatus[sid] !== undefined) return; // already have the newest
        sigTradeStatus[sid] = t.status || '';
    });

    // Map trade statuses → signal trade_status labels
    // [FIX #30] Added 'pending' mapping so cancel button shows on page reload
    const TRADE_TO_SIGNAL = {
        'pending': 'pending',
        'filled': 'filled',
        'open': 'filled',
        'closed': 'closed',
        'expired': 'expired',
        'replaced': 'replaced',
        'cancelled': 'cancelled',
        'stopped': 'stopped',
        'ignored': 'ignored',
        'failed': 'failed',
    };

    state.signals.forEach(s => {
        if (s.trade_status) return; // already set by a live WS event — keep it
        const mapped = TRADE_TO_SIGNAL[sigTradeStatus[s.id]];
        if (mapped) s.trade_status = mapped;
    });

    // Step 2: mark older signals with same strike+option_type as replaced
    const groups = {};
    state.signals.forEach(s => {
        if (s.status !== 'valid') return;
        const key = `${String(s.strike).toUpperCase()}_${String(s.option_type).toUpperCase()}`;
        if (!groups[key]) groups[key] = [];
        groups[key].push(s);
    });

    Object.values(groups).forEach(group => {
        if (group.length < 2) return;
        group.sort((a, b) => (a.id || 0) - (b.id || 0));
        const TERMINAL = ['filled', 'closed', 'expired', 'replaced', 'pending', 'ignored', 'stopped', 'cancelled'];
        group.slice(0, -1).forEach(s => {
            if (!TERMINAL.includes(s.trade_status || '')) {
                s.trade_status = 'replaced';
                s.status_note = 'Replaced by newer signal';
            }
        });
    });
}


// ── Health Monitor ──────────────────────────────────────────────────────────
const healthState = {
    lastPong: null,
    lastSensexTick: null,
    lastInstrumentTick: null,
    marketFeed: false,
    telegram: false,
    kotak: false,
    feedFreshness: null,
    feedConnected: null,
    schedulerRunning: null,
    schedulerEnabled: null,
    marketOpen: null,
    runtime: null,
};

// Host + security facts from /api/health/ops (written by host-health.timer).
const opsState = { data: null, fetchedAt: 0 };

// NSE holidays fetched from Upstox — cached for the session
let _nseHolidays = null;
async function fetchNSEHolidays() {
    try {
        const res = await fetch('https://api.upstox.com/v2/market/holidays');
        const data = await res.json();
        if (data.status === 'success') {
            _nseHolidays = new Set(
                data.data
                    .filter(h => h.holiday_type === 'TRADING_HOLIDAY' && h.closed_exchanges.includes('NSE'))
                    .map(h => h.date)
            );
            console.log('NSE holidays loaded:', _nseHolidays.size);
        }
    } catch (e) {
        console.warn('Could not fetch NSE holidays:', e);
    }
}

function isMarketHours() {
    const now = new Date();
    const ist = new Date(now.toLocaleString('en-US', { timeZone: 'Asia/Kolkata' }));
    const day = ist.getDay(); // 0=Sun, 6=Sat
    if (day === 0 || day === 6) return false;
    const todayStr = ist.toLocaleDateString('en-CA'); // YYYY-MM-DD
    if (_nseHolidays && _nseHolidays.has(todayStr)) return false;
    const mins = ist.getHours() * 60 + ist.getMinutes();
    return mins >= 540 && mins <= 935; // 9:00 to 15:35
}

function toggleHealthPanel() {
    const panel = document.getElementById('health-panel');
    const other = document.getElementById('ops-panel');
    panel.style.display = panel.style.display === 'none' ? 'block' : 'none';
    if (panel.style.display === 'block') {
        if (other) other.style.display = 'none';
        renderHealthChecks();
    }
}

function getHealthChecks() {
    const now = Date.now();
    const inMarket = isMarketHours();
    const todayStr = new Date().toLocaleDateString('en-CA', { timeZone: 'Asia/Kolkata' });
    const checks = [];

    // 1. WebSocket
    checks.push({
        label: 'WebSocket',
        ok: state.wsConnected,
        warn: false,
        detail: state.wsConnected ? 'Connected' : 'Disconnected — reconnecting',
    });

    // 2. Telegram
    checks.push({
        label: 'Telegram',
        ok: healthState.telegram,
        warn: false,
        detail: healthState.telegram ? 'Running' : 'Not connected',
    });

    // 3. Kotak Neo
    checks.push({
        label: 'Kotak Neo',
        ok: healthState.kotak,
        warn: false,
        detail: healthState.kotak ? 'Authenticated' : 'Not authenticated',
    });

    // 4. Market Feed — reports the actual Kotak socket, not the feed task.
    // is_running stays true across nightly disconnects, so "Running" used
    // to be a lie; feed_connected asks the websocket itself.
    const conn = healthState.feedConnected;
    const connKnown = conn !== null && conn !== undefined;
    checks.push({
        label: 'Market Feed',
        ok: (connKnown ? conn : healthState.marketFeed) || !inMarket,
        warn: !inMarket && !(connKnown ? conn : healthState.marketFeed),
        detail: connKnown
            ? (conn ? 'Socket open'
                : (inMarket ? 'SOCKET DOWN — task up, no Kotak connection'
                            : 'Socket closed (market off) — task up'))
            : (healthState.marketFeed ? 'Task up — socket state unknown'
                                      : (inMarket ? 'Feed task DOWN'
                                                  : 'Off — outside market hours')),
    });

    // 5. Feed freshness — ALL subscribed books (was SENSEX-only).
    // stale = ticked then went silent (real feed death, e.g. Nov 2-3);
    // never_ticked = pre-open / fresh restart, so it can only ever be
    // informational — it must not paint the panel red at 9:00.
    const ff = healthState.feedFreshness;
    if (ff && typeof ff.stale_count !== 'undefined') {
        // Prefer the backend session; fall back to the browser clock only for
        // payloads that predate the field. isMarketHours() opens at 09:00, so
        // it called yesterday's tape "silent" for 15 minutes every morning.
        const live = (typeof healthState.marketOpen === 'boolean')
            ? healthState.marketOpen : inMarket;
        const pending = ff.never_ticked_count || 0;
        const legs = ff.leg_stale_count || 0;
        const frozen = ff.frozen_count || 0;
        const notes = [];
        if (legs) notes.push(`${legs} option leg${legs === 1 ? '' : 's'} quiet`);
        if (frozen) notes.push(`${frozen} FROZEN — price not advancing`);
        const tail = notes.length ? ` · ${notes.join(' · ')}` : '';
        const ffWarn = live && ff.stale_count > 0;
        checks.push({
            label: 'Feed Freshness',
            ok: ff.stale_count === 0 || !live,
            // Outside hours every book is silent by definition; warning there
            // painted the header yellow every evening. Only a live session
            // with silent books is actionable.
            warn: ffWarn || (live && frozen > 0),
            detail: ff.stale_count > 0
                ? (!live
                    ? `Closed — ${ff.stale_count} silent since last print${tail}`
                    : `${ff.stale_count} BOOKS WENT SILENT: ` +
                      `${(ff.stale_symbols || []).join(', ')}${tail}`)
                : (live
                    ? `All books live — worst ${ff.worst_age_secs}s` +
                      (pending ? ` · ${pending} awaiting first tick` : '') + tail
                    : `Outside market hours${pending
                        ? ` — ${pending} not subscribed yet` : ''}${tail}`),
        });
    } else {
        const sensexAge = healthState.lastSensexTick ? Math.floor((now - healthState.lastSensexTick) / 1000) : null;
        const sensexOk = sensexAge !== null && sensexAge < 60;
        checks.push({
            label: 'SENSEX Feed',
            ok: sensexOk || !inMarket,
            // A closed market is not a fault: keep the tile neutral after
            // hours, or the header stays yellow every evening for nothing.
            warn: false,
            detail: sensexWarn
                ? 'Outside market hours'
                : (sensexAge === null ? 'No tick received yet' : (sensexOk ? `Live — last tick ${sensexAge}s ago` : `Stale — ${sensexAge}s ago`)),
        });
    }

    // 6. Instrument LTP
    // 'filled' stays tracked: it is stamped locally the moment an order fills
    // (and never persisted), so excluding it dropped every open position from
    // the row and read "No active signals to track" while a held leg's tape was
    // the thing the SL/targets actually depend on. Only terminal states end it.
    const activeSignals = state.signals.filter(s =>
        s.status === 'valid' &&
        !['closed', 'expired', 'replaced', 'cancelled', 'stopped'].includes(s.trade_status || '')
    );
    const instrAge = healthState.lastInstrumentTick ? Math.floor((now - healthState.lastInstrumentTick) / 1000) : null;
    const instrOk = instrAge !== null && instrAge < 60;
    const noSignals = activeSignals.length === 0;
    // Missing legs only matter while the market runs; after hours the tile is
    // informational, so it must not keep the header yellow all evening.
    const instrWarn = inMarket && noSignals;
    checks.push({
        label: 'Instrument LTP',
        ok: instrOk || !inMarket || instrWarn,
        warn: instrWarn,
        detail: !inMarket
            ? 'Outside market hours'
            : (noSignals ? 'No active signals to track'
                : (instrAge === null ? 'No tick yet'
                    : (instrOk ? `Live — last tick ${instrAge}s ago` : `Stale — ${instrAge}s ago`))),
    });

    // 7. WS Heartbeat — client pings every 5s. Background tabs throttle
    // setInterval to ~1/min, so pong age is not a failure signal there:
    // 20s when visible (4 missed pings), 120s when hidden.
    const pongAge = healthState.lastPong ? Math.floor((now - healthState.lastPong) / 1000) : null;
    const pongOk = pongAge !== null && pongAge < (document.hidden ? 120 : 20);
    checks.push({
        label: 'WS Heartbeat',
        ok: pongOk,
        warn: false,
        detail: pongAge === null ? 'No pong yet' : (pongOk ? `OK — last pong ${pongAge}s ago` : `Silent for ${pongAge}s`),
    });

    // 8. Signal feed today
    const todaySignals = state.signals.filter(s => (s.created_at || s.timestamp || '').slice(0, 10) === todayStr);
    checks.push({
        label: 'Signal Feed',
        ok: todaySignals.length > 0,
        warn: todaySignals.length === 0 && !inMarket,
        detail: todaySignals.length > 0
            ? `${todaySignals.length} signal(s) today — last at ${formatTime(todaySignals[0].created_at || todaySignals[0].timestamp)}`
            : (inMarket ? 'No signals received today' : 'No signals yet today'),
    });

    // 9. Trade activity today — was a dead gauge (ok hardcoded true)
    const todayTrades = state.trades.filter(t => (t.created_at || t.fill_time || '').slice(0, 10) === todayStr);
    const quietDay = todaySignals.length === 0 && todayTrades.length === 0;
    checks.push({
        label: 'Trade Activity',
        ok: todayTrades.length > 0 || !inMarket,
        warn: todayTrades.length === 0 && inMarket,
        detail: todayTrades.length > 0
            ? `${todayTrades.length} trade(s) today — last at ${formatTime(todayTrades[0].created_at || todayTrades[0].fill_time)}`
            : (inMarket ? 'No trades during market hours' : (quietDay ? 'Quiet day — no signals or trades' : 'No trades today')),
    });

    // 9b. Engine scheduler — a dead loop means zero fires with every
    // other bulb calm; nothing else on this panel detects it. A deliberate
    // OFF from the dashboard switch is a setting, not a fault: it must not
    // paint the panel red, or the switch would look like a bug.
    const schedKnown = healthState.schedulerRunning !== null
        && healthState.schedulerRunning !== undefined;
    const schedOffByUser = schedKnown && !healthState.schedulerRunning
        && healthState.schedulerEnabled === false;
    checks.push({
        label: 'Engine Scheduler',
        ok: healthState.schedulerRunning === true || schedOffByUser,
        warn: !schedKnown,
        detail: !schedKnown
            ? 'Status not fetched yet'
            : (healthState.schedulerRunning
                ? 'Running'
                : (schedOffByUser
                    ? 'Off — switched off from the dashboard'
                    : 'NOT RUNNING — no books being evaluated')),
    });

    // 10. Stop Trading flag
    checks.push({
        label: 'Trading Active',
        ok: !state.stopTrading,
        warn: !!state.stopTrading,
        detail: state.stopTrading ? 'Stop trading is ON — no new orders will be placed' : 'Enabled',
    });

    // 11-15. Engine runtime — the rows /api/health cannot give you, because
    // a wedged event loop still answers that endpoint, just late.
    checks.push(...getRuntimeChecks());
    return checks;
}

function getRuntimeChecks() {
    const rt = healthState.runtime;
    const checks = [];
    const inSession = healthState.marketOpen === true;

    // Event loop lag
    const loop = rt && rt.loop;
    if (!loop || !loop.samples) {
        checks.push({ label: 'Event Loop', ok: false, warn: true, severity: 'warn',
            detail: 'No samples yet — waiting for the 1s sampler' });
    } else {
        // Severity from max, not p99: p99 of a 60-sample window discards a
        // single 1 s hang, which is exactly the stall we need to see.
        const sev = loop.max_ms >= 1000 ? 'crit' : loop.max_ms >= 250 ? 'warn' : 'ok';
        checks.push({
            label: 'Event Loop', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: `max ${loop.max_ms} ms · p99 ${loop.p99_ms} ms · p50 ${loop.p50_ms} ms (60s)`,
        });
    }

    // Tick queue
    const tq = rt && rt.tick_queue;
    if (!tq || tq.error) {
        checks.push({ label: 'Tick Pipeline', ok: false, warn: true, severity: 'warn',
            detail: 'Queue stats unavailable' });
    } else {
        const pct = tq.max ? (tq.depth / tq.max * 100) : 0;
        const sev = tq.drops_total > 0 ? 'crit' : pct >= 80 ? 'warn' : 'ok';
        checks.push({
            label: 'Tick Pipeline', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: `${tq.depth}/${tq.max} queued (${pct.toFixed(0)}%) · ${tq.drops_total} dropped`,
        });
    }

    // Order feed liveness
    const of = rt && rt.order_feed;
    if (!of || of.error) {
        checks.push({ label: 'Order Feed', ok: false, warn: true, severity: 'warn',
            detail: 'Order-feed stats unavailable' });
    } else {
        const reconn = of.reconnects_1h || 0;
        let sev, detail;
        if (of.connected) {
            sev = reconn > 4 ? 'warn' : 'ok';
            detail = `Connected ${fmtAge(of.connect_age_secs)} · ${reconn} reconnect(s)/h`
                + ` · ${of.msgs || 0} msgs`;
        } else {
            // The feed is deliberately paused outside exchange hours; that is
            // the expected state, not a fault. Only a session-time drop is red.
            sev = inSession ? 'crit' : 'ok';
            detail = inSession
                ? 'DISCONNECTED during market hours'
                : 'Paused — market closed (expected)';
        }
        if (of.last_close_code != null || of.last_close_reason) {
            const code = of.last_close_code == null ? '' : `code ${of.last_close_code}`;
            detail += ` · last close ${code} ${of.last_close_reason || ''}`.trimEnd();
            if (of.last_close_age_secs != null) detail += ` (${fmtAge(of.last_close_age_secs)} ago)`;
        }
        checks.push({ label: 'Order Feed', ok: sev === 'ok', warn: sev === 'warn',
            severity: sev, detail });
    }

    // Candle persistence — the loop-starvation failure mode from 2026-11-18
    const cs = rt && rt.candles;
    if (!cs || cs.error) {
        checks.push({ label: 'Candle Persist', ok: false, warn: true, severity: 'warn',
            detail: 'Candle stats unavailable' });
    } else {
        const age = cs.dirty_age_secs;
        let sev = 'ok', detail;
        if (age == null) {
            detail = `${cs.symbols} symbols · ${cs.bars} bars · store clean`;
        } else if (age >= 120) {
            sev = 'crit';
            detail = `FLUSH OVERDUE ${fmtAge(age)} · ${cs.symbols} symbols not on disk`;
        } else if (age >= 60) {
            sev = 'warn';
            detail = `Flush lagging ${fmtAge(age)} · ${cs.symbols} symbols`;
        } else {
            detail = `${cs.symbols} symbols · ${cs.bars} bars · flushed ${fmtAge(age)} ago`;
        }
        checks.push({ label: 'Candle Persist', ok: sev === 'ok', warn: sev === 'warn',
            severity: sev, detail });
    }

    // Process footprint
    const pr = rt && rt.process;
    if (!pr || pr.rss_mb == null) {
        checks.push({ label: 'Process', ok: false, warn: true, severity: 'warn',
            detail: 'Process stats unavailable' });
    } else {
        const sev = (pr.fds > 5000 || pr.rss_mb > 2048) ? 'crit'
            : (pr.fds > 1000 || pr.rss_mb > 1024) ? 'warn' : 'ok';
        checks.push({
            label: 'Process', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: `RSS ${pr.rss_mb} MB · ${pr.fds} fds · ${pr.threads} threads`
                + ` · CPU ${pr.cpu_pct == null ? '—' : pr.cpu_pct + '%'}`,
        });
    }
    return checks;
}

function getOpsChecks() {
    const d = opsState.data;
    if (!d || !d.available) {
        return [{ label: 'Host Health', ok: false, warn: true, severity: 'warn',
            detail: (d && d.reason) || 'Not fetched yet — host-health.timer' }];
    }
    const h = d.host || {};
    const checks = [];
    const val = (x, fb = '—') => (x === null || x === undefined ? fb : x);

    // Disk + inodes
    {
        const pct = h.disk_used_pct;
        const sev = pct == null ? 'warn' : pct >= 95 ? 'crit' : pct >= 85 ? 'warn' : 'ok';
        checks.push({ label: 'Disk', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: `${val(pct)}% used · ${val(h.disk_free_gb)} GB free · inodes ${val(h.inode_used_pct)}%` });
    }

    // Memory
    {
        const mb = h.mem_available_mb;
        const sev = mb == null ? 'warn' : mb < 512 ? 'crit' : mb < 1024 ? 'warn' : 'ok';
        checks.push({ label: 'Memory', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: `${val(mb)} MB available of ${val(h.mem_total_mb)} MB · swap ${val(h.swap_used_mb)} MB` });
    }

    // Load
    {
        const l1 = h.load1, cores = h.cores;
        const sev = l1 == null || !cores ? 'warn'
            : l1 > cores * 2 ? 'crit' : l1 > cores ? 'warn' : 'ok';
        checks.push({ label: 'Load', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: `${val(l1)} on ${val(cores)} cores · up ${fmtAge(h.uptime_secs)}` });
    }

    // TLS certificate
    {
        const days = (d.cert || {}).days_left;
        const sev = days == null ? 'warn' : days < 7 ? 'crit' : days < 14 ? 'warn' : 'ok';
        checks.push({ label: 'TLS Cert', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: days == null ? 'Cert unreadable' : `${days} days left` });
    }

    // Clock
    {
        const c = d.clock || {};
        const accMs = c.accuracy_us == null ? null : c.accuracy_us / 1000;
        const sev = c.synced === false ? 'crit'
            : accMs == null ? 'warn' : accMs > 1000 ? 'crit' : accMs > 100 ? 'warn' : 'ok';
        checks.push({ label: 'Clock (NTP)', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: c.synced === false ? 'NOT SYNCHRONISED'
                : `synced · root distance ${accMs == null ? '—' : accMs.toFixed(1)} ms` });
    }

    // Log rotation
    {
        const lr = d.logrotate || {};
        const sev = lr.ok ? 'ok' : 'crit';
        checks.push({ label: 'Log Rotation', ok: sev === 'ok', warn: false, severity: sev,
            detail: lr.ok
                ? `ok (${lr.su || '—'}) · last run ${fmtAge(lr.age_secs)} ago`
                : (lr.su === lr.log_owner
                    ? `Timed out / failed · last run ${fmtAge(lr.age_secs)} ago`
                    : `MISMATCH: su=${lr.su || '—'} but logs are ${lr.log_owner || '—'}`) });
    }

    // Port exposure
    {
        const exposed = (d.ports || {}).port_8001_exposed;
        const sev = exposed === true ? 'crit' : exposed === false ? 'ok' : 'warn';
        checks.push({ label: 'Port 8001', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: exposed === true ? 'EXPOSED on a public interface' : 'Loopback only' });
    }

    // fail2ban
    {
        const f = d.fail2ban || {};
        const sev = (f.jails || 0) < 1 ? 'warn' : 'ok';
        checks.push({ label: 'fail2ban', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: `${val(f.jails)} jail(s) · ${val(f.banned)} banned` });
    }

    // Failed systemd units
    {
        const n = d.failed_units;
        const sev = n == null ? 'warn' : n > 0 ? 'warn' : 'ok';
        checks.push({ label: 'Systemd', ok: sev === 'ok', warn: sev === 'warn', severity: sev,
            detail: n == null ? 'Unknown' : n > 0 ? `${n} failed unit(s)` : 'No failed units' });
    }
    return checks;
}

function fmtAge(secs) {
    if (secs === null || secs === undefined || isNaN(secs)) return '—';
    if (secs < 90) return `${Math.round(secs)}s`;
    if (secs < 5400) return `${Math.round(secs / 60)}m`;
    if (secs < 172800) return `${(secs / 3600).toFixed(1)}h`;
    return `${(secs / 86400).toFixed(1)}d`;
}

function severityOf(c) {
    if (c.severity === 'info') return 'info';
    if (c.severity === 'warn' || c.warn) return 'warn';
    if (c.severity === 'crit' || !c.ok) return 'crit';
    return 'ok';
}

function renderChecksInto(containerId, checks) {
    const container = document.getElementById(containerId);
    if (!container) return;
    container.innerHTML = checks.map(c => {
        const sev = severityOf(c);
        const color = sev === 'crit' ? 'var(--red)'
            : sev === 'warn' ? 'var(--yellow, #f59e0b)'
            : sev === 'info' ? 'var(--text-muted)'
            : 'var(--green)';
        const icon = sev === 'crit' ? '❌' : sev === 'warn' ? '⚠️'
            : sev === 'info' ? 'ℹ️' : '✅';
        return `<div style="display:flex;align-items:center;gap:8px;padding:6px 10px;background:var(--bg);border-radius:6px;border:1px solid var(--border)">
            <span style="font-size:14px">${icon}</span>
            <div>
                <div style="font-size:11px;font-weight:600;color:var(--text-muted)">${c.label}</div>
                <div style="font-size:12px;color:${color}">${c.detail}</div>
            </div>
        </div>`;
    }).join('');
}

function paintBadge(id, checks) {
    const badge = document.getElementById(id);
    if (!badge) return;
    const sevs = checks.map(severityOf);
    badge.className = 'badge ' + (sevs.includes('crit') ? 'badge-disconnected'
        : sevs.includes('warn') ? 'badge-warn' : 'badge-connected');
}

function renderHealthChecks() {
    renderChecksInto('health-checks', getHealthChecks());
    updateHealthBadge();
}

function renderOpsChecks() {
    renderChecksInto('ops-checks', getOpsChecks());
    updateOpsBadge();
}

function toggleOpsPanel() {
    const panel = document.getElementById('ops-panel');
    const other = document.getElementById('health-panel');
    if (!panel) return;
    const open = panel.style.display === 'none';
    panel.style.display = open ? 'block' : 'none';
    if (open) {
        if (other) other.style.display = 'none';
        renderOpsChecks();
    }
}

function updateHealthBadge() {
    paintBadge('badge-health', getHealthChecks());
}

function updateOpsBadge() {
    paintBadge('badge-ops', getOpsChecks());
}
// ────────────────────────────────────────────────────────────────────────────
function renderAll() {
    renderMessages();
    renderSignals();
    renderPositions();
    renderTrades();
}

function renderMessages() {
    const container = $('#messages-list');
    const count = $('#msg-count');
    if (!container || !count) return;
    count.textContent = state.messages.length;

    if (state.messages.length === 0) {
        container.innerHTML = '<div class="empty-state">Waiting for messages...</div>';
        return;
    }
    if (container.querySelector('.empty-state')) container.innerHTML = '';

    const currentIds = new Set([...container.querySelectorAll('.msg-bubble')].map(el => el.dataset.id));
    const newItems = state.messages.filter(m => !currentIds.has(String(m.id || m.timestamp)));
    if (newItems.length === 0) return;

    const fragment = document.createDocumentFragment();
    [...newItems].forEach(m => {
        const id = m.id || m.timestamp;
        const div = document.createElement('div');
        div.className = 'msg-bubble';
        div.dataset.id = id;
        div.innerHTML = `
            <div class="msg-sender">${esc(m.sender || 'Unknown')}</div>
            <div class="msg-text">${esc(m.raw_text || m.text || '')}</div>
            <div class="msg-time">${formatTime(m.timestamp || m.created_at)}</div>
        `;
        fragment.appendChild(div);
    });
    container.prepend(fragment);
}

/**
 * renderSignals — [FIX #22] Keyed upsert, no insertBefore on every tick.
 * Timer durations read from state.strategy so they reflect user settings. [FIX #24]
 */
function renderSignals() {
    try {
        const container = $('#signals-list');
        const count = $('#signal-count');
        if (!container || !count) return;
        count.textContent = state.signals.length;

        if (state.signals.length === 0) {
            container.innerHTML = '<div class="empty-state">No signals parsed yet</div>';
            return;
        }
        if (container.querySelector('.empty-state')) container.innerHTML = '';

        // [FIX #24] Read timer durations from strategy (default 10 if not set)
        const entryMins = state.strategy.entryTimerMins ?? 10;

        const sorted = [...state.signals].sort((a, b) => {
            const ta = new Date(a.created_at || a.timestamp || 0).getTime();
            const tb = new Date(b.created_at || b.timestamp || 0).getTime();
            return tb - ta;
        });

        sorted.forEach(s => {
            const status = s.status || 'empty';
            const isValid = status === 'valid';
            const tradeStatus = s.trade_status || '';
            const timerStart = s.created_at || s.timestamp;

            // Plain numbers on signal cards — no locale grouping (matches
            // entry/targets/SL style elsewhere on the card).
            const ltpVal = s.live_ltp ? `₹${s.live_ltp}` : '--';
            const cardIdx = String(s.idx || s.index || 'SENSEX').toUpperCase();
            // No SENSEX fallback: an unknown quote must show '--', never
            // another instrument's price (GOLD/NATURALGAS once showed SENSEX).
            const cardIdxVal = state.index_ltp[cardIdx];
            const indexVal = cardIdxVal ? String(cardIdxVal) : '--';

            let targetsText = '--';
            if (s.targets && Array.isArray(s.targets) && s.targets.length > 0) {
                targetsText = s.targets.map(t => '₹' + t).join(', ');
            } else if (typeof s.targets === 'string' && s.targets) {
                try {
                    const tArr = JSON.parse(s.targets);
                    if (Array.isArray(tArr) && tArr.length > 0) targetsText = tArr.map(t => '₹' + t).join(', ');
                } catch { /* leave as '--' */ }
            }

            // Find the trade_id for this signal (needed for cancel button)
            const signalTrade = state.trades.find(t => t.signal_id === s.id && t.status === 'pending');
            const cancelTradeId = signalTrade ? (signalTrade.trade_id || signalTrade.id) : null;
            const showCancel = tradeStatus === 'pending' && cancelTradeId;

            // Timer + buttons ONLY while a live pending order exists. A valid
            // signal with no order yet (or a skipped one) must not show a
            // countdown to nothing.
            const showTimer = isValid && timerStart && tradeStatus === 'pending' && cancelTradeId;

            // Tuned entry: a pending order may carry an edited range in its
            // notes ("@ low-high"). Show the live order range, flagged.
            let entryLow = s.entry_low, entryHigh = s.entry_high, tunedMark = '';
            if (signalTrade && signalTrade.notes) {
                const m = /@ ([\d.]+)-([\d.]+)/.exec(signalTrade.notes);
                if (m) {
                    const lo = parseFloat(m[1]), hi = parseFloat(m[2]);
                    if (lo !== s.entry_low || hi !== s.entry_high) {
                        entryLow = lo; entryHigh = hi; tunedMark = ' 🎚';
                    }
                }
            }

            const cardHtml = `
                <div style="display:flex;justify-content:space-between;align-items:start;">
                    <span class="signal-status ${status}">${status}</span>
                    <div style="display:flex;gap:6px;align-items:center;">
                        ${showTimer
                    ? `<span class="timer-tag" data-timer-start="${timerStart}" data-timer-mins="${entryMins}" data-timer-label="Entry" data-trade-status="${tradeStatus}">⏳ Entry: --:--</span>`
                    : ''}
                        ${showCancel
                    ? `<button class="btn-tune-pending" data-trade-id="${cancelTradeId}" data-signal-id="${s.id}" title="Tune strategy for this trade">🎚 Tune</button>
                       <button class="btn-cancel-pending" data-trade-id="${cancelTradeId}" data-signal-id="${s.id}" title="Cancel pending entry">✕ Cancel</button>`
                    : ''}
                        ${tradeStatus && tradeStatus !== 'valid' ? `<span class="signal-status ${tradeStatus}">${tradeStatus}</span>` : ''}
                    </div>
                </div>
                ${isValid && s.reason ? `<div class="signal-reason">${esc(s.reason)}</div>` : ''}
                ${s.status_note ? `<div class="signal-reason">📝 ${esc(s.status_note)}</div>` : ''}
                ${isValid ? `
                    <div class="signal-details">
                        <div><span class="label">Index</span><br><span class="value">${esc(s.idx || s.index || '')}</span></div>
                        <div><span class="label">Type</span><br><span class="value">${esc(s.option_type || ((s.kind && s.kind !== 'OPT') ? s.kind : ''))}</span></div>
                        <div><span class="label">Strike</span><br><span class="value">${esc(s.strike || '')}</span></div>
                        <div><span class="label">Entry</span><br><span class="value">₹${entryLow || 0} - ₹${entryHigh || 0}${tunedMark}</span></div>
                        <div><span class="label">${esc(cardIdx)}</span><br><span class="value ltp-live signal-index-ltp" data-idx="${esc(cardIdx)}">${indexVal}</span></div>
                        <div><span class="label">LTP</span><br><span class="value ltp-live" id="signal-ltp-${s.id}">${ltpVal}</span></div>
                        ${s.min_ltp ? `<div><span class="label">Min LTP</span><br><span class="value">₹${s.min_ltp}</span></div>` : ''}
                        ${s.stoploss ? `<div><span class="label">SL</span><br><span class="value">₹${s.stoploss}</span></div>` : ''}
                        <div><span class="label">Targets</span><br><span class="value">${targetsText}</span></div>
                    </div>
                ` : ''}
            `;

            const id = `signal-card-${s.id}`;
            let card = document.getElementById(id);
            const newClass = `signal-card ${tradeStatus || status}`;
            // Trade notes carry the tuned pending range — repaint when they change too.
            const tradeNotes = signalTrade?.notes || '';

            if (card) {
                if (card.className !== newClass || card.dataset.tradeStatus !== tradeStatus || card.dataset.tradeNotes !== tradeNotes) {
                    card.className = newClass;
                    card.dataset.tradeStatus = tradeStatus;
                    card.dataset.tradeNotes = tradeNotes;
                    card.innerHTML = cardHtml;
                }
            } else {
                card = document.createElement('div');
                card.id = id;
                card.className = newClass;
                card.dataset.tradeStatus = tradeStatus;
                card.dataset.tradeNotes = tradeNotes;
                card.innerHTML = cardHtml;
                container.appendChild(card);
            }
        });

        sorted.forEach((s, idx) => {
            const card = document.getElementById(`signal-card-${s.id}`);
            const expected = container.children[idx];
            if (card && card !== expected) {
                container.insertBefore(card, expected || null);
            }
        });

        const liveIds = new Set(sorted.map(s => `signal-card-${s.id}`));
        [...container.querySelectorAll('.signal-card')].forEach(card => {
            if (!liveIds.has(card.id)) card.remove();
        });

    } catch (err) {
        console.error('Error in renderSignals:', err);
    }
}

// Peak simultaneous capital deployed across a set of positions.
// Event sweep over open/close times: opens add qty×entry, closes release it.
// Both stamps are UTC (naive "YYYY-MM-DD HH:MM:SS" and ISO "Z" alike).
// Missing open time counts from the start.
function parsePosTime(s) {
    if (!s) return null;
    const t = /^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9:]+$/.test(s)
        ? Date.parse(s.replace(" ", "T") + "Z")
        : Date.parse(s);
    return Number.isFinite(t) ? t : null;
}

function peakDeployed(positions) {
    const evts = [];
    (positions || []).forEach((p) => {
        const dep = (p.quantity || 0) * (p.entry_price || 0);
        if (!(dep > 0)) return;
        evts.push({ t: parsePosTime(p.opened_at) ?? Number.NEGATIVE_INFINITY, d: dep });
        if (p.status === "closed" && p.closed_at) {
            evts.push({ t: parsePosTime(p.closed_at) ?? Number.POSITIVE_INFINITY, d: -dep });
        }
    });
    // Same timestamp: releases (negative) sort before new opens.
    evts.sort((a, b) => (a.t - b.t) || (a.d - b.d));
    let cur = 0;
    let peak = 0;
    evts.forEach((e) => {
        cur += e.d;
        if (cur > peak) peak = cur;
    });
    return peak;
}

function renderPositions() {
    const container = $('#positions-list');
    const count = $('#pos-count');
    const pnlEl = $('#pnl-value');
    if (!container || !count || !pnlEl) return;

    // Closed position refs
    const closedSection = $('#closed-positions-section');
    const closedList = $('#closed-positions-list');
    const closedCount = $('#closed-pos-count');

    const open = state.positions.filter(p => p.status === 'open');
    count.textContent = open.length;

    const totalPnl = open.reduce((sum, p) => sum + (p.pnl || 0), 0);
    const deployedEl = $('#pnl-deployed');
    if (deployedEl) {
        // All capital deployed in this view (positions are date-scoped —
        // today by default): open + closed, not just currently open.
        const totalDeployed = state.positions.reduce((sum, p) => sum + (p.quantity || 0) * (p.entry_price || 0), 0);
        deployedEl.textContent = `₹${fmtINR(totalDeployed)}`;
    }
    const peakEl = $('#pnl-deployed-max');
    if (peakEl) {
        peakEl.textContent = `Peak ₹${fmtINR(peakDeployed(state.positions))}`;
    }
    const realisedEl = $('#pnl-realised');
    const closed = state.positions.filter(p => p.status === 'closed');
    if (realisedEl) {
        const realisedPnl = closed.reduce((sum, p) => {
            const net = calculateNetPnL(p);
            return sum + (net ?? p.pnl ?? 0);
        }, 0);
        realisedEl.textContent = `₹${fmtINR(realisedPnl)}`;
        realisedEl.className = `pnl-value ${realisedPnl > 0 ? 'positive' : realisedPnl < 0 ? 'negative' : ''}`;
        const grossEl = $('#pnl-realised-gross');
        if (grossEl) {
            const grossPnl = closed.reduce((sum, p) => sum + (p.pnl || 0), 0);
            grossEl.textContent = `Gross ₹${fmtINR(grossPnl)}`;
        }
    }
    pnlEl.textContent = `₹${fmtINR(totalPnl)}`;
    pnlEl.className = `pnl-value ${totalPnl > 0 ? 'positive' : totalPnl < 0 ? 'negative' : ''}`;

    // Update closed section visibility
    if (closedSection && closedList && closedCount) {
        if (closed.length > 0) {
            closedSection.style.display = 'block';
            closedCount.textContent = closed.length;
            renderClosedPositions(closed, closedList);
        } else {
            closedSection.style.display = 'none';
        }
    }

    if (open.length === 0) {
        container.innerHTML = '<div class="empty-state">No open positions</div>';
        return;
    }
    if (container.querySelector('.empty-state')) container.innerHTML = '';

    // Remove cards for closed positions
    const openIds = new Set(open.map(p => String(p.id)));
    container.querySelectorAll('.position-card').forEach(card => {
        if (!openIds.has(card.dataset.posId)) card.remove();
    });

    // [FIX #24] Read exit timer duration from strategy
    const exitMins = state.strategy.exitTimerMins ?? 10;

    open.forEach(p => {
        const pnl = p.pnl || 0;
        const pnlClass = pnl > 0 ? 'positive' : pnl < 0 ? 'negative' : '';
        const existing = container.querySelector(`.position-card[data-pos-id="${p.id}"]`);

        if (existing) {
            // [3] Patch only the volatile fields — timer node is untouched
            const pnlDiv = existing.querySelector('.pos-pnl');
            if (pnlDiv) {
                pnlDiv.textContent = `${pnl >= 0 ? '+' : ''}₹${fmtINR(pnl)}`;
                pnlDiv.className = `pos-pnl ${pnlClass}`;
            }
            const ltpSpan = existing.querySelector('.pos-meta .mono');
            if (ltpSpan) ltpSpan.textContent = `₹${fmtINR(p.current_price || 0)}`;
            const slStepper = existing.querySelector('.sl-stepper');
            if (slStepper) slStepper.outerHTML = slControlHTML(p);
            const maxTag = existing.querySelector('.max-tag');
            if (maxTag && p.max_ltp) maxTag.textContent = `Max: ₹${fmtINR(p.max_ltp)}`;
        } else {
            const div = document.createElement('div');
            div.className = 'position-card';
            div.dataset.posId = String(p.id);
            div.innerHTML = `
                <div class="pos-info">
                    <div style="display:flex;justify-content:space-between;align-items:center;">
                        <span class="pos-symbol">${esc(p.trading_symbol || '')}</span>
                        <div style="display:flex;gap:6px;align-items:center;">
                            ${p.opened_at ? `<span class="timer-tag" data-timer-start="${p.opened_at}" data-timer-mins="${exitMins}" data-timer-label="Hold">⏳ Hold: --:--</span>` : ''}
                            <button class="btn btn-exit" onclick="exitPosition(${p.id})" title="Exit this position">❌ Exit</button>
                        </div>
                    </div>
                    <span class="pos-meta">
                        Qty: ${p.quantity || 0} |
                        Entry: ₹${fmtINR(p.entry_price || 0)} |
                        LTP: <span class="mono">₹${fmtINR(p.current_price || 0)}</span> |
                        Deployed: ₹${fmtINR((p.quantity || 0) * (p.entry_price || 0))}
                    </span>
                    <div class="pos-strategy">
                        ${slControlHTML(p)}
                        ${p.max_ltp ? `<span class="max-tag">Max: ₹${fmtINR(p.max_ltp)}</span>` : ''}
                    </div>
                </div>
                <div class="pos-pnl ${pnlClass}">${pnl >= 0 ? '+' : ''}₹${fmtINR(pnl)}</div>
            `;
            container.prepend(div);
        }
    });
}

function renderClosedPositions(closed, container) {
    const existingIds = new Set([...container.querySelectorAll('.position-card')].map(c => c.dataset.posId));

    // Sort closed so newest closed is first
    const sorted = [...closed].sort((a, b) => {
        const ta = new Date(a.closed_at || a.created_at || 0).getTime();
        const tb = new Date(b.closed_at || b.created_at || 0).getTime();
        return tb - ta;
    });

    sorted.forEach(p => {
        const posId = String(p.id);
        if (existingIds.has(posId)) return; // Already rendered, don't re-render immutable snapshots

        const pnl = calculateNetPnL(p) ?? p.pnl ?? 0;
        const pnlClass = pnl > 0 ? 'positive' : pnl < 0 ? 'negative' : '';
        const exitTime = formatTime(p.closed_at);

        const reasonLabels = {
            'sl': 'Stop Loss Hit',
            'timer': 'Timed Out',
            'kill': 'Kill Switch',
            'user': 'Closed By User'
        };

        let reasonTag = '';
        if (p.exit_reason) {
            const label = reasonLabels[p.exit_reason] || p.exit_reason;
            reasonTag = `<span class="exit-reason-tag ${p.exit_reason}">${label}</span>`;
        } else {
            reasonTag = `<span class="exit-reason-tag ignored">Closed</span>`;
        }

        const div = document.createElement('div');
        div.className = 'position-card closed';
        div.dataset.posId = posId;
        div.innerHTML = `
            <div class="pos-info">
                <div style="display:flex;justify-content:space-between;align-items:center;">
                    <span class="pos-symbol">${esc(p.trading_symbol || '')} ${reasonTag}</span>
                    <div style="font-size:10px; color:var(--text-muted); font-family:var(--font-mono);">${exitTime}</div>
                </div>
                <span class="pos-meta">
                    Qty: ${p.quantity || 0} |
                    In: ₹${fmtINR(p.entry_price || 0)} |
                    Out: <span class="mono">₹${fmtINR(p.exit_price || p.current_price || 0)}</span> |
                    Deployed: ₹${fmtINR((p.quantity || 0) * (p.entry_price || 0))}
                </span>
                <div class="pos-strategy">
                    <span class="sl-tag">SL: ₹${fmtINR(p.trailing_sl || 0)}</span>
                    ${p.max_ltp ? `<span class="max-tag">Max: ₹${fmtINR(p.max_ltp)}</span>` : ''}
                </div>
            </div>
            <div class="pos-pnl ${pnlClass}">${pnl >= 0 ? '+' : ''}₹${fmtINR(pnl)}</div>
        `;
        container.appendChild(div);
    });
}

function toggleClosedPositions() {
    const list = $('#closed-positions-list');
    const chev = $('#closed-positions-chevron');
    if (!list) return;

    if (list.style.display === 'none') {
        list.style.display = 'block';
        if (chev) chev.classList.add('open');
    } else {
        list.style.display = 'none';
        if (chev) chev.classList.remove('open');
    }
}

function renderTrades() {
    const container = $('#trades-list');
    const count = $('#trade-count');
    if (!container || !count) return;

    const filtered = state.tradeFilter === 'all'
        ? state.trades
        : state.trades.filter(t => t.status === state.tradeFilter);
    count.textContent = filtered.length;

    if (filtered.length === 0) {
        container.innerHTML = '<div class="empty-state">No trades yet</div>';
        return;
    }

    container.innerHTML = `
        <table class="trade-table">
            <thead>
                <tr>
                    <th>Symbol</th><th>Side</th>
                    <th>Qty</th><th>Price</th><th>Fill</th><th>Exit</th>
                    <th>P&L</th><th>Net P&L</th><th>Mode</th><th>Status</th>
                    <th>Entered</th><th>Exited</th>
                </tr>
            </thead>
            <tbody>
                ${filtered.map(t => {
        const netPnL = calculateNetPnL(t);
        return `
                    <tr>
                        <td class="mono">${esc(t.trading_symbol || '-')}</td>
                        <td>${t.transaction_type === 'B' ? '🟢 BUY' : '🔴 SELL'}</td>
                        <td class="mono">${t.quantity || '-'}</td>
                        <td class="mono">₹${fmtINR(t.price || 0)}</td>
                        <td class="mono">${t.fill_price ? '₹' + fmtINR(t.fill_price) : '-'}</td>
                        <td class="mono">${t.exit_price ? '₹' + fmtINR(t.exit_price) : '-'}</td>
                        <td class="mono" style="color:${(t.pnl || 0) >= 0 ? 'var(--green)' : 'var(--red)'}">
                            ${t.pnl != null ? '₹' + fmtINR(t.pnl) : '-'}
                        </td>
                        <td class="mono" style="color:${(netPnL || 0) >= 0 ? 'var(--green)' : 'var(--red)'}">
                            ${netPnL != null ? '₹' + fmtINR(netPnL) : '-'}
                        </td>
                        <td>${t.mode === 'paper' ? '📄' : '🔴'} ${t.mode || '-'}</td>
                        <td><span class="trade-status ${t.status || ''}">${t.status || '-'}</span></td>
                        <td class="mono">${formatTime(t.fill_time || t.opened_at)}</td>
                        <td class="mono">${t.closed_at ? formatTime(t.closed_at) : '-'}</td>
                    </tr>`;
    }).join('')}
            </tbody>
        </table>
    `;
}

// ── Status Updates ────────────────────────────────────────────────────────────
function updateStatusFromData(status) {
    if (!status) return;
    state.mode = status.mode || 'paper';
    updateModeUI();
    updateBadge('badge-telegram', status.telegram);
    healthState.telegram = !!status.telegram;
    healthState.marketFeed = !!status.market_feed;
    // Only overwrite when the payload carries the field: partial status
    // payloads would otherwise downgrade these rows to their fallbacks.
    if (status.feed_freshness) healthState.feedFreshness = status.feed_freshness;
    if ('feed_connected' in status) healthState.feedConnected = !!status.feed_connected;
    // Backend session truth (09:15–15:30 equity + MCX evening, holidays).
    // The browser's own isMarketHours() starts at 09:00, which made a
    // pre-open tape look like a feed failure for 15 minutes every morning.
    if ('market_open' in status) healthState.marketOpen = !!status.market_open;
    if (status.stop_trading != null) state.stopTrading = status.stop_trading;

    const kotak = status.kotak || {};
    const isAuth = kotak.authenticated;
    healthState.kotak = !!isAuth;
    updateBadge('badge-kotak', isAuth);

    const statusText = $('#kotak-auth-status');
    const otpRow = $('#otp-row');
    if (!statusText) return;

    switch (kotak.login_state || (isAuth ? 'logged_in' : 'unknown')) {
        case 'not_configured':
            statusText.textContent = 'Kotak not configured';
            if (otpRow) otpRow.style.display = 'none';
            break;
        case 'logging_in':
            statusText.textContent = 'Logging in to Kotak...';
            if (otpRow) otpRow.style.display = 'none';
            break;
        case 'logged_in':
            statusText.textContent = '✅ Authenticated';
            if (otpRow) otpRow.style.display = 'none';
            break;
        case 'login_failed':
            statusText.textContent = kotak.last_error
                ? `Login failed: ${kotak.last_error}`
                : 'Login failed — see logs';
            if (otpRow) otpRow.style.display = 'block';
            break;
        case 'dependency_missing':
            statusText.textContent = 'Kotak deps missing (neo_api_client/pyotp)';
            if (otpRow) otpRow.style.display = 'none';
            break;
        default:
            statusText.textContent = isAuth ? '✅ Authenticated' : 'Not authenticated';
    }
}

function updateModeUI() {
    $('#btn-paper')?.classList.toggle('active', state.mode === 'paper');
    $('#btn-real')?.classList.toggle('active', state.mode === 'real');

    // Theme: light mode for real, dark for paper
    document.body.classList.toggle('theme-light', state.mode === 'real');

    // Balance: show in real mode
    const balEl = $('#header-balance');
    if (balEl) {
        if (state.mode === 'real') {
            balEl.style.display = 'inline-flex';
            fetchBalance();
        } else {
            balEl.style.display = 'none';
        }
    }
}

async function fetchBalance() {
    try {
        const res = await fetch(`${API_BASE}/api/balance`);
        const data = await res.json();
        const balEl = $('#header-balance');
        if (!balEl) return;
        if (data.status === 'ok' && data.data) {
            const limitsData = data.data;
            // Check for Kotak bridge errors (limits() may not work outside market hours)
            const bridgeErr = limitsData.errMsg || limitsData.stat || '';
            if (bridgeErr.includes('bridge') || bridgeErr.includes('error out')) {
                // Show cached balance if we have one, otherwise show market closed
                const cached = localStorage.getItem('kotak_last_balance');
                if (cached) {
                    const amt = parseFloat(cached);
                    balEl.textContent = `₹${amt.toLocaleString('en-IN', { maximumFractionDigits: 0 })} 🔒`;
                    balEl.title = `Last known balance: ₹${amt.toLocaleString('en-IN')}. Live balance unavailable — market closed.`;
                } else {
                    balEl.textContent = '✓ Market Closed';
                    balEl.title = 'Kotak authenticated. Balance unavailable outside market hours.';
                }
                return;
            }
            let available = null;
            if (limitsData.Net) {
                available = parseFloat(limitsData.Net);
            } else if (limitsData.data && Array.isArray(limitsData.data)) {
                const combined = limitsData.data.find(s => s.segment === 'ALL' || s.segment === 'COM');
                if (combined) available = parseFloat(combined.Net || combined.availableMargin || 0);
            } else if (typeof limitsData === 'object') {
                available = parseFloat(
                    limitsData.availableMargin ||
                    limitsData.net ||
                    limitsData.Net ||
                    limitsData.cash_available ||
                    limitsData.marginAvailable || 0
                );
            }
            if (available !== null && !isNaN(available) && available > 0) {
                state.kotakBalance = available;
                localStorage.setItem('kotak_last_balance', String(available));
                balEl.textContent = `₹${available.toLocaleString('en-IN', { maximumFractionDigits: 0 })}`;
                balEl.title = 'Kotak Available Margin';
            } else {
                const cached = localStorage.getItem('kotak_last_balance');
                if (cached) {
                    const amt = parseFloat(cached);
                    balEl.textContent = `₹${amt.toLocaleString('en-IN', { maximumFractionDigits: 0 })} 🔒`;
                    balEl.title = `Last known: ₹${amt.toLocaleString('en-IN')}. Live data not available right now.`;
                } else {
                    balEl.textContent = '✓ Authenticated';
                    balEl.title = 'Balance data not available in this session.';
                }
                console.log('Balance response:', limitsData);
            }
        } else if (data.status === 'error') {
            balEl.textContent = '✗ Auth needed';
            balEl.title = data.message || 'Not authenticated with Kotak';
        } else {
            balEl.textContent = '₹--';
            balEl.title = 'Balance unavailable';
        }
    } catch (e) {
        console.error('fetchBalance error:', e);
    }
}

function updateBadge(id, connected) {
    const badge = $(`#${id}`);
    if (!badge) return;
    badge.classList.toggle('badge-connected', !!connected);
    badge.classList.toggle('badge-disconnected', !connected);
}

// ── Utilities ─────────────────────────────────────────────────────────────────
// Net P&L calculation constants (F&O Options — NSE/BSE)
const CHARGES = {
    stt_rate: 0.0015,           // 0.15% on SELL premium only (Budget 2026 w.e.f. 1-Apr-2026; no STT on option buys)
    txn_rate: 0.000325,        // 0.0325% on premium, both sides (BSE Sensex exact; NSE ~0.035%)
    sebi_rate: 0.000001,       // 0.0001% (₹10/crore)
    stamp_rate: 0.00003,       // 0.003% on buy side (options, per NSE schedule)
    brokerage_per_side: 0.05, // ₹0.05 per side
    gst_rate: 0.18            // 18% on brokerage + txn + sebi
};

function getSnapLevelLabel(p) {
    if (p.snap_trailing_active) return '🔁 Trail';
    const hit = p.snap_level_hit || 0;
    if (hit >= 3) return '✅ L3';
    if (hit === 2) return '✅ L2';
    if (hit === 1) return '✅ L1';
    if (p.sl_activated) return '🟢 L0';
    return '⏳ Wait';
}

function calculateNetPnL(trade) {

    // Support both trade and position field names
    const fillPrice = trade.fill_price || trade.entry_price || 0;
    const exitPrice = trade.exit_price || trade.current_price || 0;
    const quantity = trade.quantity || 1;
    const pnl = trade.pnl || 0;

    if (fillPrice <= 0 || exitPrice <= 0) return null;

    // Total premium (per unit price × quantity)
    const buyPremium = fillPrice * quantity;
    const sellPremium = exitPrice * quantity;

    // Brokerage (both sides)
    const totalBrokerage = CHARGES.brokerage_per_side * 2;

    // Buy side charges (no STT on option buys)
    const txnBuy = buyPremium * CHARGES.txn_rate;
    const sebiBuy = buyPremium * CHARGES.sebi_rate;
    const stampBuy = buyPremium * CHARGES.stamp_rate;

    // Sell side charges (STT only here)
    const sttSell = sellPremium * CHARGES.stt_rate;
    const txnSell = sellPremium * CHARGES.txn_rate;
    const sebiSell = sellPremium * CHARGES.sebi_rate;

    // GST 18% on brokerage + txn + sebi (stamp/STT exempt)
    const gst = CHARGES.gst_rate * (totalBrokerage + sebiBuy + sebiSell + txnBuy + txnSell);

    // Total charges
    const totalCharges = txnBuy + sebiBuy + stampBuy +
        sttSell + txnSell + sebiSell + gst;

    return pnl - totalCharges;
}

function formatTime(iso) {
    if (!iso) return '-';
    try {
        let d = iso;
        if (d.includes(' ') && !d.includes('T')) d = d.replace(' ', 'T');
        if (d.endsWith('+00:00')) d = d.replace('+00:00', 'Z');
        if (d.endsWith('-00:00')) d = d.replace('-00:00', 'Z');
        if (!d.endsWith('Z') && !d.includes('+')) d += 'Z';
        return new Date(d).toLocaleTimeString('en-IN', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    } catch { return iso; }
}

function getCountdown(isoStart, durationMinutes) {
    if (!isoStart) return null;
    try {
        let d = isoStart;
        if (d.includes(' ') && !d.includes('T')) { d = d.replace(' ', 'T') + 'Z'; }
        else if (!d.endsWith('Z') && !d.includes('+')) { d += 'Z'; }
        const diff = (new Date(d).getTime() + durationMinutes * 60000) - Date.now();
        if (diff <= 0) return null;
        const m = Math.floor((diff % 3600000) / 60000);
        const s = Math.floor((diff % 60000) / 1000);
        return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
    } catch { return null; }
}

function getNotifyRoot() {
    let root = document.getElementById('notify-root');
    if (!root) {
        root = document.createElement('div');
        root.id = 'notify-root';
        root.style.position = 'fixed';
        root.style.top = '72px';
        root.style.right = '16px';
        root.style.zIndex = '2147483647';
        root.style.display = 'flex';
        root.style.flexDirection = 'column';
        root.style.gap = '8px';
        root.style.pointerEvents = 'none';
        root.style.maxWidth = 'min(92vw, 420px)';
        document.body.appendChild(root);
    }
    return root;
}

function toast(message, type = 'info') {
    const root = getNotifyRoot();
    const el = document.createElement('div');
    const text = String(message || '');

    const bgByType = {
        success: '#138a4f',
        error: '#b42318',
        warning: '#f59e0b',
        info: '#334155',
    };
    const colorByType = {
        warning: '#111827',
    };

    el.textContent = text;
    el.style.pointerEvents = 'auto';
    el.style.padding = '11px 14px';
    el.style.borderRadius = '10px';
    el.style.fontSize = '12px';
    el.style.lineHeight = '1.35';
    el.style.fontWeight = '600';
    el.style.fontFamily = "'Inter', 'Segoe UI', Arial, sans-serif";
    el.style.color = colorByType[type] || '#ffffff';
    el.style.background = bgByType[type] || bgByType.info;
    el.style.border = '1px solid rgba(255,255,255,0.18)';
    el.style.boxShadow = '0 10px 28px rgba(0,0,0,0.35)';
    el.style.transform = 'translateX(16px)';
    el.style.opacity = '0';
    el.style.transition = 'transform 140ms ease, opacity 140ms ease';

    root.appendChild(el);

    requestAnimationFrame(() => {
        el.style.transform = 'translateX(0)';
        el.style.opacity = '1';
    });

    setTimeout(() => {
        el.style.opacity = '0';
        el.style.transform = 'translateX(10px)';
        setTimeout(() => {
            if (el && el.parentNode) el.remove();
        }, 170);
    }, 3600);
}

// ── Clear Modal ───────────────────────────────────────────────────────────────
function bindClearModal() {
    // Open already handled in bindEventListeners via #btn-clear

    $('#btn-close-clear')?.addEventListener('click', () => {
        $('#clear-modal').style.display = 'none';
    });

    $('#btn-cancel-clear')?.addEventListener('click', () => {
        $('#clear-modal').style.display = 'none';
    });

    // Scope radio buttons — show/hide date picker, enable confirm
    $$('input[name="clear-scope"]').forEach(radio => {
        radio.addEventListener('change', () => {
            const dateRow = $('#clear-date-row');
            const confirmBtn = $('#btn-confirm-clear');
            if (radio.value === 'date') {
                if (dateRow) dateRow.style.display = 'block';
                // Only enable confirm once a date is actually picked
                const dateInput = $('#clear-date-input');
                if (confirmBtn) confirmBtn.disabled = !dateInput?.value;
            } else {
                if (dateRow) dateRow.style.display = 'none';
                if (confirmBtn) confirmBtn.disabled = false;
            }
        });
    });

    // Enable confirm when a date is chosen
    $('#clear-date-input')?.addEventListener('change', () => {
        const confirmBtn = $('#btn-confirm-clear');
        const val = $('#clear-date-input').value;
        if (confirmBtn) confirmBtn.disabled = !val;
    });

    $('#btn-confirm-clear')?.addEventListener('click', async () => {
        console.log('[CLEAR] Button clicked, checking state...');
        const scope = document.querySelector('input[name="clear-scope"]:checked')?.value;
        console.log('[CLEAR] Selected scope:', scope);

        if (!scope) {
            console.log('[CLEAR] ERROR: No scope selected');
            toast('Please select what to clear', 'warning');
            return;
        }

        const dateInput = $('#clear-date-input');
        const date = scope === 'date' ? (dateInput?.value || null) : null;
        console.log('[CLEAR] Date value:', date);

        if (scope === 'date' && !date) {
            console.log('[CLEAR] ERROR: Date required but not selected');
            toast('Please pick a date to clear', 'warning');
            return;
        }

        const confirmText = date
            ? `Clear all data for ${date}? This cannot be undone.`
            : 'Clear ALL dashboard data? This cannot be undone.';
        console.log('[CLEAR] Showing confirm, scope:', scope);

        const userConfirm = confirm(confirmText);
        console.log('[CLEAR] User confirmed:', userConfirm);
        if (!userConfirm) {
            console.log('[CLEAR] User cancelled');
            return;
        }

        console.log('[CLEAR] Calling API with:', { date, scope });
        try {
            const response = await fetch(`${API_BASE}/api/clear`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ date }),
            });
            console.log('[CLEAR] API response status:', response.status, response.statusText);
            const cData = await response.json().catch(() => ({}));
            if (!response.ok || (cData.status && cData.status !== 'ok')) {
                // Server refused — touch nothing locally, verify instead.
                toast(`Clear failed: ${cData.message || response.status}`, 'error');
                scheduleVerifyOnDeadSocket();
                try { await fetchInitialData(); } catch { /* WS will heal */ }
                return;
            }

            if (date === null) {
                // Full wipe — reset all state
                state.messages = [];
                state.signals = [];
                state.trades = [];
                state.positions = [];
                const cpList = $('#closed-positions-list');
                if (cpList) cpList.innerHTML = '';
            } else {
                // Date-specific — filter out records matching that date
                const isSameDate = (ts) => {
                    if (!ts) return false;
                    try {
                        let d = ts;
                        if (d.includes(' ') && !d.includes('T')) d = d.replace(' ', 'T');
                        if (!d.endsWith('Z') && !d.includes('+')) d += 'Z';
                        return new Date(d).toLocaleDateString('en-CA') === date;
                    } catch { return false; }
                };
                state.messages = state.messages.filter(m => !isSameDate(m.timestamp || m.created_at));
                state.signals = state.signals.filter(s => !isSameDate(s.created_at || s.timestamp));
                state.trades = state.trades.filter(t => !isSameDate(t.created_at || t.fill_time));
                // Positions: only close today's closed ones — open positions untouched
                state.positions = state.positions.filter(p =>
                    p.status === 'open' || !isSameDate(p.closed_at || p.created_at)
                );

                // Clear the cached DOM elements for closed positions so they re-render
                const cpList = $('#closed-positions-list');
                if (cpList) cpList.innerHTML = '';
            }

            renderAll();
            $('#clear-modal').style.display = 'none';
            toast(date ? `Data for ${date} cleared` : 'All data cleared', 'info');
        } catch (err) {
            console.error('Clear error:', err);
            toast('Error clearing data', 'error');
        }
    });
}

// ── Stop Trading ──────────────────────────────────────────────────────────────
function updateStopTradingUI() {
    const stopped = state.stopTrading;

    // Desktop header button
    const headerBtn = $('#btn-stop-trading-header');
    if (headerBtn) {
        headerBtn.textContent = stopped ? '⏸ Stopped' : '▶ Trading';
        headerBtn.classList.toggle('btn-stop-trading-active', stopped);
        headerBtn.title = stopped ? 'Trading stopped — click to resume' : 'Trading active — click to stop';
    }

    // Hamburger menu button
    const menuBtn = $('#btn-stop-trading-menu');
    if (menuBtn) {
        menuBtn.textContent = stopped ? '⏸ Stopped' : '▶ Trading';
        menuBtn.classList.toggle('btn-stop-trading-active', stopped);
    }
}

async function toggleStopTrading() {
    const newState = !state.stopTrading;
    try {
        const res = await fetch(`${API_BASE}/api/stop-trading`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ enabled: newState }),
        });
        const data = await res.json();
        if (data.status === 'ok') {
            state.stopTrading = data.enabled;
            updateStopTradingUI();
            toast(data.enabled ? '⏸ Trading STOPPED — signals will be ignored' : '▶ Trading RESUMED', data.enabled ? 'warning' : 'success');
        } else {
            // Server refused — paint nothing, verify instead.
            toast(data.message || 'Stop-trading toggle rejected', 'error');
            scheduleVerifyOnDeadSocket();
        }
    } catch {
        toast('Failed to toggle stop trading', 'error');
    }
}

function bindStopTrading() {
    $('#btn-stop-trading-header')?.addEventListener('click', toggleStopTrading);
    $('#btn-stop-trading-menu')?.addEventListener('click', toggleStopTrading);
}

// ── Strategy ──────────────────────────────────────────────────────────────────
const STRATEGY_DEFAULTS = {
    lots: 1,
    activationPoints: 5.0,
    activationSLOffset: 0.0,
    trailGap: 2.0,
    bouncePoints: 5,
    bufferEnabled: false,
    bufferPoints: 2.0,
    entryTimerMins: 10,
    exitTimerMins: 10,
    signalTrailInitialSL: 'telegram',
    signalTrailInitialSLPoints: 5.0,
    entrySlippage: 1.0,
    // Snap-level SL
    slMode: 'signal_trail',
    snapLevels: [
        { snapPts: 10, offset: 2 },
        { snapPts: 10, offset: 2 },
        { snapPts: 10, offset: 2 },
    ],
    snapTrailAfterL3: true,
    snapTrailGap: 3.0,
};

const STRATEGY_SCOPES = ['default', 'NIFTY', 'SENSEX', 'EQUITY', 'COMMODITY', 'CRUDEOIL', 'NATGASMINI', 'GOLDM'];

function currentScope() {
    return STRATEGY_SCOPES.includes(state.strategyScope) ? state.strategyScope : 'default';
}

function scopeLabel(scope) {
    return scope === 'default' ? 'Default' : scope;
}

function scopeConfig(scope) {
    const key = STRATEGY_SCOPES.includes(scope) ? scope : 'default';
    const all = state.strategies || {};
    return { ...STRATEGY_DEFAULTS, ...(all[key] || state.strategy || {}) };
}

function applyStrategiesToState(obj) {
    // Accepts {default, NIFTY, SENSEX, EQUITY, COMMODITY} or legacy flat —
    // always ends with all scopes, missing ones backfilled from default.
    if (!obj) return;
    const hasScopes = STRATEGY_SCOPES.some(k => obj[k]);
    const d = { ...STRATEGY_DEFAULTS, ...((hasScopes ? obj.default : obj) || {}) };
    state.strategies = { default: d };
    for (const k of STRATEGY_SCOPES.slice(1)) {
        state.strategies[k] = { ...STRATEGY_DEFAULTS, ...(obj[k] || obj.default || {}) };
    }
    state.strategy = { ...scopeConfig(currentScope()) };
}

async function loadStrategy() {
    try {
        const saved = localStorage.getItem('tradebridge_strategies');
        if (saved) {
            applyStrategiesToState(JSON.parse(saved));
        } else {
            const legacy = localStorage.getItem('tradebridge_strategy');
            if (legacy) {
                applyStrategiesToState(JSON.parse(legacy));
            } else {
                const blank = {};
                for (const k of STRATEGY_SCOPES) blank[k] = { ...STRATEGY_DEFAULTS };
                state.strategies = blank;
                state.strategy = { ...STRATEGY_DEFAULTS };
            }
        }
        const savedScope = localStorage.getItem('tradebridge_strategy_scope');
        if (STRATEGY_SCOPES.includes(savedScope)) state.strategyScope = savedScope;
        updateStrategyButtonBadge();
    } catch {
        state.strategies = {};
        for (const k of STRATEGY_SCOPES) state.strategies[k] = { ...STRATEGY_DEFAULTS };
        state.strategy = { ...STRATEGY_DEFAULTS };
    }

    try {
        const res = await fetch(`${API_BASE}/api/settings`);
        if (res.ok) {
            const data = await res.json();
            if (data.strategies) {
                applyStrategiesToState(data.strategies);
                persistStrategy();
            } else if (data.strategy) {
                applyStrategiesToState(data.strategy);
                persistStrategy();
            }
            // Server-side factory templates per desk (premium-scaled).
            if (data.defaults && typeof data.defaults === 'object') {
                state.strategyDefaults = data.defaults;
            }
            if (data.lot_size != null) {
                state.lotSize = data.lot_size;
                const lotInput = $('#lot-input');
                if (lotInput) lotInput.value = data.lot_size;
            }
        }
    } catch {
        console.warn('loadStrategy: server unreachable, using localStorage fallback');
    }

    updateStrategyButtonBadge();
    renderCurrentStrategySummary();
}

function persistStrategy() {
    try {
        if (!state.strategies) {
            const d = { ...STRATEGY_DEFAULTS, ...state.strategy };
            state.strategies = {};
            for (const k of STRATEGY_SCOPES) state.strategies[k] = { ...d };
        } else {
            // Keep alias in sync with the selected scope
            state.strategies[currentScope()] = { ...STRATEGY_DEFAULTS, ...state.strategy };
        }
        localStorage.setItem('tradebridge_strategies', JSON.stringify(state.strategies));
        localStorage.setItem('tradebridge_strategy_scope', currentScope());
        // Legacy key for backward compat
        localStorage.setItem('tradebridge_strategy', JSON.stringify(state.strategies.default));
    } catch (e) {
        console.warn('Could not persist strategy to localStorage:', e);
    }
    updateStrategyButtonBadge();
    renderCurrentStrategySummary();
}

function formatInitialSLSummary(s) {
    return s.signalTrailInitialSL === 'points_from_ltp'
        ? `LTP - ${(s.signalTrailInitialSLPoints ?? 5)} pts`
        : 'Telegram signal';
}

function renderCurrentStrategySummary() {
    const box = $('#strategy-current-summary');
    const title = $('#strategy-current-title');
    const note = $('#strategy-scope-note');
    const scope = currentScope();
    if (title) title.textContent = `Current Running Strategy — ${scope === 'default' ? 'Default (all)' : scopeLabel(scope)}`;
    if (!box) return;
    const s = scopeConfig(scope);
    const other = scopeConfig(scope === 'default' ? 'NIFTY' : 'default');
    const slModeLabel = s.slMode === 'snap_levels' ? '🔒 Snap Levels' : '📈 Trailing SL';
    const rows = [
        ['Lots', `${s.lots || 1}`],
        ['Bounce', `${s.bouncePoints || 5} pts`],
        ['Entry Timer', `${s.entryTimerMins ?? 10} min`],
        ['Exit Timer', `${s.exitTimerMins ?? 10} min`],
        ['Buffer', s.bufferEnabled ? `ON (+/-${s.bufferPoints || 2})` : 'OFF'],
        ['SL Mode', slModeLabel],
        ...(s.slMode === 'snap_levels'
            ? [
                ['Activation', `${s.activationPoints ?? 5} pts / offset ${s.activationSLOffset ?? 0}`],
                ['Initial SL', formatInitialSLSummary(s)],
                ['L1', `+${s.snapLevels?.[0]?.snapPts ?? 10} pts, offset ${s.snapLevels?.[0]?.offset ?? 2}`],
                ['L2', `+${s.snapLevels?.[1]?.snapPts ?? 10} pts, offset ${s.snapLevels?.[1]?.offset ?? 2}`],
                ['L3', `+${s.snapLevels?.[2]?.snapPts ?? 10} pts, offset ${s.snapLevels?.[2]?.offset ?? 2}`],
                ['Trail after L3', `${s.snapTrailGap ?? 3} pts gap`],
              ]
            : [
                ['Trail', `Act ${s.activationPoints ?? 5} / Offset ${s.activationSLOffset ?? 0} / Gap ${s.trailGap ?? 2}`],
                ['Initial SL', formatInitialSLSummary(s)],
              ]),
        ['Entry Slippage', `${s.entrySlippage ?? 1} pts`],
    ];
    box.innerHTML = rows.map(([k, v]) =>
        `<div class="strategy-summary-item"><span class="strategy-summary-key">${k}</span><span class="strategy-summary-val">${v}</span></div>`
    ).join('');
    if (note) {
        const otherLabel = scope === 'default' ? 'NIFTY' : 'Default';
        note.textContent = `${otherLabel}: ${other.lots || 1} lot(s) | ${other.slMode === 'snap_levels' ? 'Snap' : 'Trail'} | Bounce ${other.bouncePoints || 5}pts — switch tabs above to edit.`;
    }
}

function updateStrategyButtonBadge() {
    const btn = $('#btn-strategy');
    if (!btn) return;
    const d = scopeConfig('default');
    const isDefault = (
        d.lots === 1 &&
        (d.bouncePoints || 5) === 5 &&
        !d.bufferEnabled
    );
    const custom = STRATEGY_SCOPES.slice(1).filter(k => JSON.stringify(d) !== JSON.stringify(scopeConfig(k)));
    btn.classList.toggle('strategy-active', !isDefault || custom.length > 0);
    const bufLabel = d.bufferEnabled ? ` | Buffer: ±${d.bufferPoints || 2}` : '';
    const customLabel = custom.length ? ` | ${custom.join('/')}: custom` : '';
    btn.title = (!isDefault || custom.length)
        ? `Strategy: ${d.lots} lot(s) | Bounce: ${d.bouncePoints || 5}pts${bufLabel}${customLabel}`
        : 'Strategy Setup';
}

function syncStrategyModalToState() {
    const s = scopeConfig(currentScope());
    $$('.strategy-scope-btn').forEach(b => b.classList.toggle('active', b.dataset.scope === currentScope()));

    // Lots
    const sel = $('#strategy-lots-select');
    if (sel) sel.value = s.lots;
    $$('input[name="lots-quick"]').forEach(r => { r.checked = parseInt(r.value) === s.lots; });

    // Timers
    const entryTimerInput = $('#entry-timer-mins');
    if (entryTimerInput) entryTimerInput.value = s.entryTimerMins ?? 10;
    const exitTimerInput = $('#exit-timer-mins');
    if (exitTimerInput) exitTimerInput.value = s.exitTimerMins ?? 10;

    // Bounce points
    const bounceInput = $('#bounce-points-input');
    if (bounceInput) bounceInput.value = s.bouncePoints ?? 5;

    // Buffer points
    const bufferToggle = $('#buffer-enabled-toggle');
    if (bufferToggle) bufferToggle.checked = !!s.bufferEnabled;
    const bufferInput = $('#buffer-points-input');
    if (bufferInput) bufferInput.value = s.bufferPoints ?? 2;

    // Entry slippage
    const entrySlipInput = $('#entry-slippage-input');
    if (entrySlipInput) entrySlipInput.value = s.entrySlippage ?? 1;

    // Signal trail SL
    const actInput = $('#sl-activation-points');
    if (actInput) actInput.value = s.activationPoints ?? 5;
    const offsetInput = $('#sl-activation-sl-offset');
    if (offsetInput) offsetInput.value = s.activationSLOffset ?? 0;
    const gapInput = $('#sl-trail-gap');
    if (gapInput) gapInput.value = s.trailGap ?? 2;

    // Signal trail initial SL source (trail panel)
    const initSL = s.signalTrailInitialSL || 'telegram';
    $$('input[name="signal-trail-initial-sl"]').forEach(r => { r.checked = r.value === initSL; });
    const initPointsRow = $('#sl-init-points-row');
    if (initPointsRow) initPointsRow.style.display = initSL === 'points_from_ltp' ? 'block' : 'none';
    const initPointsInput = $('#sl-init-points-value');
    if (initPointsInput) initPointsInput.value = s.signalTrailInitialSLPoints ?? 5;
    // Snap panel initial SL points input
    const snapInitPointsInput = $('#sl-init-points-value-snap');
    if (snapInitPointsInput) snapInitPointsInput.value = s.signalTrailInitialSLPoints ?? 5;
    const snapInitPointsRow = $('#sl-snap-init-points-row');
    if (snapInitPointsRow) snapInitPointsRow.style.display = initSL === 'points_from_ltp' ? 'block' : 'none';

    // SL mode toggle
    const slMode = s.slMode || 'signal_trail';
    $$('input[name="sl-mode"]').forEach(r => { r.checked = r.value === slMode; });
    const trailPanel = $('#sl-trail-panel');
    const snapPanel  = $('#sl-snap-panel');
    if (trailPanel) trailPanel.style.display = slMode === 'signal_trail' ? 'block' : 'none';
    if (snapPanel)  snapPanel.style.display  = slMode === 'snap_levels'  ? 'block' : 'none';

    // Snap level inputs (mirror activation fields into snap panel)
    const lvls = s.snapLevels || STRATEGY_DEFAULTS.snapLevels;
    const snapActPts = $('#sl-snap-activation-pts');
    if (snapActPts) snapActPts.value = s.activationPoints ?? 5;
    const snapActOff = $('#sl-snap-activation-offset');
    if (snapActOff) snapActOff.value = s.activationSLOffset ?? 0;
    [1, 2, 3].forEach(n => {
        const lvl = lvls[n - 1] || {};
        const ptsEl = $(`#snap-l${n}-pts`);
        const offEl = $(`#snap-l${n}-offset`);
        if (ptsEl) ptsEl.value = lvl.snapPts ?? 10;
        if (offEl) offEl.value = lvl.offset  ?? 2;
    });
    const snapTrailGapEl = $('#snap-trail-gap');
    if (snapTrailGapEl) snapTrailGapEl.value = s.snapTrailGap ?? 3;

    renderCurrentStrategySummary();
}

function populateLotDropdown() {
    const sel = $('#strategy-lots-select');
    if (!sel) return;
    const want = Math.max(50, parseInt(scopeConfig(currentScope()).lots) || 1);
    if (sel.options.length < want) {
        for (let i = sel.options.length + 1; i <= want; i++) {
            const opt = document.createElement('option');
            opt.value = i;
            opt.textContent = `${i} Lot${i > 1 ? 's' : ''}`;
            sel.appendChild(opt);
        }
    }
}

function bindStrategyModal() {
    // Scope switching across all desks (bind once)
    $$('.strategy-scope-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            state.strategyScope = STRATEGY_SCOPES.includes(btn.dataset.scope) ? btn.dataset.scope : 'default';
            // stash current form? No — switch scope and reload form from that scope
            persistStrategyScopeOnly();
            syncStrategyModalToState();
        });
    });
    // Tab switching event listeners (bind once)
    $$('.strategy-tab-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            $$('.strategy-tab-btn').forEach(b => b.classList.remove('active'));
            $$('.strategy-tab-content').forEach(c => c.classList.remove('active'));
            btn.classList.add('active');
            const targetContent = $(`#tab-${btn.dataset.tab}`);
            if (targetContent) targetContent.classList.add('active');
        });
    });

    $('#btn-strategy')?.addEventListener('click', () => {
        populateLotDropdown();
        syncStrategyModalToState();
        
        // Reset active tab to General when opening
        $$('.strategy-tab-btn').forEach(b => b.classList.remove('active'));
        $$('.strategy-tab-content').forEach(c => c.classList.remove('active'));
        const genTab = $('.strategy-tab-btn[data-tab="general"]');
        const genContent = $('#tab-general');
        if (genTab) genTab.classList.add('active');
        if (genContent) genContent.classList.add('active');

        $('#strategy-modal').style.display = 'flex';
    });

    $('#btn-close-strategy')?.addEventListener('click', () => {
        $('#strategy-modal').style.display = 'none';
    });

    $('#strategy-lots-select')?.addEventListener('change', () => {
        const val = parseInt($('#strategy-lots-select').value);
        $$('input[name="lots-quick"]').forEach(r => { r.checked = parseInt(r.value) === val; });
        const lotInput = $('#lot-input');
        if (lotInput) lotInput.value = val;
    });

    $$('input[name="lots-quick"]').forEach(radio => {
        radio.addEventListener('change', () => {
            const val = parseInt(radio.value);
            const sel = $('#strategy-lots-select');
            if (sel) sel.value = val;
            const lotInput = $('#lot-input');
            if (lotInput) lotInput.value = val;
        });
    });

    // Signal trail initial SL — show/hide points input (both panels) and keep them in sync
    $$('input[name="signal-trail-initial-sl"]').forEach(radio => {
        radio.addEventListener('change', () => {
            const val = radio.value;
            // Programmatically check the matching radio in the other panel so they stay synced
            $$(`input[name="signal-trail-initial-sl"][value="${val}"]`).forEach(r => {
                r.checked = true;
            });
            const isPoints = val === 'points_from_ltp';
            const row = $('#sl-init-points-row');
            if (row) row.style.display = isPoints ? 'block' : 'none';
            const snapRow = $('#sl-snap-init-points-row');
            if (snapRow) snapRow.style.display = isPoints ? 'block' : 'none';
        });
    });

    // SL mode toggle — show/hide panels
    $$('input[name="sl-mode"]').forEach(radio => {
        radio.addEventListener('change', () => {
            const isSnap = radio.value === 'snap_levels';
            const trailPanel = $('#sl-trail-panel');
            const snapPanel  = $('#sl-snap-panel');
            if (trailPanel) trailPanel.style.display = isSnap ? 'none' : 'block';
            if (snapPanel)  snapPanel.style.display  = isSnap ? 'block' : 'none';
            // Mirror activation inputs into snap panel when switching to snap
            if (isSnap) {
                const snapActPts = $('#sl-snap-activation-pts');
                if (snapActPts && !snapActPts.value) snapActPts.value = $('#sl-activation-points')?.value || 5;
                const snapActOff = $('#sl-snap-activation-offset');
                if (snapActOff && !snapActOff.value) snapActOff.value = $('#sl-activation-sl-offset')?.value || 0;
            }
        });
    });


    $('#btn-strategy-reset')?.addEventListener('click', () => {
        // Stage defaults in memory (no paint, no persist), sync the form,
        // then run the confirmed save flow — the server must accept first.
        // Use the server's per-desk template when we have it: GOLDM and
        // NATGASMINI need premium-scaled points, not the generic 5-pt ones.
        const scope = currentScope();
        const seed = { ...STRATEGY_DEFAULTS,
            ...((state.strategyDefaults && state.strategyDefaults[scope]) || {}) };
        if (!state.strategies) state.strategies = { default: { ...seed }, NIFTY: { ...seed } };
        state.strategies[scope] = { ...seed };
        state.strategy = { ...seed };
        populateLotDropdown();
        syncStrategyModalToState();
        $('#btn-strategy-save')?.click();
    });

    // Reset every desk at once (server-side, one write). Deliberately behind a
    // confirm: it overwrites live tuning for all scopes; the server keeps a
    // strategy.json backup next to the file.
    $('#btn-strategy-reset-all')?.addEventListener('click', async () => {
        if (!confirm('⚠️ RESET ALL DESKS\n\nThis sets every strategy scope (NIFTY, SENSEX, EQUITY, COMMODITY, CRUDEOIL, NATGASMINI, GOLDM) to 1 lot and factory defaults.\n\nLive tuning for all desks is overwritten. A backup of strategy.json is kept on the server.\n\nContinue?')) return;
        const btn = $('#btn-strategy-reset-all');
        if (btn) { btn.disabled = true; btn.textContent = '⏳ Resetting…'; }
        try {
            const res = await fetch(`${API_BASE}/api/settings/strategy/reset-all`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
            });
            const data = await res.json().catch(() => ({}));
            if (!res.ok || (data.status && data.status !== 'ok')) {
                throw new Error(data.detail || data.message || `HTTP ${res.status}`);
            }
            await loadStrategy();
            populateLotDropdown();
            syncStrategyModalToState();
            const lotInput = $('#lot-input');
            if (lotInput) lotInput.value = data.lot_size ?? 1;
            toast(`All desks reset to 1 lot + defaults${data.backup ? ` (backup: ${data.backup})` : ''}`, 'success');
        } catch (err) {
            toast(`Reset failed: ${err.message || 'request failed'}`, 'error');
            try { await loadStrategy(); syncStrategyModalToState(); } catch { /* keep last known */ }
        } finally {
            if (btn) { btn.disabled = false; btn.textContent = 'Reset All Desks'; }
        }
    });

    $('#btn-strategy-save')?.addEventListener('click', async () => {
        const lots = parseInt($('#strategy-lots-select')?.value) || 1;
        const _bounceRaw = $('#bounce-points-input')?.value;
        const bouncePoints = _bounceRaw === '' || _bounceRaw == null ? 5 : parseInt(_bounceRaw);
        const bufferEnabled = !!$('#buffer-enabled-toggle')?.checked;
        const bufferPoints = parseFloat($('#buffer-points-input')?.value) || 2;
        const entryTimerMins = parseInt($('#entry-timer-mins')?.value) || 10;
        const exitTimerMins = parseInt($('#exit-timer-mins')?.value) || 10;
        const entrySlippage = parseFloat($('#entry-slippage-input')?.value);

        // SL mode
        const slModeRadio = document.querySelector('input[name="sl-mode"]:checked');
        const slMode = slModeRadio?.value || 'signal_trail';

        // Trailing SL fields
        const activationPoints = parseFloat($('#sl-activation-points')?.value) || 5;
        const activationSLOffset = parseFloat($('#sl-activation-sl-offset')?.value) || 0;
        const trailGap = parseFloat($('#sl-trail-gap')?.value) || 2;

        // Signal trail initial SL
        const initSLRadio = document.querySelector('input[name="signal-trail-initial-sl"]:checked');
        const signalTrailInitialSL = initSLRadio?.value || 'telegram';
        // Read points value from whichever panel is active
        const pointsValEl = slMode === 'snap_levels'
            ? $('#sl-init-points-value-snap')
            : $('#sl-init-points-value');
        const signalTrailInitialSLPoints = signalTrailInitialSL === 'points_from_ltp'
            ? (parseFloat(pointsValEl?.value) || 5)
            : null;

        // Snap level fields (if snap mode)
        let snapActPts   = parseFloat($('#sl-snap-activation-pts')?.value);
        let snapActOff   = parseFloat($('#sl-snap-activation-offset')?.value);
        if (!isFinite(snapActPts)) snapActPts = activationPoints;
        if (!isFinite(snapActOff)) snapActOff = activationSLOffset;
        const snapLevels = [1, 2, 3].map(n => ({
            snapPts: parseFloat($(`#snap-l${n}-pts`)?.value) || 10,
            offset:  parseFloat($(`#snap-l${n}-offset`)?.value) || 2,
        }));
        const snapTrailAfterL3 = true; // mandatory — trailing after L3 is always active
        const snapTrailGap = parseFloat($('#snap-trail-gap')?.value) || 3;

        // Validation
        if (slMode === 'signal_trail' && (!activationPoints || !trailGap)) {
            return toast('Please enter activation pts and trail gap', 'warning');
        }
        if (signalTrailInitialSL === 'points_from_ltp' && !signalTrailInitialSLPoints) {
            return toast('Please enter points below entry for initial SL', 'warning');
        }
        if (entryTimerMins < 1 || exitTimerMins < 1) {
            return toast('Timer values must be at least 1 minute', 'warning');
        }
        if (!Number.isFinite(bouncePoints) || bouncePoints < 0) {
            return toast('Bounce-back points must be 0 or more (0 = fill on touch)', 'warning');
        }
        if (!Number.isFinite(entrySlippage) || entrySlippage < 0) {
            return toast('Entry slippage must be 0 or more', 'warning');
        }
        // In snap mode, sync activation inputs from snap panel
        const finalActivationPoints   = slMode === 'snap_levels' ? snapActPts   : activationPoints;
        const finalActivationSLOffset = slMode === 'snap_levels' ? snapActOff   : activationSLOffset;

        const scope = currentScope();
        const cfg = {
            lots, bouncePoints, bufferEnabled, bufferPoints,
            activationPoints: finalActivationPoints,
            activationSLOffset: finalActivationSLOffset,
            trailGap,
            entryTimerMins, exitTimerMins,
            signalTrailInitialSL, signalTrailInitialSLPoints,
            entrySlippage,
            // No input for this one — carry the scope's current value so a
            // save can never reset it to a default the operator never chose.
            exitSlippage: scopeConfig(scope).exitSlippage,
            slMode,
            snapLevels,
            snapTrailAfterL3,
            snapTrailGap,
        };
        if (!state.strategies) state.strategies = { default: { ...STRATEGY_DEFAULTS }, NIFTY: { ...STRATEGY_DEFAULTS } };

        // Confirmed-write: the server must accept first — never paint local
        // state on a failed save.
        const saveBtn = $('#btn-strategy-save');
        if (saveBtn) { saveBtn.disabled = true; saveBtn.textContent = '⏳ Saving…'; }
        try {
            const sRes = await fetch(`${API_BASE}/api/settings/strategy`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ scope, ...cfg }),
            });
            const sData = await sRes.json().catch(() => ({}));
            if (!sRes.ok || (sData.status && sData.status !== 'ok')) {
                throw new Error(sData.message || `Server rejected strategy (${sRes.status})`);
            }
            if (scope === 'default') {
                const lRes = await fetch(`${API_BASE}/api/settings/lot-size`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ lots }),
                });
                if (!lRes.ok) throw new Error('Server rejected lot size');
                const lotInput = $('#lot-input');
                if (lotInput) lotInput.value = lots;
            }
        } catch (err) {
            // Revert the form to server truth — screen never claims an unsaved strategy.
            toast(`Strategy NOT saved: ${err.message || 'request failed'}`, 'error');
            try { await loadStrategy(); } catch { /* keep last known */ }
            syncStrategyModalToState();
            if (saveBtn) { saveBtn.disabled = false; saveBtn.textContent = 'Save Strategy'; }
            return;
        }
        if (saveBtn) { saveBtn.disabled = false; saveBtn.textContent = 'Save Strategy'; }

        state.strategies[scope] = cfg;
        state.strategy = { ...cfg };
        persistStrategy();

        const bufLabel = bufferEnabled ? ` | Buffer: +/-${bufferPoints}` : '';
        const modeLabel = slMode === 'snap_levels' ? '🔒 Snap Levels' : '📈 Trailing SL';
        toast(`${scopeLabel(scope)} strategy saved: ${lots} lot(s) | ${modeLabel} | Bounce: ${bouncePoints}pts${bufLabel} | Entry slip: ${entrySlippage}pt`, 'success');
        $('#strategy-modal').style.display = 'none';
    });
}

function persistStrategyScopeOnly() {
    try {
        localStorage.setItem('tradebridge_strategy_scope', currentScope());
    } catch { /* ignore */ }
}

// ── Per-trade Tune ────────────────────────────────────────────────────────────
function tuneFromTrade(trade) {
    // Prefill source: stored tune_json snapshot, else current scope strategy.
    let snap = null;
    try {
        snap = typeof trade?.tune_json === 'string' ? JSON.parse(trade.tune_json) : trade?.tune_json;
    } catch { snap = null; }
    const s = scopeConfig(currentScope());
    const lv = (snap?.snap_levels?.length === 3 ? snap.snap_levels : null) || [
        { snapPts: 10, offset: 2 }, { snapPts: 10, offset: 2 }, { snapPts: 10, offset: 2 },
    ];
    return {
        lots: snap?.lots ?? trade?.lots ?? s.lots ?? 1,
        bouncePoints: snap?.bounce_points ?? s.bouncePoints ?? 5,
        activationPoints: snap?.activation_points ?? s.activationPoints ?? 5,
        activationSLOffset: snap?.activation_sl_offset ?? s.activationSLOffset ?? 0,
        trailGap: snap?.trail_gap ?? s.trailGap ?? 2,
        entryTimerMins: snap?.entry_timer_mins ?? s.entryTimerMins ?? 10,
        exitTimerMins: snap?.exit_timer_mins ?? s.exitTimerMins ?? 10,
        signalTrailInitialSL: snap?.signal_trail_initial_sl ?? s.signalTrailInitialSL ?? 'telegram',
        signalTrailInitialSLPoints: snap?.signal_trail_initial_sl_points ?? s.signalTrailInitialSLPoints ?? 5,
        slMode: snap?.sl_mode ?? s.slMode ?? 'signal_trail',
        snapLevels: lv.map(l => ({ snapPts: l.snapPts ?? 10, offset: l.offset ?? 2 })),
        snapTrailGap: snap?.snap_trail_gap ?? s.snapTrailGap ?? 3,
    };
}

function openTuneModal(tradeId, signalId) {
    const trade = state.trades.find(t => (t.trade_id || t.id) === tradeId && t.status === 'pending');
    if (!trade) return toast('Order no longer pending — tune applies to pending entries only', 'warning');
    const sig = signalId != null ? state.signals.find(s => s.id === signalId) : null;
    const t = tuneFromTrade(trade);
    // Prefill entry from the live order range first (notes "@ lo-hi" —
    // widened terse ranges live here), then the signal, then price.
    let preLow = sig?.entry_low, preHigh = sig?.entry_high;
    const nm = trade.notes ? /@ ([\d.]+)-([\d.]+)/.exec(trade.notes) : null;
    if (nm) { preLow = parseFloat(nm[1]); preHigh = parseFloat(nm[2]); }
    $('#tune-trade-id').value = tradeId;
    $('#tune-modal-title').textContent = `🎚 Tune — ${trade.trading_symbol || ('trade #' + tradeId)}`;
    $('#tune-lots').value = t.lots;
    $('#tune-entry-low').value = preLow ?? trade.price ?? '';
    $('#tune-entry-high').value = preHigh ?? trade.price ?? '';
    $('#tune-bounce').value = t.bouncePoints;
    $('#tune-act').value = t.activationPoints;
    $('#tune-act-off').value = t.activationSLOffset;
    $('#tune-gap').value = t.trailGap;
    $('#tune-entry-timer').value = t.entryTimerMins;
    $('#tune-exit-timer').value = t.exitTimerMins;
    $$('input[name="tune-init-sl"]').forEach(r => { r.checked = r.value === t.signalTrailInitialSL; });
    $('#tune-init-pts').value = t.signalTrailInitialSLPoints;
    $('#tune-init-pts-row').style.display = t.signalTrailInitialSL === 'points_from_ltp' ? 'block' : 'none';
    $$('input[name="tune-sl-mode"]').forEach(r => { r.checked = r.value === t.slMode; });
    $('#tune-snap-panel').style.display = t.slMode === 'snap_levels' ? 'block' : 'none';
    [1, 2, 3].forEach(n => {
        $(`#tune-snap-l${n}-pts`).value = t.snapLevels[n - 1].snapPts;
        $(`#tune-snap-l${n}-off`).value = t.snapLevels[n - 1].offset;
    });
    $('#tune-snap-gap').value = t.snapTrailGap;
    $('#tune-modal').style.display = 'flex';
}

function bindTuneModal() {
    $('#btn-close-tune')?.addEventListener('click', () => {
        $('#tune-modal').style.display = 'none';
    });
    $('#btn-close-tune-2')?.addEventListener('click', () => {
        $('#tune-modal').style.display = 'none';
    });
    $$('input[name="tune-init-sl"]').forEach(r => r.addEventListener('change', () => {
        $('#tune-init-pts-row').style.display =
            document.querySelector('input[name="tune-init-sl"]:checked')?.value === 'points_from_ltp' ? 'block' : 'none';
    }));
    $$('input[name="tune-sl-mode"]').forEach(r => r.addEventListener('change', () => {
        $('#tune-snap-panel').style.display =
            document.querySelector('input[name="tune-sl-mode"]:checked')?.value === 'snap_levels' ? 'block' : 'none';
    }));
    $('#btn-tune-save')?.addEventListener('click', async () => {
        const tradeId = parseInt($('#tune-trade-id').value);
        if (!tradeId) return;
        const tuneBtn = $('#btn-tune-save');
        if (tuneBtn) { tuneBtn.disabled = true; tuneBtn.textContent = '⏳ Applying…'; }
        const slMode = document.querySelector('input[name="tune-sl-mode"]:checked')?.value || 'signal_trail';
        const initSL = document.querySelector('input[name="tune-init-sl"]:checked')?.value || 'telegram';
        const body = {
            trade_id: tradeId,
            lots: parseInt($('#tune-lots').value),
            entryLow: parseFloat($('#tune-entry-low').value),
            entryHigh: parseFloat($('#tune-entry-high').value),
            bouncePoints: parseFloat($('#tune-bounce').value),
            activationPoints: parseFloat($('#tune-act').value),
            activationSLOffset: parseFloat($('#tune-act-off').value),
            trailGap: parseFloat($('#tune-gap').value),
            entryTimerMins: parseInt($('#tune-entry-timer').value),
            exitTimerMins: parseInt($('#tune-exit-timer').value),
            signalTrailInitialSL: initSL,
            signalTrailInitialSLPoints: initSL === 'points_from_ltp' ? parseFloat($('#tune-init-pts').value) : null,
            slMode,
            snapTrailGap: slMode === 'snap_levels' ? parseFloat($('#tune-snap-gap').value) : null,
        };
        if (slMode === 'snap_levels') {
            body.snapLevels = [1, 2, 3].map(n => ({
                snapPts: parseFloat($(`#tune-snap-l${n}-pts`).value),
                offset: parseFloat($(`#tune-snap-l${n}-off`).value),
            }));
        }
        try {
            const res = await fetch(`${API_BASE}/api/pending/tune`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(body),
            });
            const data = await res.json();
            if (data.status === 'ok') {
                // Optimistic immediate repaint — never wait on the socket echo.
                const idx = state.trades.findIndex(t => (t.trade_id || t.id) === tradeId);
                if (idx !== -1) {
                    state.trades[idx] = { ...state.trades[idx], quantity: data.quantity,
                        price: data.price ?? state.trades[idx].price,
                        notes: data.notes ?? state.trades[idx].notes,
                        tune_json: JSON.stringify(data.tune) };
                    const sIdx = state.signals.findIndex(s => s.id === state.trades[idx].signal_id);
                    if (sIdx !== -1) {
                        state.signals[sIdx].status_note = `Tuned: ${data.summary}`;
                    }
                }
                renderSignals();
                renderTradesDebounced();
                toast(`Tuned: ${data.summary}`, 'success');
                scheduleVerifyOnDeadSocket();
                if (tuneBtn) { tuneBtn.disabled = false; tuneBtn.textContent = 'Apply to This Trade'; }
                $('#tune-modal').style.display = 'none';
            } else {
                toast(data.message || 'Tune failed — nothing changed', 'error');
                if (tuneBtn) { tuneBtn.disabled = false; tuneBtn.textContent = 'Apply to This Trade'; }
            }
        } catch {
            toast('Tune request failed — nothing changed', 'error');
            const tuneBtn2 = $('#btn-tune-save');
            if (tuneBtn2) { tuneBtn2.disabled = false; tuneBtn2.textContent = 'Apply to This Trade'; }
        }
    });
}