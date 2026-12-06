"""
FastAPI dashboard server with WebSocket push for real-time updates.
Serves the monitoring dashboard at http://localhost:8080
"""

import asyncio
import time
import orjson
from pathlib import Path
from typing import Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Body, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from utils.logger import get_event_queue, get_log_buffer

DASHBOARD_DIR = Path(__file__).parent
TEMPLATES_DIR = DASHBOARD_DIR / "templates"
STATIC_DIR = DASHBOARD_DIR / "static"


def create_app(bot) -> FastAPI:
    """Create the FastAPI dashboard application."""
    app = FastAPI(title="Polymarket BTC Scalper Dashboard")

    # Mount static files
    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    # Connected WebSocket clients
    ws_clients: Set[WebSocket] = set()

    @app.get("/", response_class=HTMLResponse)
    async def index():
        """Serve the main dashboard page."""
        template_path = TEMPLATES_DIR / "index.html"
        if template_path.exists():
            return template_path.read_text()
        return _inline_dashboard_html()

    @app.get("/api/status")
    async def get_status():
        """Get current bot status."""
        return bot.get_status()

    @app.post("/api/mode")
    async def set_mode(payload: dict = Body(default={})):
        """Switch bot mode between DRY_RUN and LIVE."""
        mode = str(payload.get("mode", "")).strip().lower()

        if mode in {"live", "1", "true"}:
            dry_run = False
        elif mode in {"dry", "dry_run", "dryrun", "0", "false"}:
            dry_run = True
        elif "dry_run" in payload:
            dry_run = bool(payload["dry_run"])
        else:
            return {"ok": False, "error": "mode must be 'live' or 'dry_run'"}

        ok, msg = bot.set_dry_run(dry_run)
        status = bot.get_status()
        return {"ok": ok, "message": msg, "status": status}

    @app.get("/api/trades")
    async def get_trades():
        """Get recent trades."""
        if bot._db:
            return await bot._db.get_recent_trades(50)
        return []

    @app.get("/api/stats")
    async def get_stats():
        """Get overall trading statistics."""
        if bot._db:
            return await bot._db.get_total_stats()
        return {}

    @app.get("/api/positions")
    async def get_positions():
        """Get active positions."""
        if bot._risk:
            positions = bot._risk.get_all_positions()
            return [
                {
                    "id": p.position_id,
                    "market_id": p.market_id,
                    "side": p.side,
                    "entry_price": p.entry_price,
                    "current_price": p.current_price,
                    "size_usd": p.size_usd,
                    "pnl": p.unrealized_pnl,
                    "pnl_pct": p.pnl_pct,
                    "age_seconds": p.age_seconds,
                }
                for p in positions
            ]
        return []

    @app.get("/api/markets")
    async def get_markets():
        """Get tracked markets."""
        if bot._scanner:
            status = bot.get_status()
            btc_current = float(status.get("btc_price", 0) or 0)
            current = bot._scanner.get_current_market()
            current_id = current.market_id if current else ""
            markets = sorted(
                bot._scanner.tracked_markets.values(),
                key=lambda m: m.window_end_ts or float("inf"),
            )
            return [
                {
                    "id": m.market_id,
                    "title": m.event_title,
                    "up_price": m.up_price,
                    "down_price": m.down_price,
                    "volume_24h": m.volume_24h,
                    "liquidity": m.liquidity,
                    "active": m.is_active,
                    "tradeable": m.is_tradeable,
                    "expiring": m.is_expiring,
                    "seconds_remaining": m.seconds_remaining,
                    "current": m.market_id == current_id,
                    "price_to_beat": m.reference_btc_price,
                    "btc_current": btc_current,
                    "delta_to_beat": (
                        btc_current - m.reference_btc_price
                        if btc_current > 0 and m.reference_btc_price > 0
                        else 0.0
                    ),
                }
                for m in markets
            ]
        return []

    @app.get("/api/logs")
    async def get_logs(limit: int = Query(default=80, ge=1, le=500)):
        """Get recent structured logs for dashboard diagnostics."""
        buf = list(get_log_buffer())
        if not buf:
            return []
        return buf[-limit:]

    @app.post("/api/halt")
    async def halt_trading():
        """Emergency halt."""
        if bot._risk:
            bot._risk.emergency_halt("dashboard_manual")
        return {"status": "halted"}

    @app.post("/api/resume")
    async def resume_trading():
        """Resume trading after halt."""
        if bot._risk:
            bot._risk.state.is_halted = False
            bot._risk.state.halt_reason = ""
        return {"status": "resumed"}

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket):
        """WebSocket endpoint for real-time dashboard updates."""
        await websocket.accept()
        ws_clients.add(websocket)
        try:
            # Send initial state
            await websocket.send_text(
                orjson.dumps({"type": "status", "data": bot.get_status()}).decode()
            )

            # Push updates from event queue
            queue = get_event_queue()
            while True:
                # Check for events (non-blocking with timeout)
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=0.2)
                    msg = orjson.dumps(event).decode()
                    await websocket.send_text(msg)
                except asyncio.TimeoutError:
                    pass

                # Send periodic status updates
                status = bot.get_status()
                await websocket.send_text(
                    orjson.dumps({"type": "status", "data": status}).decode()
                )

        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            ws_clients.discard(websocket)

    return app


def _inline_dashboard_html() -> str:
    """Inline dashboard HTML when template file doesn't exist."""
    return """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Polymarket BTC Scalper</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: 'Segoe UI', system-ui, sans-serif; background: #0a0a0f; color: #e0e0e0; }
        .header { background: #12121a; padding: 16px 24px; display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid #1e1e2e; }
        .header h1 { font-size: 20px; color: #7c5cff; }
        .mode-badge { padding: 4px 12px; border-radius: 12px; font-size: 12px; font-weight: 600; }
        .mode-dry { background: #2d2d00; color: #ffd700; }
        .mode-live { background: #2d0000; color: #ff4444; }
        .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 16px; padding: 16px; }
        .card { background: #12121a; border: 1px solid #1e1e2e; border-radius: 12px; padding: 20px; }
        .card h2 { font-size: 14px; color: #888; margin-bottom: 12px; text-transform: uppercase; letter-spacing: 1px; }
        .stat { font-size: 32px; font-weight: 700; }
        .stat.positive { color: #00e676; }
        .stat.negative { color: #ff5252; }
        .stat.neutral { color: #e0e0e0; }
        .mini-stat { display: flex; justify-content: space-between; padding: 8px 0; border-bottom: 1px solid #1a1a2a; }
        .mini-stat:last-child { border: none; }
        .mini-label { color: #666; font-size: 13px; }
        .mini-value { font-weight: 600; font-size: 13px; }
        .direction { font-size: 24px; }
        .direction.up { color: #00e676; }
        .direction.down { color: #ff5252; }
        .direction.neutral { color: #666; }
        table { width: 100%; border-collapse: collapse; font-size: 13px; }
        th { text-align: left; padding: 8px; color: #666; border-bottom: 1px solid #1e1e2e; }
        td { padding: 8px; border-bottom: 1px solid #1a1a2a; }
        .btn { padding: 8px 16px; border: none; border-radius: 6px; cursor: pointer; font-weight: 600; font-size: 13px; }
        .btn-danger { background: #ff5252; color: white; }
        .btn-success { background: #00e676; color: #000; }
        .btn:hover { opacity: 0.8; }
        .controls { display: flex; gap: 8px; }
        .mode-toggle { display: flex; align-items: center; gap: 8px; font-size: 12px; color: #bbb; }
        .switch { position: relative; display: inline-block; width: 46px; height: 24px; }
        .switch input { opacity: 0; width: 0; height: 0; }
        .slider {
            position: absolute; cursor: pointer; inset: 0;
            background-color: #363651; transition: .2s; border-radius: 999px;
        }
        .slider:before {
            position: absolute; content: ""; height: 18px; width: 18px; left: 3px; top: 3px;
            background-color: white; transition: .2s; border-radius: 50%;
        }
        input:checked + .slider { background-color: #00a76f; }
        input:checked + .slider:before { transform: translateX(22px); }
        #pnl-chart { max-height: 200px; }
        .log-entry { font-family: monospace; font-size: 11px; padding: 2px 0; color: #888; }
        .market-row { border-bottom: 1px solid #1a1a2a; padding: 8px 0; font-size: 12px; }
        .market-row:last-child { border-bottom: none; }
        .market-title { color: #ddd; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 100%; }
        .market-meta { color: #8a8a8a; margin-top: 2px; font-size: 11px; }
        .market-current { color: #00e676; font-weight: 600; }
        .market-expiring { color: #ffd166; font-weight: 600; }
        .market-inactive { color: #666; }
        .decision-panel { margin-top: 12px; border-top: 1px solid #1e1e2e; padding-top: 10px; }
        .decision-title { font-size: 11px; color: #777; text-transform: uppercase; letter-spacing: .6px; margin-bottom: 6px; }
        .decision-row { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 11px; color: #bdbdbd; line-height: 1.35; margin-bottom: 4px; }
        .decision-row strong { color: #e9e9e9; font-weight: 600; }
    </style>
</head>
<body>
    <div class="header">
        <h1>⚡ Polymarket BTC Scalper</h1>
        <div style="display:flex;align-items:center;gap:12px;">
            <span id="mode-badge" class="mode-badge mode-dry">DRY RUN</span>
            <div class="mode-toggle">
                <span id="mode-switch-label">DRY RUN</span>
                <label class="switch">
                    <input id="mode-switch" type="checkbox" onchange="toggleMode(this.checked)">
                    <span class="slider"></span>
                </label>
                <span>LIVE</span>
            </div>
            <div class="controls">
                <button class="btn btn-danger" onclick="haltBot()">⛔ HALT</button>
                <button class="btn btn-success" onclick="resumeBot()">▶ RESUME</button>
            </div>
        </div>
    </div>

    <div class="grid">
        <!-- BTC Price -->
        <div class="card">
            <h2>BTC Price (Polymarket)</h2>
            <div class="stat neutral" id="btc-price">$0.00</div>
            <div style="margin-top:4px;color:#888;font-size:12px;">
                source: <span id="btc-source">chainlink</span>
            </div>
            <div style="margin-top:8px;">
                <span class="direction neutral" id="btc-direction">—</span>
                <span id="btc-confidence" style="color:#666;margin-left:8px;">0%</span>
                <span id="btc-sources" style="color:#444;margin-left:8px;font-size:12px;">0 sources</span>
            </div>
        </div>

        <!-- Daily P&L -->
        <div class="card">
            <h2>Daily P&L</h2>
            <div class="stat neutral" id="daily-pnl">$0.00</div>
            <div class="mini-stat">
                <span class="mini-label">Trades</span>
                <span class="mini-value" id="daily-trades">0</span>
            </div>
            <div class="mini-stat">
                <span class="mini-label">Win Rate</span>
                <span class="mini-value" id="win-rate">0%</span>
            </div>
        </div>

        <!-- Risk -->
        <div class="card">
            <h2>Risk Status</h2>
            <div class="mini-stat">
                <span class="mini-label">Exposure</span>
                <span class="mini-value" id="exposure">$0 / $500</span>
            </div>
            <div class="mini-stat">
                <span class="mini-label">Status</span>
                <span class="mini-value" id="risk-status" style="color:#00e676;">ACTIVE</span>
            </div>
            <div class="mini-stat">
                <span class="mini-label">Active Position</span>
                <span class="mini-value" id="active-pos">None</span>
            </div>
            <div class="mini-stat">
                <span class="mini-label">Model Accuracy</span>
                <span class="mini-value" id="model-accuracy">50.0% (0)</span>
            </div>
        </div>

        <!-- Active Position -->
        <div class="card" style="grid-column: span 2;">
            <h2>Active Positions</h2>
            <table>
                <thead><tr><th>Side</th><th>Entry</th><th>Current</th><th>Size</th><th>P&L</th><th>Age</th></tr></thead>
                <tbody id="positions-table"><tr><td colspan="6" style="color:#444;">No active positions</td></tr></tbody>
            </table>
        </div>

        <!-- Markets -->
        <div class="card">
            <h2>Tracked Markets</h2>
            <div id="markets-list" style="font-size:13px;color:#666;">Scanning...</div>
            <div class="decision-panel">
                <div class="decision-title">Engine Decisions</div>
                <div id="decision-log" style="font-size:12px;color:#777;">Waiting for strategy events...</div>
            </div>
        </div>

        <!-- P&L Chart -->
        <div class="card" style="grid-column: span 2;">
            <h2>P&L History</h2>
            <canvas id="pnl-chart"></canvas>
        </div>

        <!-- Trade Log -->
        <div class="card" style="grid-column: span 3;">
            <h2>Recent Trades</h2>
            <table>
                <thead><tr><th>Time</th><th>Side</th><th>Entry</th><th>Exit</th><th>P&L</th><th>Reason</th></tr></thead>
                <tbody id="trades-table"><tr><td colspan="6" style="color:#444;">No trades yet</td></tr></tbody>
            </table>
        </div>
    </div>

    <script>
        let ws;
        let pnlData = [];
        let pnlChart;
        let modeRequestInFlight = false;
        let decisionRows = [];
        const decisionEvents = new Set([
            'btc_5min_markets_found',
            'scan_complete',
            'new_5min_market',
            'trade_approved',
            'trade_rejected',
            'entry_gate',
            'odds_signal',
            'market_resolution_feedback',
            'entry_filter_check',
            'skip_entry_thin_liquidity',
            'skip_entry_wide_spread',
            'skip_entry_edge_below_required',
            'entry_blocked_after_stop_loss',
            'market_window_locked_after_stop',
            'entry_executed',
            'exit_executed',
            'window_transitioned',
            'window_transition',
            'trading_halted'
        ]);

        function connectWS() {
            const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
            ws = new WebSocket(`${proto}//${location.host}/ws`);
            ws.onmessage = (e) => {
                const msg = JSON.parse(e.data);
                if (msg.type === 'status') updateStatus(msg.data);
                else if (msg.type === 'trade_closed' || msg.type === 'trade_opened') {
                    loadTrades();
                    loadPositions();
                } else if (msg.type === 'log') {
                    processLog(msg);
                }
            };
            ws.onclose = () => setTimeout(connectWS, 2000);
        }

        function fmtPct(v) {
            const n = Number(v || 0);
            return (n * 100).toFixed(2) + '%';
        }

        function updateStatus(s) {
            // BTC Price
            const priceEl = document.getElementById('btc-price');
            priceEl.textContent = '$' + (s.btc_price || 0).toLocaleString(undefined, { minimumFractionDigits: 2 });
            document.getElementById('btc-source').textContent = s.btc_price_source || 'aggregated';

            // Direction
            const dirEl = document.getElementById('btc-direction');
            if (s.btc_direction === 1) { dirEl.textContent = '▲ UP'; dirEl.className = 'direction up'; }
            else if (s.btc_direction === -1) { dirEl.textContent = '▼ DOWN'; dirEl.className = 'direction down'; }
            else { dirEl.textContent = '— NEUTRAL'; dirEl.className = 'direction neutral'; }

            document.getElementById('btc-confidence').textContent = ((s.btc_confidence || 0) * 100).toFixed(0) + '%';
            document.getElementById('btc-sources').textContent = (s.sources_active || 0) + ' sources';

            // P&L
            const pnlEl = document.getElementById('daily-pnl');
            const pnl = s.daily_pnl || 0;
            pnlEl.textContent = '$' + pnl.toFixed(2);
            pnlEl.className = 'stat ' + (pnl > 0 ? 'positive' : pnl < 0 ? 'negative' : 'neutral');
            document.getElementById('daily-trades').textContent = s.daily_trades || 0;
            document.getElementById('win-rate').textContent = ((s.win_rate || 0) * 100).toFixed(0) + '%';

            // Risk
            document.getElementById('exposure').textContent = '$' + (s.total_exposure || 0).toFixed(0) + ' / $500';
            const statusEl = document.getElementById('risk-status');
            if (s.is_halted) { statusEl.textContent = 'HALTED'; statusEl.style.color = '#ff5252'; }
            else { statusEl.textContent = 'ACTIVE'; statusEl.style.color = '#00e676'; }

            const activePositions = s.active_positions || 0;
            document.getElementById('active-pos').textContent = activePositions > 0 ? `${activePositions} open` : 'None';
            const modelAccuracy = ((s.model_accuracy || 0.5) * 100).toFixed(1);
            const modelSamples = s.model_samples || 0;
            document.getElementById('model-accuracy').textContent = `${modelAccuracy}% (${modelSamples})`;

            // Mode badge
            const badge = document.getElementById('mode-badge');
            const modeSwitch = document.getElementById('mode-switch');
            const modeLabel = document.getElementById('mode-switch-label');
            if (s.dry_run) {
                badge.textContent = 'DRY RUN';
                badge.className = 'mode-badge mode-dry';
                modeSwitch.checked = false;
                modeLabel.textContent = 'DRY RUN';
            } else {
                badge.textContent = 'LIVE';
                badge.className = 'mode-badge mode-live';
                modeSwitch.checked = true;
                modeLabel.textContent = 'LIVE';
            }
            modeSwitch.disabled = modeRequestInFlight;

            pnlData.push({ t: Date.now(), v: pnl });
            if (pnlData.length > 300) pnlData.shift();
            updateChart();
        }

        function updateChart() {
            if (!pnlChart) {
                const ctx = document.getElementById('pnl-chart').getContext('2d');
                pnlChart = new Chart(ctx, {
                    type: 'line',
                    data: { labels: [], datasets: [{ label: 'P&L', data: [], borderColor: '#7c5cff', borderWidth: 2, fill: false, pointRadius: 0 }] },
                    options: { responsive: true, scales: { x: { display: false }, y: { grid: { color: '#1e1e2e' } } }, plugins: { legend: { display: false } } }
                });
            }
            pnlChart.data.labels = pnlData.map(d => new Date(d.t).toLocaleTimeString());
            pnlChart.data.datasets[0].data = pnlData.map(d => d.v);
            pnlChart.update('none');
        }

        async function loadTrades() {
            try {
                const res = await fetch('/api/trades');
                const trades = await res.json();
                const tbody = document.getElementById('trades-table');
                if (!trades.length) return;
                tbody.innerHTML = trades.slice(0, 20).map(t => `
                    <tr>
                        <td>${new Date(t.exit_time * 1000).toLocaleTimeString()}</td>
                        <td>${t.side}</td>
                        <td>${(t.entry_price || 0).toFixed(4)}</td>
                        <td>${(t.exit_price || 0).toFixed(4)}</td>
                        <td style="color:${t.pnl >= 0 ? '#00e676' : '#ff5252'}">$${(t.pnl || 0).toFixed(2)}</td>
                        <td>${t.exit_reason || ''}</td>
                    </tr>
                `).join('');
            } catch (e) {}
        }

        async function loadPositions() {
            try {
                const res = await fetch('/api/positions');
                const positions = await res.json();
                const tbody = document.getElementById('positions-table');
                if (!positions.length) {
                    tbody.innerHTML = '<tr><td colspan="6" style="color:#444;">No active positions</td></tr>';
                    return;
                }
                tbody.innerHTML = positions.map(p => `
                    <tr>
                        <td>${p.side}</td>
                        <td>${p.entry_price.toFixed(4)}</td>
                        <td>${p.current_price.toFixed(4)}</td>
                        <td>$${p.size_usd.toFixed(2)}</td>
                        <td style="color:${p.pnl >= 0 ? '#00e676' : '#ff5252'}">$${p.pnl.toFixed(2)} (${(p.pnl_pct*100).toFixed(1)}%)</td>
                        <td>${Math.floor(p.age_seconds)}s</td>
                    </tr>
                `).join('');
            } catch (e) {}
        }

        async function loadMarkets() {
            try {
                const res = await fetch('/api/markets');
                const markets = await res.json();
                const list = document.getElementById('markets-list');
                if (!markets.length) {
                    list.innerHTML = '<span style="color:#666;">Scanning...</span>';
                    return;
                }
                const active = markets.filter(m => m.active).slice(0, 6);
                if (!active.length) {
                    list.innerHTML = '<span style="color:#777;">No active windows</span>';
                    return;
                }
                list.innerHTML = active.map(m => {
                    let cls = '';
                    let state = 'inactive';
                    if (m.current) { cls = 'market-current'; state = 'current'; }
                    else if (m.expiring) { cls = 'market-expiring'; state = 'expiring'; }
                    else if (!m.tradeable) { cls = 'market-inactive'; state = 'not-tradeable'; }
                    else { state = 'tradeable'; }
                    const hasBeat = Number(m.price_to_beat || 0) > 0;
                    const delta = Number(m.delta_to_beat || 0);
                    const deltaSign = delta > 0 ? '+' : '';
                    const beatLine = hasBeat
                        ? ` | beat $${Number(m.price_to_beat).toLocaleString(undefined, {maximumFractionDigits: 2})} | cur $${Number(m.btc_current || 0).toLocaleString(undefined, {maximumFractionDigits: 2})} | Δ ${deltaSign}${delta.toFixed(2)}`
                        : ' | waiting reference';
                    return `
                        <div class="market-row">
                            <div class="market-title ${cls}" title="${m.title || m.id}">
                                ${m.current ? '[CURRENT] ' : ''}${m.title || m.id}
                            </div>
                            <div class="market-meta">
                                ${state} | rem ${Math.max(0, Math.floor(m.seconds_remaining || 0))}s | up ${(m.up_price || 0).toFixed(3)} | down ${(m.down_price || 0).toFixed(3)}${beatLine}
                            </div>
                        </div>
                    `;
                }).join('');
            } catch (e) {}
        }

        function processLog(logMsg) {
            const eventName = logMsg.event || '';
            if (!decisionEvents.has(eventName)) return;

            const ts = logMsg.timestamp ? new Date(logMsg.timestamp).toLocaleTimeString() : new Date().toLocaleTimeString();
            const parts = [];
            if (logMsg.reason) parts.push(`reason=${logMsg.reason}`);
            if (logMsg.market_id) parts.push(`mkt=${String(logMsg.market_id).slice(0, 12)}`);
            if (logMsg.side) parts.push(`side=${logMsg.side}`);
            if (logMsg.price !== undefined) parts.push(`px=${logMsg.price}`);
            if (logMsg.size !== undefined) parts.push(`size=${logMsg.size}`);
            if (logMsg.edge) parts.push(`edge=${logMsg.edge}`);
            if (logMsg.win_prob) parts.push(`win=${logMsg.win_prob}`);
            if (logMsg.market_prob) parts.push(`mkt=${logMsg.market_prob}`);
            if (logMsg.min_edge) parts.push(`min=${logMsg.min_edge}`);
            if (logMsg.required_edge) parts.push(`req=${logMsg.required_edge}`);
            if (logMsg.base_required) parts.push(`base=${logMsg.base_required}`);
            if (logMsg.required) parts.push(`req=${logMsg.required}`);
            if (logMsg.spread) parts.push(`spr=${logMsg.spread}`);
            if (logMsg.confidence) parts.push(`conf=${logMsg.confidence}`);
            if (logMsg.sources !== undefined) parts.push(`src=${logMsg.sources}`);
            if (logMsg.direction !== undefined) parts.push(`dir=${logMsg.direction}`);
            if (logMsg.cooldown_left !== undefined) parts.push(`cooldown=${Number(logMsg.cooldown_left).toFixed(1)}s`);
            if (logMsg.model_side) parts.push(`model=${logMsg.model_side}`);
            if (logMsg.reentry !== undefined) parts.push(`reentry=${logMsg.reentry}`);
            if (logMsg.entries !== undefined) parts.push(`entries=${logMsg.entries}`);
            if (logMsg.max_entries !== undefined) parts.push(`max=${logMsg.max_entries}`);
            if (logMsg.force_mode !== undefined) parts.push(`force=${logMsg.force_mode}`);
            if (logMsg.correct !== undefined) parts.push(`correct=${logMsg.correct}`);
            if (logMsg.accuracy) parts.push(`acc=${logMsg.accuracy}`);
            if (logMsg.sample_count !== undefined) parts.push(`n=${logMsg.sample_count}`);
            if (logMsg.key) parts.push(`key=${logMsg.key}`);
            if (logMsg.price_to_beat) parts.push(`beat=${logMsg.price_to_beat}`);
            if (logMsg.btc_price) parts.push(`btc=${logMsg.btc_price}`);
            if (logMsg.delta) parts.push(`delta=${logMsg.delta}`);
            if (logMsg.remaining) parts.push(`rem=${logMsg.remaining}`);
            if (logMsg.pnl) parts.push(`pnl=${logMsg.pnl}`);

            decisionRows.unshift(`<div class="decision-row"><strong>${ts}</strong> ${eventName}${parts.length ? ' | ' + parts.join(' | ') : ''}</div>`);
            if (decisionRows.length > 14) decisionRows.pop();
            document.getElementById('decision-log').innerHTML = decisionRows.join('') || 'Waiting for strategy events...';
        }

        async function loadLogs() {
            try {
                const res = await fetch('/api/logs?limit=120');
                const logs = await res.json();
                decisionRows = [];
                for (const row of logs) processLog(row);
            } catch (e) {}
        }

        async function haltBot() { await fetch('/api/halt', { method: 'POST' }); }
        async function resumeBot() { await fetch('/api/resume', { method: 'POST' }); }
        async function toggleMode(isLive) {
            if (modeRequestInFlight) return;
            modeRequestInFlight = true;
            const modeSwitch = document.getElementById('mode-switch');
            modeSwitch.disabled = true;
            try {
                const res = await fetch('/api/mode', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ mode: isLive ? 'live' : 'dry_run' }),
                });
                const data = await res.json();
                if (!data.ok) {
                    alert(data.error || data.message || 'Mode switch failed');
                }
                if (data.status) updateStatus(data.status);
            } catch (e) {
                alert('Mode switch request failed');
            } finally {
                modeRequestInFlight = false;
                modeSwitch.disabled = false;
            }
        }

        // Initialize
        connectWS();
        loadLogs();
        loadMarkets();
        loadTrades();
        loadPositions();
        setInterval(loadPositions, 1000);
        setInterval(loadMarkets, 2000);
        setInterval(loadTrades, 5000);
    </script>
</body>
</html>"""
