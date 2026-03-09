"""
Live BTC Bid/Ask Dashboard
Requirements: pip install websockets dash plotly
"""

import asyncio
import threading
import json
from collections import deque
from datetime import datetime

import websockets
import dash
from dash import dcc, html, Input, Output
import plotly.graph_objects as go

# ── Config ────────────────────────────────────────────────────────────────────
MAX_POINTS = 500
UPDATE_MS  = 100   # dashboard refresh interval (ms)

EXCHANGES = ['Binance', 'Kraken', 'Coinbase', 'OKX', 'Bybit']
COLORS = {
    'Binance':  '#F3BA2F',
    'Kraken':   '#8B5CF6',
    'Coinbase': '#3B82F6',
    'OKX':      '#22D3EE',
    'Bybit':    '#F97316',
}

# ── Shared state ──────────────────────────────────────────────────────────────
data = {
    ex: {
        'bid':   None,
        'ask':   None,
        'times': deque(maxlen=MAX_POINTS),
        'bids':  deque(maxlen=MAX_POINTS),
        'asks':  deque(maxlen=MAX_POINTS),
    }
    for ex in EXCHANGES
}
lock = threading.Lock()


_first_tick = set()

def _update(exchange, bid, ask):
    now = datetime.now()
    if exchange not in _first_tick:
        _first_tick.add(exchange)
        print(f"[{exchange}] first tick  bid={bid}  ask={ask}")
    with lock:
        data[exchange]['bid'] = bid
        data[exchange]['ask'] = ask
        data[exchange]['times'].append(now)
        data[exchange]['bids'].append(bid)
        data[exchange]['asks'].append(ask)


# ── WebSocket handlers ────────────────────────────────────────────────────────
WS_OPTS = dict(ping_interval=None, ping_timeout=None)


async def binance_ws():
    url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
    while True:
        try:
            async with websockets.connect(url, **WS_OPTS) as ws:
                async for raw in ws:
                    d = json.loads(raw)
                    if 'b' in d and 'a' in d:
                        _update('Binance', float(d['b']), float(d['a']))
        except Exception as e:
            print(f"[Binance] {e}")
            await asyncio.sleep(2)


async def kraken_ws():
    url = "wss://ws.kraken.com"
    sub = json.dumps({"event": "subscribe", "pair": ["XBT/USD"],
                      "subscription": {"name": "ticker"}})
    while True:
        try:
            async with websockets.connect(url, **WS_OPTS) as ws:
                await ws.send(sub)
                async for raw in ws:
                    d = json.loads(raw)
                    if isinstance(d, list) and len(d) >= 2 and isinstance(d[1], dict):
                        t = d[1]
                        if 'b' in t and 'a' in t:
                            _update('Kraken', float(t['b'][0]), float(t['a'][0]))
        except Exception as e:
            print(f"[Kraken] {e}")
            await asyncio.sleep(2)


async def coinbase_ws():
    url = "wss://advanced-trade-ws.coinbase.com"
    sub = json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"],
                      "channel": "ticker"})
    while True:
        try:
            async with websockets.connect(url, **WS_OPTS) as ws:
                await ws.send(sub)
                async for raw in ws:
                    d = json.loads(raw)
                    if d.get('channel') == 'ticker':
                        for ev in d.get('events', []):
                            for t in ev.get('tickers', []):
                                bid = float(t.get('best_bid', 0) or 0)
                                ask = float(t.get('best_ask', 0) or 0)
                                if bid and ask:
                                    _update('Coinbase', bid, ask)
        except Exception as e:
            print(f"[Coinbase] {e}")
            await asyncio.sleep(2)


async def okx_ws():
    url = "wss://ws.okx.com:8443/ws/v5/public"
    sub = json.dumps({"op": "subscribe",
                      "args": [{"channel": "tickers", "instId": "BTC-USDT"}]})
    while True:
        try:
            async with websockets.connect(url, **WS_OPTS) as ws:
                await ws.send(sub)
                async for raw in ws:
                    if raw == 'ping':
                        await ws.send('pong')
                        continue
                    d = json.loads(raw)
                    if d.get('arg', {}).get('channel') == 'tickers':
                        for item in d.get('data', []):
                            bid = float(item.get('bidPx', 0) or 0)
                            ask = float(item.get('askPx', 0) or 0)
                            if bid and ask:
                                _update('OKX', bid, ask)
        except Exception as e:
            print(f"[OKX] {e}")
            await asyncio.sleep(2)


async def bybit_ws():
    url = "wss://stream.bybit.com/v5/public/spot"
    sub = json.dumps({"op": "subscribe", "args": ["tickers.BTCUSDT"]})
    while True:
        try:
            async with websockets.connect(url, **WS_OPTS) as ws:
                await ws.send(sub)
                async for raw in ws:
                    d = json.loads(raw)
                    if d.get('topic') == 'tickers.BTCUSDT':
                        item = d.get('data', {})
                        bid = float(item.get('bid1Price', 0) or 0)
                        ask = float(item.get('ask1Price', 0) or 0)
                        if bid and ask:
                            _update('Bybit', bid, ask)
        except Exception as e:
            print(f"[Bybit] {e}")
            await asyncio.sleep(2)


def _run_ws():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(asyncio.gather(
        binance_ws(), kraken_ws(), coinbase_ws(), okx_ws(), bybit_ws()
    ))


# ── Dash layout ───────────────────────────────────────────────────────────────
BG      = '#0d1117'
CARD_BG = '#161b22'
BORDER  = '#30363d'
TEXT    = '#c9d1d9'
GREEN   = '#3FB950'
RED     = '#F85149'

app = dash.Dash(__name__, title="BTC Live Dashboard")
app.layout = html.Div(style={'backgroundColor': BG, 'minHeight': '100vh',
                              'padding': '20px', 'fontFamily': 'monospace'}, children=[

    html.H1("BTC Live Bid/Ask Dashboard",
            style={'textAlign': 'center', 'color': '#58A6FF',
                   'marginBottom': '20px', 'fontSize': '24px'}),

    # ── Price cards
    html.Div(id='cards', style={
        'display': 'flex', 'justifyContent': 'center',
        'gap': '16px', 'flexWrap': 'wrap', 'marginBottom': '24px'
    }),

    # ── Bid/Ask price chart
    dcc.Graph(id='price-chart', config={'displayModeBar': False},
              style={'height': '420px', 'marginBottom': '16px'}),

    # ── Spread chart
    dcc.Graph(id='spread-chart', config={'displayModeBar': False},
              style={'height': '260px'}),

    dcc.Interval(id='tick', interval=500, n_intervals=0),
])


def _card(exchange):
    ex = data[exchange]
    bid, ask = ex['bid'], ex['ask']
    spread = (ask - bid) if bid and ask else None
    c = COLORS[exchange]
    return html.Div(style={
        'backgroundColor': CARD_BG, 'border': f'1px solid {c}',
        'borderRadius': '10px', 'padding': '14px 20px',
        'minWidth': '160px', 'textAlign': 'center',
    }, children=[
        html.Div(exchange, style={'color': c, 'fontWeight': 'bold',
                                   'fontSize': '13px', 'marginBottom': '8px'}),
        html.Div(f"${bid:,.2f}" if bid else "—",
                 style={'color': GREEN, 'fontSize': '18px', 'fontWeight': 'bold'}),
        html.Div("bid", style={'color': '#6E7681', 'fontSize': '11px'}),
        html.Div(f"${ask:,.2f}" if ask else "—",
                 style={'color': RED, 'fontSize': '18px', 'fontWeight': 'bold',
                        'marginTop': '4px'}),
        html.Div("ask", style={'color': '#6E7681', 'fontSize': '11px'}),
        html.Div(f"spread  ${spread:.2f}" if spread else "spread  —",
                 style={'color': '#8B949E', 'fontSize': '11px', 'marginTop': '8px'}),
    ])


def _base_layout(title):
    return dict(
        title=dict(text=title, font=dict(color=TEXT, size=14)),
        plot_bgcolor=BG, paper_bgcolor=CARD_BG,
        font=dict(color=TEXT, family='monospace', size=11),
        xaxis=dict(gridcolor=BORDER, showgrid=True),
        yaxis=dict(gridcolor=BORDER, showgrid=True, tickprefix='$',
                   tickformat=',.0f'),
        legend=dict(bgcolor=CARD_BG, bordercolor=BORDER, borderwidth=1,
                    orientation='h', yanchor='bottom', y=1.02,
                    xanchor='right', x=1),
        margin=dict(l=70, r=20, t=60, b=40),
        hovermode='x unified',
    )


@app.callback(
    Output('cards',        'children'),
    Output('price-chart',  'figure'),
    Output('spread-chart', 'figure'),
    Input('tick',          'n_intervals'),
)
def refresh(_):
    try:
     return _refresh_inner()
    except Exception as e:
        import traceback; traceback.print_exc()
        raise

def _refresh_inner():
    with lock:
        snap = {
            ex: {
                'bid':   data[ex]['bid'],
                'ask':   data[ex]['ask'],
                'times': list(data[ex]['times']),
                'bids':  list(data[ex]['bids']),
                'asks':  list(data[ex]['asks']),
            }
            for ex in EXCHANGES
        }

    # Cards
    cards = [_card(ex) for ex in EXCHANGES]

    # Price chart
    price_fig = go.Figure()
    for ex in EXCHANGES:
        s = snap[ex]
        if not s['times']:
            continue
        c = COLORS[ex]
        price_fig.add_trace(go.Scatter(
            x=s['times'], y=s['bids'],
            name=f'{ex} Bid', line=dict(color=c, width=1.5, dash='solid'),
            mode='lines',
        ))
        price_fig.add_trace(go.Scatter(
            x=s['times'], y=s['asks'],
            name=f'{ex} Ask', line=dict(color=c, width=1.5, dash='dot'),
            mode='lines',
        ))
    price_fig.update_layout(**_base_layout('Bid & Ask Prices — Live'))

    # Spread chart
    spread_fig = go.Figure()
    for ex in EXCHANGES:
        s = snap[ex]
        if not s['times'] or len(s['bids']) != len(s['asks']):
            continue
        spreads = [a - b for a, b in zip(s['asks'], s['bids'])]
        # rgba fill: parse hex color and add alpha
        hex_c = COLORS[ex].lstrip('#')
        r, g, b_val = int(hex_c[0:2], 16), int(hex_c[2:4], 16), int(hex_c[4:6], 16)
        fill_color = f'rgba({r},{g},{b_val},0.08)'
        spread_fig.add_trace(go.Scatter(
            x=s['times'], y=spreads,
            name=ex, line=dict(color=COLORS[ex], width=1.5),
            mode='lines', fill='tozeroy', fillcolor=fill_color,
        ))
    layout = _base_layout('Bid-Ask Spread — Live')
    layout['yaxis']['tickformat'] = '.2f'
    layout['yaxis']['tickprefix'] = '$'
    layout['yaxis']['title'] = 'USD'
    spread_fig.update_layout(**layout)

    return cards, price_fig, spread_fig




# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == '__main__':
    threading.Thread(target=_run_ws, daemon=True).start()
    print("Dashboard → http://127.0.0.1:8050")
    app.run(debug=True, host='127.0.0.1', port=8050)
