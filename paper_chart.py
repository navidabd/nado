#!/usr/bin/env python3
"""Public-data-only live strategy chart and approximate paper simulator.

This process never imports nado_client, never reads a wallet/private key, and
never calls an execute endpoint. It subscribes only to public Nado BBO and
public Binance bookTicker data, then serves an in-memory browser dashboard.

Run on the server:
    venv/bin/python paper_chart.py

From your laptop, open an SSH tunnel:
    ssh -L 8765:127.0.0.1:8765 ubuntu@YOUR_SERVER_IP

Then visit http://127.0.0.1:8765 in your laptop browser.
"""

import argparse
import asyncio
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import threading
import time
from urllib.parse import parse_qs, urlparse

import websockets


X18 = 10 ** 18
NADO_WS_URL = "wss://api.prod.nado.xyz/gateway/v1/subscribe"
BINANCE_WS_BASE = "wss://fstream.binance.com/public/ws"
EMA_TERMS = ((1.0, 0.50, 0.50), (10.0, 0.33, 0.33), (60.0, 0.17, 0.17))
WHISPER_FAST_HALFLIFE_SEC = 1.0
WHISPER_SLOW_HALFLIFE_SEC = 5.0

# These are sent to the browser only as initial slider/simulation defaults.
# Moving a slider recomputes the complete in-browser history immediately.
DEFAULT_MIN_SPREAD_BPS = 12.0
DEFAULT_MAX_SPREAD_BPS = 20.0
DEFAULT_DIRECTIONAL_MULT = 2.0
DEFAULT_DIRECTIONAL_FLOOR_BPS = 1.0
DEFAULT_TAKER_EDGE_BPS = 7.0
DEFAULT_STOP_BPS = 50.0
DEFAULT_STOP_COOLDOWN_SEC = 300.0
DEFAULT_MARKOUT_BPS = 20.0
DEFAULT_DECAY_SLOPE = 5.0


class EmaFairValue:
    def __init__(self):
        self.bid_emas = [None] * len(EMA_TERMS)
        self.ask_emas = [None] * len(EMA_TERMS)
        self.last_ts = None

    def update(self, bid, ask, now):
        if self.last_ts is None:
            self.bid_emas = [bid] * len(EMA_TERMS)
            self.ask_emas = [ask] * len(EMA_TERMS)
        else:
            dt = max(now - self.last_ts, 0.0)
            for i, (half_life, _, _) in enumerate(EMA_TERMS):
                alpha = 1.0 - math.exp(-math.log(2.0) * dt / half_life)
                self.bid_emas[i] = bid * alpha + self.bid_emas[i] * (1.0 - alpha)
                self.ask_emas[i] = ask * alpha + self.ask_emas[i] * (1.0 - alpha)
        self.last_ts = now
        bid_num = sum(w * value for (_, w, _), value in zip(EMA_TERMS, self.bid_emas))
        ask_num = sum(w * value for (_, _, w), value in zip(EMA_TERMS, self.ask_emas))
        bid_den = sum(abs(w) for _, w, _ in EMA_TERMS)
        ask_den = sum(abs(w) for _, _, w in EMA_TERMS)
        fair_bid = bid_num / bid_den
        fair_ask = ask_num / ask_den
        if fair_bid > fair_ask:
            fair_bid = fair_ask = (fair_bid + fair_ask) / 2.0
        return fair_bid, fair_ask


class Whisper:
    def __init__(self):
        self.fast = None
        self.slow = None
        self.last_ts = None

    def update(self, bid, ask, now):
        mid = (bid + ask) / 2.0
        if self.last_ts is None:
            self.fast = self.slow = mid
        else:
            dt = max(now - self.last_ts, 0.0)
            af = 1.0 - math.exp(-math.log(2.0) * dt / WHISPER_FAST_HALFLIFE_SEC)
            slow = 1.0 - math.exp(-math.log(2.0) * dt / WHISPER_SLOW_HALFLIFE_SEC)
            self.fast = mid * af + self.fast * (1.0 - af)
            self.slow = mid * slow + self.slow * (1.0 - slow)
        self.last_ts = now
        return self.fast - self.slow


class ObserverState:
    def __init__(self, max_points):
        self.lock = threading.Lock()
        self.points = deque(maxlen=max_points)
        self.nado_bbo = None
        self.binance_bbo = None
        self.nado_connected = False
        self.binance_connected = False
        self.status = "Starting public feeds"

    def set_feed(self, feed, connected, bbo=None):
        with self.lock:
            changed = getattr(self, f"{feed}_connected") != connected
            setattr(self, f"{feed}_connected", connected)
            if bbo is not None:
                setattr(self, f"{feed}_bbo", bbo)
            elif not connected:
                setattr(self, f"{feed}_bbo", None)
        if changed:
            print(f"{feed.capitalize()} public feed {'connected' if connected else 'disconnected'}.")

    def add_point(self, point):
        with self.lock:
            self.points.append(point)
            self.status = "Live"

    def snapshot(self, since, meta):
        with self.lock:
            points = list(self.points)
            if since:
                points = [p for p in points if p["t"] > since]
            return {
                "status": self.status,
                "nado_connected": self.nado_connected,
                "binance_connected": self.binance_connected,
                "points": points,
                "meta": meta,
            }


async def nado_feed(state, product_id, ws_url):
    while True:
        try:
            async with websockets.connect(
                ws_url,
                extra_headers={"Sec-WebSocket-Extensions": "permessage-deflate"},
            ) as ws:
                await ws.send(json.dumps({
                    "method": "subscribe",
                    "stream": {"type": "best_bid_offer", "product_id": product_id},
                    "id": 1,
                }))
                state.set_feed("nado", True)

                async def ping_loop():
                    while True:
                        await asyncio.sleep(20)
                        await ws.send(json.dumps({
                            "method": "ping", "id": 0,
                            "client_time": str(int(time.time() * 1000)),
                        }))

                ping_task = asyncio.create_task(ping_loop())
                try:
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                            if msg.get("type") != "best_bid_offer":
                                continue
                            bid = float(msg["bid_price"]) / X18
                            ask = float(msg["ask_price"]) / X18
                            if bid > 0 and ask >= bid:
                                state.set_feed("nado", True, (bid, ask, time.time()))
                        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                            continue
                finally:
                    ping_task.cancel()
        except Exception as exc:
            with state.lock:
                state.status = f"Nado reconnecting: {exc!r}"
        finally:
            state.set_feed("nado", False)
        await asyncio.sleep(5)


async def binance_feed(state, symbol, ws_base):
    url = f"{ws_base}/{symbol.lower()}@bookTicker"
    while True:
        try:
            async with websockets.connect(url) as ws:
                state.set_feed("binance", True)
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                        bid = float(msg["b"])
                        ask = float(msg["a"])
                        if bid > 0 and ask >= bid:
                            state.set_feed("binance", True, (bid, ask, time.time()))
                    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                        continue
        except Exception as exc:
            with state.lock:
                state.status = f"Binance reconnecting: {exc!r}"
        finally:
            state.set_feed("binance", False)
        await asyncio.sleep(5)


async def sampler(state, sample_sec):
    fair_value = EmaFairValue()
    whisper = Whisper()
    while True:
        await asyncio.sleep(sample_sec)
        with state.lock:
            nado = state.nado_bbo
            binance = state.binance_bbo
            nado_connected = state.nado_connected
            binance_connected = state.binance_connected
        if not nado_connected or nado is None:
            continue

        now = time.time()
        bid, ask, _ = nado
        fair_bid, fair_ask = fair_value.update(bid, ask, now)
        whisper_value = 0.0
        if binance_connected and binance is not None and now - binance[2] <= 5.0:
            whisper_value = whisper.update(binance[0], binance[1], now)

        adjusted_bid = fair_bid + whisper_value
        adjusted_ask = fair_ask + whisper_value
        venue = (bid + ask) / 2.0
        fair = (adjusted_bid + adjusted_ask) / 2.0
        edge = ((fair / venue) - 1.0) * 10_000.0
        buy_edge = ((adjusted_bid / ask) - 1.0) * 10_000.0
        sell_edge = ((bid / adjusted_ask) - 1.0) * 10_000.0
        state.add_point({
            "t": round(now, 3), "bid": bid, "ask": ask, "venue": venue,
            "fair_bid": adjusted_bid, "fair_ask": adjusted_ask, "fair": fair,
            "edge": edge, "buy_edge": buy_edge, "sell_edge": sell_edge,
            "whisper": whisper_value,
        })


async def run_feeds(state, args):
    await asyncio.gather(
        nado_feed(state, args.product_id, args.nado_ws),
        binance_feed(state, args.binance_symbol, args.binance_ws_base),
        sampler(state, args.sample_ms / 1000.0),
    )


DASHBOARD_HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Nado paper observer</title>
<style>
:root{color-scheme:dark;--bg:#0b1020;--panel:#131a2d;--grid:#29324b;--text:#e8edf8;--muted:#94a3b8;--cyan:#55d6ff;--green:#45df91;--red:#ff6577;--orange:#ffb454;--purple:#c084fc}
*{box-sizing:border-box} body{margin:0;background:var(--bg);color:var(--text);font:14px system-ui,sans-serif}.wrap{max-width:1500px;margin:auto;padding:18px}.top{display:flex;gap:14px;align-items:center;flex-wrap:wrap}.title{font-size:21px;font-weight:700;margin-right:auto}.pill{padding:6px 10px;border-radius:999px;background:var(--panel);color:var(--muted)}.ok{color:var(--green)}.bad{color:var(--red)}.controls{display:grid;grid-template-columns:repeat(auto-fit,minmax(185px,1fr));gap:10px;margin:14px 0}.card,.results{background:var(--panel);border:1px solid #202942;border-radius:10px;padding:11px}.card label{display:block;color:var(--muted);font-size:12px;margin-bottom:7px}.value{font-size:18px;font-weight:700}input[type=range]{width:100%}input[type=number],select{width:100%;background:#0d1425;color:var(--text);border:1px solid #34405f;padding:7px;border-radius:6px}.checks label{display:flex;align-items:center;gap:7px;color:var(--text);font-size:13px;margin:7px 0}.results{overflow-x:auto;margin:14px 0}.results h3{font-size:14px;margin:0 0 9px;color:var(--muted)}table{width:100%;border-collapse:collapse;min-width:950px}th,td{padding:8px 9px;border-top:1px solid #29324b;text-align:right;white-space:nowrap}th:first-child,td:first-child{text-align:left}th{font-size:11px;color:var(--muted);font-weight:600}.sub{display:block;color:var(--muted);font-size:11px;margin-top:2px}.pos{color:var(--green)}.neg{color:var(--red)}.chart{background:var(--panel);border:1px solid #202942;border-radius:10px;padding:10px;margin-top:10px}.chart h3{font-size:14px;margin:0 0 8px;color:var(--muted)}canvas{display:block;width:100%;height:285px}.legend{display:flex;gap:16px;flex-wrap:wrap;color:var(--muted);font-size:12px;margin:5px 0}.dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:5px}.note{color:var(--muted);line-height:1.5;margin-top:12px}.warn{color:var(--orange)}
</style></head><body><div class="wrap">
<div class="top"><div class="title" id="title">Nado paper observer</div><div class="pill" id="status">Connecting…</div><div class="pill" id="feeds">Feeds</div></div>
<div class="controls">
 <div class="card"><label>Minimum maker spread (bps)</label><div class="value" id="minSpreadOut"></div><input id="minSpread" type="range" min="1" max="30" step="0.5"></div>
 <div class="card"><label>Resulting maker threshold</label><div class="value" id="makerThreshold"></div><div class="note">Directional multiplier × effective spread</div></div>
 <div class="card"><label>Taker required edge (bps)</label><div class="value" id="takerOut"></div><input id="taker" type="range" min="1" max="40" step="0.5"></div>
 <div class="card"><label>Strategies enabled everywhere</label><div class="checks"><label><input id="combinedMaker" type="checkbox" checked>Maker entries</label><label><input id="combinedTaker" type="checkbox" checked>Taker entries</label></div></div>
 <div class="card"><label>Maker fee per fill (bps)</label><input id="makerFee" type="number" min="0" max="100" step="0.1" value="1.0"></div>
 <div class="card"><label>Taker fee per fill (bps)</label><input id="takerFee" type="number" min="0" max="100" step="0.1" value="3.5"></div>
 <div class="card"><label>Paper notional per position ($)</label><input id="notional" type="number" min="1" step="1" value="100"></div>
 <div class="card"><label>Events shown on chart</label><select id="eventMode"><option value="maker">Maker-only run</option><option value="taker">Taker-only run</option><option value="both" selected>Combined run</option></select></div>
 <div class="card"><label>Visible window</label><select id="window"><option value="5">5 minutes</option><option value="15" selected>15 minutes</option><option value="30">30 minutes</option><option value="60">1 hour</option><option value="360">6 hours</option></select></div>
</div>
<div class="results"><h3>Independent paper results — all stored session history</h3>
 <table><thead><tr><th>Simulation</th><th>Entries</th><th>Completed</th><th>Net W / L / Flat</th><th>Stops</th><th>Gross total</th><th>Fees total</th><th>Net total</th><th>Net average</th><th>Current position</th></tr></thead><tbody id="resultRows"></tbody></table>
</div>
<div class="chart"><h3>Maker edge through time (bps)</h3><div class="legend"><span><i class="dot" style="background:var(--cyan)"></i>maker edge</span><span><i class="dot" style="background:var(--orange)"></i>maker thresholds</span><span><i class="dot" style="background:var(--purple)"></i>strongest taker edge</span><span><i class="dot" style="background:var(--red)"></i>paper events</span></div><canvas id="edgeChart"></canvas></div>
<div class="chart"><h3>Price and hypothetical neutral maker quotes</h3><div class="legend"><span><i class="dot" style="background:white"></i>Nado mid</span><span><i class="dot" style="background:var(--green)"></i>paper maker bid</span><span><i class="dot" style="background:var(--red)"></i>paper maker ask</span><span><i class="dot" style="background:var(--cyan)"></i>adjusted fair</span></div><canvas id="priceChart"></canvas></div>
<div class="note"><span class="warn">Paper-only approximation:</span> a maker fill is counted only when Nado BBO crosses the previous hypothetical quote. Maker-only and taker-only are separate entry simulations; either may exit passively through the maker reduction logic, while stops use a taker exit. Combined follows one shared position timeline, so it is intentionally not the sum of the other two. Fees use the editable per-fill assumptions above; dollar values assume the same fixed notional for every completed position. Depth, queue position, latency, partial fills, slippage and rate limits remain unknown. All history is held in memory and disappears when this process stops.</div>
</div>
<script>
const points=[]; let meta=null; let lastTs=0;
const $=id=>document.getElementById(id);
function val(id){return Number($(id).value)}
function derived(p){
 const raw=((p.fair_ask-p.fair_bid)/p.fair)*10000;
 const spread=Math.max(val('minSpread'),Math.min(meta.max_spread_bps,raw));
 const threshold=Math.max(meta.directional_floor_bps,meta.directional_mult*spread);
 return {spread,threshold,bid:p.fair/(1+threshold/10000),ask:p.fair/(1-threshold/10000)};
}
function simulate(ps,mode){
 let side=0,entry=0,entrySource='',stop=0,prevEntry=null,prevExit=null,cooldownUntil=0;
 let entries=0,stops=0; const trades=[],events=[];
 const allowMaker=$('combinedMaker').checked&&(mode==='maker'||mode==='both');
 const allowTaker=$('combinedTaker').checked&&(mode==='taker'||mode==='both');
 for(const p of ps){
  const d=derived(p);
  if(p.t<cooldownUntil){prevEntry=null;prevExit=null;continue}
  if(side){
   let exit=null,kind='EXIT';
   if(side>0 && p.bid<=stop){exit=p.bid;kind='STOP'}
   if(side<0 && p.ask>=stop){exit=p.ask;kind='STOP'}
   if(exit===null && prevExit!==null){
    if(side>0 && p.bid>=prevExit) exit=prevExit;
    if(side<0 && p.ask<=prevExit) exit=prevExit;
   }
   if(exit!==null){
    const gross=(side>0?(exit-entry):(entry-exit))/entry*10000;
    const exitSource=kind==='STOP'?'T':'M';
    const fee=(entrySource==='M'?val('makerFee'):val('takerFee'))+(exitSource==='M'?val('makerFee'):val('takerFee'));
    trades.push({gross,fee,net:gross-fee,entrySource,exitSource,stop:kind==='STOP'});
    events.push({t:p.t,y:p.edge,kind});
    if(kind==='STOP'){stops++;cooldownUntil=p.t+meta.stop_cooldown_sec}
    side=0;entry=0;entrySource='';stop=0;prevExit=null;prevEntry=null;continue;
   }
   const markout=Math.abs(p.fair-entry)/entry*10000;
   const profitable=(side>0&&p.fair>=entry)||(side<0&&p.fair<=entry);
   const effective=profitable?Math.min(Math.sqrt(markout),markout):markout;
   const ratio=Math.max(0,Math.min(1,effective/meta.markout_bps));
   const redSpread=d.spread*Math.pow(1-ratio,meta.decay_slope);
   prevExit=side>0?p.venue*(1+redSpread/10000):p.venue*(1-redSpread/10000);
   continue;
  }
  let newSide=0,fill=0,kind='';
  if(allowMaker&&prevEntry){
   const buyTouch=p.ask<=prevEntry.bid, sellTouch=p.bid>=prevEntry.ask;
   if(buyTouch&&!sellTouch){newSide=1;fill=prevEntry.bid;kind='M'}
   else if(sellTouch&&!buyTouch){newSide=-1;fill=prevEntry.ask;kind='M'}
  }
  if(!newSide&&allowTaker){
   const buy=p.buy_edge>val('taker'),sell=p.sell_edge>val('taker');
   if(buy||sell){newSide=buy&&(!sell||p.buy_edge>=p.sell_edge)?1:-1;fill=newSide>0?p.ask:p.bid;kind='T'}
  }
  if(newSide){
   side=newSide;entry=fill;entrySource=kind;stop=entry*(side>0?1-meta.stop_bps/10000:1+meta.stop_bps/10000);
   entries++;events.push({t:p.t,y:p.edge,kind});prevEntry=null;
  }else prevEntry={bid:d.bid,ask:d.ask};
 }
 const totalGross=trades.reduce((a,t)=>a+t.gross,0),totalFees=trades.reduce((a,t)=>a+t.fee,0),totalNet=trades.reduce((a,t)=>a+t.net,0);
 return {side,entry,stop,entries,stops,trades,events,totalGross,totalFees,totalNet,
  wins:trades.filter(t=>t.net>0).length,losses:trades.filter(t=>t.net<0).length,flats:trades.filter(t=>t.net===0).length,
  avgNet:trades.length?totalNet/trades.length:null};
}
function resultValue(bps,signed=false,cost=false){
 const dollars=bps*val('notional')/10000,sign=signed&&bps>0?'+':'',dollarText=dollars<0?'-$'+Math.abs(dollars).toFixed(4):sign+'$'+dollars.toFixed(4);
 return `<span class="${cost?'warn':bps>0?'pos':bps<0?'neg':''}">${sign}${bps.toFixed(2)} bps<span class="sub">${dollarText}</span></span>`;
}
function positionText(sim){return sim.side?(sim.side>0?'Long ':'Short ')+sim.entry.toFixed(6)+' / SL '+sim.stop.toFixed(6):'Flat'}
function resultRow(label,sim){
 return `<tr><td>${label}</td><td>${sim.entries}</td><td>${sim.trades.length}</td><td>${sim.wins} / ${sim.losses} / ${sim.flats}</td><td>${sim.stops}</td><td>${resultValue(sim.totalGross,true)}</td><td>${resultValue(sim.totalFees,false,true)}</td><td>${resultValue(sim.totalNet,true)}</td><td>${sim.avgNet===null?'—':resultValue(sim.avgNet,true)}</td><td>${positionText(sim)}</td></tr>`;
}
function setupCanvas(c){const r=c.getBoundingClientRect(),d=devicePixelRatio||1;c.width=r.width*d;c.height=r.height*d;const x=c.getContext('2d');x.setTransform(d,0,0,d,0,0);return {x,w:r.width,h:r.height}}
function line(ctx,ps,xFn,yFn,color,width=1.5,dash=[]){ctx.beginPath();ctx.setLineDash(dash);let started=false;for(const p of ps){const y=yFn(p);if(!Number.isFinite(y))continue;const x=xFn(p);if(!started){ctx.moveTo(x,y);started=true}else ctx.lineTo(x,y)}ctx.strokeStyle=color;ctx.lineWidth=width;ctx.stroke();ctx.setLineDash([])}
function frame(ctx,w,h,minY,maxY,start,end,decimals){
 const L=60,R=12,T=10,B=25,W=w-L-R,H=h-T-B;
 ctx.clearRect(0,0,w,h);ctx.strokeStyle='#29324b';ctx.fillStyle='#94a3b8';ctx.font='11px system-ui';ctx.textAlign='right';
 for(let i=0;i<=4;i++){const y=T+H*i/4,v=maxY-(maxY-minY)*i/4;ctx.beginPath();ctx.moveTo(L,y);ctx.lineTo(w-R,y);ctx.stroke();ctx.fillText(v.toFixed(decimals),L-6,y+4)}
 const xf=t=>L+(t-start)/(end-start||1)*W,yf=v=>T+(maxY-v)/(maxY-minY||1)*H;return {xf,yf,L,R,T,B,W,H};
}
function draw(){if(!meta||!points.length)return;
 const end=points[points.length-1].t,start=end-val('window')*60,ps=points.filter(p=>p.t>=start);if(!ps.length)return;
 const sims={maker:simulate(points,'maker'),taker:simulate(points,'taker'),both:simulate(points,'both')};
 const sim=sims[$('eventMode').value];let makerMax=0,bound=5;
 for(const p of ps){makerMax=Math.max(makerMax,derived(p).threshold);bound=Math.max(bound,Math.abs(p.edge),Math.abs(p.buy_edge),Math.abs(p.sell_edge))}bound=Math.max(bound,makerMax)*1.12;
 $('minSpreadOut').textContent=val('minSpread').toFixed(1)+' bps';$('takerOut').textContent=val('taker').toFixed(1)+' bps';$('makerThreshold').textContent=makerMax.toFixed(1)+' bps';
 const makerOn=$('combinedMaker').checked,takerOn=$('combinedTaker').checked;
 $('resultRows').innerHTML=resultRow(makerOn?'Maker-only entries':'Maker-only (disabled)',sims.maker)+resultRow(takerOn?'Taker-only entries':'Taker-only (disabled)',sims.taker)+resultRow('Combined shared timeline',sims.both);
 let c=setupCanvas($('edgeChart'));const f=frame(c.x,c.w,c.h,-bound,bound,start,end,1);
 c.x.fillStyle='rgba(69,223,145,.055)';c.x.fillRect(f.L,f.T,f.W,f.yf(makerMax)-f.T);c.x.fillStyle='rgba(255,101,119,.055)';c.x.fillRect(f.L,f.yf(-makerMax),f.W,f.T+f.H-f.yf(-makerMax));
 line(c.x,ps,p=>f.xf(p.t),p=>f.yf(p.edge),'#55d6ff',1.7);line(c.x,ps,p=>f.xf(p.t),p=>f.yf(derived(p).threshold),'#ffb454',1,[5,4]);line(c.x,ps,p=>f.xf(p.t),p=>f.yf(-derived(p).threshold),'#ffb454',1,[5,4]);
 line(c.x,ps,p=>f.xf(p.t),p=>f.yf(p.buy_edge>=p.sell_edge?p.buy_edge:-p.sell_edge),'#c084fc',1.1);
 for(const e of sim.events){c.x.fillStyle=e.kind==='STOP'?'#ff6577':'#fff';c.x.beginPath();c.x.arc(f.xf(e.t),f.yf(e.y),e.kind==='STOP'?5:3,0,Math.PI*2);c.x.fill()}
 c=setupCanvas($('priceChart'));let lo=Infinity,hi=-Infinity;for(const p of ps){const d=derived(p);for(const v of [p.bid,p.ask,p.fair,d.bid,d.ask]){lo=Math.min(lo,v);hi=Math.max(hi,v)}}const pad=(hi-lo||hi*.001)*.08,g=frame(c.x,c.w,c.h,lo-pad,hi+pad,start,end,6);
 line(c.x,ps,p=>g.xf(p.t),p=>g.yf(p.venue),'#ffffff',1.3);line(c.x,ps,p=>g.xf(p.t),p=>g.yf(p.fair),'#55d6ff',1.2);line(c.x,ps,p=>g.xf(p.t),p=>g.yf(derived(p).bid),'#45df91',1.1);line(c.x,ps,p=>g.xf(p.t),p=>g.yf(derived(p).ask),'#ff6577',1.1);
}
async function poll(){try{const r=await fetch('/api/data?since='+lastTs,{cache:'no-store'}),d=await r.json();meta=d.meta;$('title').textContent=meta.market+' paper observer';$('status').textContent=d.status;$('status').className='pill '+(d.status==='Live'?'ok':'bad');$('feeds').textContent='Nado '+(d.nado_connected?'●':'○')+'  Binance '+(d.binance_connected?'●':'○');$('feeds').className='pill '+(d.nado_connected?'ok':'bad');for(const p of d.points){points.push(p);lastTs=Math.max(lastTs,p.t)}while(points.length>50000)points.shift();draw()}catch(e){$('status').textContent='Dashboard error: '+e;$('status').className='pill bad'}setTimeout(poll,1000)}
for(const id of ['minSpread','taker','makerFee','takerFee','notional','combinedMaker','combinedTaker','eventMode','window'])$(id).addEventListener('input',draw);window.addEventListener('resize',draw);
fetch('/api/data').then(r=>r.json()).then(d=>{meta=d.meta;$('minSpread').value=meta.min_spread_bps;$('taker').value=meta.taker_edge_bps;poll()});
</script></body></html>"""


def make_handler(state, meta):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/":
                body = DASHBOARD_HTML.encode("utf-8")
                content_type = "text/html; charset=utf-8"
            elif parsed.path == "/api/data":
                try:
                    since = float(parse_qs(parsed.query).get("since", ["0"])[0])
                except ValueError:
                    since = 0.0
                body = json.dumps(state.snapshot(since, meta), separators=(",", ":")).encode("utf-8")
                content_type = "application/json"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    return Handler


def parse_args():
    parser = argparse.ArgumentParser(description="Read-only Nado strategy observer")
    parser.add_argument("--market", default="PUMP/USD")
    parser.add_argument("--product-id", type=int, default=30)
    parser.add_argument("--binance-symbol", default="pumpusdt")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--sample-ms", type=int, default=500)
    parser.add_argument("--history-hours", type=float, default=6.0)
    parser.add_argument("--nado-ws", default=NADO_WS_URL)
    parser.add_argument("--binance-ws-base", default=BINANCE_WS_BASE)
    return parser.parse_args()


def main():
    args = parse_args()
    max_points = max(100, int(args.history_hours * 3600 / (args.sample_ms / 1000.0)))
    state = ObserverState(max_points)
    meta = {
        "market": args.market,
        "product_id": args.product_id,
        "binance_symbol": args.binance_symbol,
        "min_spread_bps": DEFAULT_MIN_SPREAD_BPS,
        "max_spread_bps": DEFAULT_MAX_SPREAD_BPS,
        "directional_mult": DEFAULT_DIRECTIONAL_MULT,
        "directional_floor_bps": DEFAULT_DIRECTIONAL_FLOOR_BPS,
        "taker_edge_bps": DEFAULT_TAKER_EDGE_BPS,
        "stop_bps": DEFAULT_STOP_BPS,
        "stop_cooldown_sec": DEFAULT_STOP_COOLDOWN_SEC,
        "markout_bps": DEFAULT_MARKOUT_BPS,
        "decay_slope": DEFAULT_DECAY_SLOPE,
    }

    feed_thread = threading.Thread(
        target=lambda: asyncio.run(run_feeds(state, args)), daemon=True,
    )
    feed_thread.start()

    server = ThreadingHTTPServer((args.host, args.port), make_handler(state, meta))
    print("Read-only observer: no wallet, private key, or order endpoints are used.")
    print(f"Watching {args.market} (Nado product {args.product_id}, Binance {args.binance_symbol}).")
    print(f"Dashboard listening on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nObserver stopped.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
