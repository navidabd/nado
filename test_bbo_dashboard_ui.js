/* Offline UI logic smoke test: mocked DOM/canvas and local API responses.
 * No packages, external network, browser installation, or trading imports.
 * This exercises logic, not real-browser layout or rendering.
 */
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const html = fs.readFileSync(path.join(__dirname, 'bbo_dashboard.html'), 'utf8');
const code = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const canvasText = [];
const ctx = new Proxy({}, {
  get(target, name) {
    if (name in target) return target[name];
    if (name === 'fillText') return text => canvasText.push(text);
    return () => {};
  },
  set(target, name, value) {target[name] = value; return true;}
});

class Element {
  constructor(id = '') {
    this.id = id; this.style = {}; this.dataset = {}; this.listeners = {};
    this.value = ''; this.textContent = ''; this.children = []; this.checked = true;
    this.offsetWidth = 250; this.offsetHeight = 140;
    this.classes = new Set();
    this.classList = {toggle: (name, enabled) => enabled ? this.classes.add(name) : this.classes.delete(name)};
  }
  addEventListener(name, callback) {this.listeners[name] = callback;}
  emit(name, properties = {}) {assert.ok(this.listeners[name], name); this.listeners[name](properties);}
  getBoundingClientRect() {return {width:1100, height:520, left:0, top:0};}
  getContext() {return ctx;}
  setPointerCapture() {}
  replaceChildren() {this.children = [];}
  append(child) {this.children.push(child);}
}
const elements = new Map([...html.matchAll(/id="([^"]+)"/g)].map(match => [match[1], new Element(match[1])]));
const boxes = [...html.matchAll(/data-series="([^"]+)"/g)].map(match => {
  const box = new Element(); box.dataset.series = match[1]; return box;
});
const windows = [...html.matchAll(/data-window="([^"]+)"/g)].map(match => {
  const button = new Element(); button.dataset.window = match[1]; return button;
});
const stored = new Map(), requests = [];
const base = 1789500000000;
const data = Array.from({length:361}, (_, index) => ({
  t:base + index * 10000, segment:1, mid:.003 + index * .0000001,
  current:.003 + index * .00000009, slow:.003 + index * .00000007,
  long:.003 + index * .00000003
}));
const state = {phase:'Reading BBO logs', error:null, first_ms:data[0].t,
  last_ms:data.at(-1).t, latest:data.at(-1)};
const context = vm.createContext({
  console, Date, Math, JSON, Number, Object, Infinity, AbortController,
  document:{
    getElementById:id => {assert.ok(elements.has(id), id);return elements.get(id);},
    querySelectorAll:selector => selector === '[data-series]' ? boxes : selector === '[data-window]' ? windows : [],
    createElement:() => new Element(), activeElement:null
  },
  window:{devicePixelRatio:1},
  localStorage:{getItem:key => stored.get(key) || null, setItem:(key,value) => stored.set(key,value)},
  ResizeObserver:class {constructor(callback){this.callback=callback;}observe(){this.callback();}},
  setTimeout:() => 1, clearTimeout:() => {},
  fetch:async address => {
    // Refuse any external URL; the page may only ask its own two read-only APIs.
    assert.ok(address === '/api/status' || address.startsWith('/api/history?'), address);
    requests.push(address);
    if(address === '/api/status') return {ok:true, json:async()=>state};
    const query = new URL(address, 'http://localhost').searchParams;
    const start = Number(query.get('start')), end = Number(query.get('end'));
    return {ok:true,json:async()=>({points:data.filter(p=>p.t>=start&&p.t<=end),downsampled:false})};
  }
});
const run = source => vm.runInContext(source, context);
const flush = () => new Promise(resolve => setImmediate(resolve));

async function main() {
  vm.runInContext(code, context);
  await flush(); await flush();
  assert.equal(boxes.length, 4);
  assert.equal(run('points.length'), 360);
  assert.equal(elements.get('value-long').textContent, state.latest.long.toFixed(7));
  assert.ok(requests.includes('/api/status'));
  assert.equal(elements.get('distanceA').value, 'slow');
  assert.equal(elements.get('distanceB').value, 'mid');
  assert.equal(elements.get('distanceValue').textContent,
    ((state.latest.slow-state.latest.mid)/state.latest.mid*10000).toFixed(2)+' bps');
  assert.equal(run('bpsDistance({mid:100,current:101}, "current", "mid")'), 100);
  assert.equal(run('bpsDistance({mid:100,current:99}, "current", "mid")'), -100);
  assert.equal(run('bpsDistance({mid:100}, "mid", "mid")'), 0);
  assert.ok(Number.isNaN(run('bpsDistance({mid:0,current:1}, "current", "mid")')));
  assert.equal(html.match(/<select /g).length, 2);
  assert.equal(html.match(/<option /g).length, 8);

  // All 16 ordered combinations are selectable (including same-line zero).
  for(const a of ['mid','current','slow','long']) for(const b of ['mid','current','slow','long']) {
    elements.get('distanceA').value=a;elements.get('distanceB').value=b;
    elements.get('distanceA').emit('change');
    assert.equal(run('distancePair.a'), a);assert.equal(run('distancePair.b'), b);
    await run('loadHistory()');
    const query=new URL(requests.at(-1),'http://localhost').searchParams;
    assert.equal(query.get('a'),a);assert.equal(query.get('b'),b);
    assert.deepEqual(JSON.parse(stored.get('pump-ema-distance')), {a,b});
  }
  elements.get('distanceA').value='slow';elements.get('distanceB').value='mid';
  elements.get('distanceB').emit('change');

  // Each checkbox updates only its own curve, remembers the selection, and renders.
  for(const box of boxes) {box.checked=false;box.emit('change');}
  assert.ok(canvasText.includes('Check a line above to show it.'));
  assert.equal(JSON.parse(stored.get('pump-ema-visible')).long, false);
  assert.equal(run('bounds'), null);
  assert.ok(run('distanceBounds') !== null);  // Independent of main-line visibility.
  const distanceCanvas=elements.get('distanceChart');
  distanceCanvas.emit('pointermove',{clientX:500,clientY:100});
  assert.equal(elements.get('distanceTooltip').style.display,'block');
  assert.equal(elements.get('distanceTooltip').children.length,4);
  assert.equal(elements.get('tooltip').style.display,'none');
  assert.ok(elements.get('distanceTooltip').children[3].textContent.includes(' bps'));
  const longBox = boxes.find(box => box.dataset.series === 'long');
  longBox.checked=true;longBox.emit('change');
  assert.equal(run('enabled.long'), true);
  assert.equal(run('enabled.mid'), false);
  for(const box of boxes) {box.checked=true;box.emit('change');}

  windows.find(button => button.dataset.window === '300000').emit('click');
  assert.equal(run('span'), 300000);
  assert.equal(run('live'), true);
  await run('loadHistory()');
  const canvas = elements.get('chart');
  canvas.emit('pointermove', {clientX:500,clientY:220});
  assert.equal(elements.get('tooltip').style.display, 'block');
  assert.equal(elements.get('tooltip').children.length, 5);
  assert.equal(elements.get('distanceTooltip').style.display, 'none');
  const beforeDistanceZoom=run('span');
  distanceCanvas.emit('wheel',{clientX:500,deltaY:-100,preventDefault:()=>{}});
  assert.ok(run('span')<beforeDistanceZoom);
  distanceCanvas.emit('pointerdown',{button:0,clientX:500,pointerId:2});
  const beforeDistanceDrag=run('start');
  distanceCanvas.emit('pointermove',{clientX:700,clientY:100});
  assert.ok(run('start')<beforeDistanceDrag);
  distanceCanvas.emit('pointerup');distanceCanvas.emit('dblclick');
  assert.equal(run('live'),true);

  const previous = run('span');
  canvas.emit('wheel', {clientX:500, deltaY:-100, preventDefault:()=>{}});
  assert.ok(run('span') < previous);
  assert.equal(run('live'), false);
  canvas.emit('pointerdown', {button:0,clientX:500,pointerId:1});
  const beforeDrag = run('start');
  canvas.emit('pointermove', {clientX:700,clientY:220});
  assert.ok(run('start') < beforeDrag);
  canvas.emit('pointerup');
  canvas.emit('dblclick');
  assert.equal(run('live'), true);

  elements.get('all').emit('click');
  assert.equal(run('start'), state.first_ms);
  assert.equal(run('live'), false);
  elements.get('from').value = new Date(base+100000).toISOString().slice(0,19);
  elements.get('to').value = new Date(base+200000).toISOString().slice(0,19);
  elements.get('apply').emit('click');
  assert.equal(run('start'), base+100000);
  assert.equal(run('end'), base+200000);
  assert.equal(run('live'), false);
  await run('loadHistory()');
  assert.equal(run('points.length'), 11);

  elements.get('from').value='invalid';elements.get('apply').emit('click');
  assert.ok(elements.get('message').textContent.includes('valid UTC'));
  run('changeRange(start, start+1000, false)');
  assert.equal(run('end-start'), 10000);
  elements.get('live').emit('click');
  assert.equal(run('live'), true);
  assert.ok(!html.includes('<script src='));
  console.log('UI logic OK: four toggles, all 16 bps pairs, exact signed bps math, persistence, linked hover/time range, zoom/drag on both panels, live/history, UTC ranges; no external requests.');
}
main().catch(error => {console.error(error);process.exitCode=1;});
