// shim.js: runs a built page's script in a minimal DOM, without a browser. Every chart box is drawn at two widths
// (560 and 380 px). Counts attribute and text values that contain NaN or undefined, the usual sign of a chart that
// read a field the data doesn't have.
const fs = require('fs');
function load(file) {
  const html = fs.readFileSync(file, 'utf8');
  const part = id => html.split(`<script id="${id}" type="application/json">`)[1].split('</script>')[0];
  const data = part('bench-data'), notes = part('bench-notes');
  const js = html.split('<script>')[1].split('</script>')[0];
  const st = { count: 0, bad: 0, listeners: [], byId: {} };
  const report = (what, tag, v) => { st.bad++; if (st.bad < 15) console.log('BAD', what, tag, v.slice(0, 120)); };
  class El {
    constructor(tag) { this.tagName = tag; this.children = []; this.attrs = {}; this.style = {}; this._text = ''; this.classList = { toggle() {}, add() {}, remove() {} }; }
    setAttribute(k, v) { const sv = String(v); if (/NaN|undefined/.test(sv) && !/aria/.test(k)) report('ATTR', this.tagName + ' ' + k, sv); this.attrs[k] = sv; }
    getAttribute(k) { return this.attrs[k]; }
    appendChild(c) { this.children.push(c); st.count++; return c; }
    replaceChildren() { this.children = []; }
    addEventListener(t, fn) { (this._ls = this._ls || {}); (this._ls[t] = this._ls[t] || []).push(fn); st.listeners.push(this); }
    get firstChild() { return this.children[0]; }
    get lastChild() { return this.children[this.children.length - 1]; }
    get parentNode() { return new El('div'); }
    set textContent(v) { this._text = String(v); if (/NaN|undefined/.test(this._text)) report('TEXT', this.tagName, this._text); }
    get textContent() { return this._id === 'bench-data' ? data : this._id === 'bench-notes' ? notes : this._text; }
    set className(v) { this.attrs.class = v; }
    querySelector() { return new El('div'); }
    getBoundingClientRect() { return { left: 0, top: 0, width: 560, height: 300 }; }
    get offsetWidth() { return 200; } get offsetHeight() { return 100; }
    set hidden(v) { this.attrs.hidden = String(v); }
  }
  global.document = {
    getElementById(id) { if (!st.byId[id]) { st.byId[id] = new El('div'); st.byId[id]._id = id; st.byId[id].attrs.id = id; } return st.byId[id]; },
    createElement(t) { return new El(t); },
    createElementNS(ns, t) { return new El(t); },
    createTextNode(t) { const e = new El('#text'); e.textContent = t; return e; },
    querySelector() { return new El('section'); },
    querySelectorAll() { return [new El('a'), new El('a')].map(a => (a.attrs.href = '#perf', a)); }
  };
  global.window = { addEventListener() {}, innerWidth: 1280, innerHeight: 800 };
  global.ResizeObserver = class { constructor(cb) { this.cb = cb; } observe(el) { for (const w of [560, 380]) { el._w = 0; this.cb([{ target: el, contentRect: { width: w } }]); } } };
  global.IntersectionObserver = class { observe() {} };
  eval(js);
  st.root = { tagName: 'root', attrs: {}, children: Object.values(st.byId), _text: '' };
  st.text = e => e.tagName === '#text' ? e._text : e._text + e.children.map(st.text).join('');
  st.walk = (fn, e = st.root, ctx = '') => { const id = e.attrs && e.attrs.id; fn(e, id || ctx); for (const c of e.children) st.walk(fn, c, id || ctx); };
  st.pressLinear = () => { const bs = [...new Set(st.listeners)].filter(e => e.tagName === 'button' && e._text === 'Linear'); for (const b of bs) for (const fn of b._ls.click || []) fn({}); return bs.length; };
  return st;
}
module.exports = { load };
