// linear-axes.js <page.html>: with every throughput axis switched to linear, each latency chart's axis must end at its
// highest point (the rightmost hit area sits at the plot's right edge, W - 10).
const st = require('./shim').load(process.argv[2]);
st.pressLinear();
const svgs = [];
st.walk(e => { if (e.tagName === 'svg' && /linear rate axis/.test(e.attrs['aria-label'] || '')) svgs.push(e); });
let off = 0;
for (const s of svgs) {
  const W = +s.attrs.viewBox.split(' ')[2], xs = [];
  st.walk(e => { if (e.tagName === 'circle' && e.attrs.class === 'hit') xs.push(+e.attrs.cx); }, s);
  if (!xs.length) continue; // a chart without points
  const right = Math.max(...xs);
  if (Math.abs(right - (W - 10)) > 0.5) { off++; console.log('axis does not end at the highest point:', s.attrs['aria-label'], 'W', W, 'rightmost', right.toFixed(1)); }
}
console.log('linear latency charts checked:', svgs.length, 'not ending at their highest point:', off);
process.exitCode = off || st.bad ? 1 : 0;
