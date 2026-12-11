// render.js <page.html>: renders the page, presses every Linear button, runs every hover handler, and counts NaN or
// undefined values. Must end with 0 bad values.
const st = require('./shim').load(process.argv[2]);
console.log('rendered; elements:', st.count, 'bad values:', st.bad);
console.log('linear buttons pressed:', st.pressLinear(), 'bad values:', st.bad);
let hov = 0;
for (const e of [...new Set(st.listeners)]) for (const t of ['pointermove', 'pointerenter']) for (const fn of (e._ls && e._ls[t]) || []) {
  try { fn({ clientX: 280, clientY: 100 }); hov++; } catch (err) { st.bad++; console.log('HOVER ERROR', e.tagName, String(err).slice(0, 160)); }
}
console.log('hover handlers run:', hov, 'bad values:', st.bad);
process.exitCode = st.bad ? 1 : 0;
