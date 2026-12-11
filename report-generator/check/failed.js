// failed.js <page.html>: lists every point marked FAILED (tables) with its reason, and the FAILED labels in charts,
// with the id of the section around each.
const st = require('./shim').load(process.argv[2]);
const tags = [], labels = [];
st.walk((e, ctx) => {
  const c = e.attrs && e.attrs.class;
  if (c === 'failed-tag') tags.push(`${ctx} :: ${e.attrs.title}`);
  if (c === 'svg-fail') labels.push(ctx);
});
console.log('FAILED tags:', tags.length); for (const t of tags) console.log('  ', t);
console.log('FAILED labels in charts:', labels.length, [...new Set(labels)].join(', '));
