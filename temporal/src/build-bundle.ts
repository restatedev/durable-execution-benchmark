// Builds the workflow bundle ahead of time, so workers don't bundle at startup.
import * as fs from 'node:fs';
import * as path from 'node:path';
import { bundleWorkflowCode } from '@temporalio/worker';

async function main() {
  const { code } = await bundleWorkflowCode({ workflowsPath: require.resolve('./workflows') });
  const out = path.join(__dirname, 'workflow-bundle.js');
  fs.writeFileSync(out, code);
  console.log(`wrote ${out}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
