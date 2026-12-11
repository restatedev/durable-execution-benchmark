// Worker process: polls one task queue (TASK_QUEUE) with the standard-mode options of TEMPORAL.md §2.
// With NODE_PROCESSES=n (node:cluster), the pod runs n worker processes; the primary serves the metrics.
import * as fs from 'node:fs';
import * as path from 'node:path';
import { NativeConnection, Worker } from '@temporalio/worker';
import * as activities from './activities';
import { forkWorkers, serveMetrics } from './bench';

async function run() {
  const address = process.env.TEMPORAL_ADDRESS ?? 'localhost:7233';
  const namespace = process.env.TEMPORAL_NAMESPACE ?? 'default';
  // w: W1–W4 workflows; branch: W4 children and W2a/W2b activities; entities: A1
  const taskQueue = process.env.TASK_QUEUE ?? 'w';

  // Prebuilt workflow bundle (npm run build), as the docs recommend for production.
  const codePath = path.join(__dirname, 'workflow-bundle.js');
  if (!fs.existsSync(codePath)) throw new Error(`${codePath} is missing; run npm run build`);

  const connection = await NativeConnection.connect({ address });
  try {
    const worker = await Worker.create({
      connection,
      namespace,
      taskQueue,
      workflowBundle: { codePath },
      activities,
      // Standard mode: autoscaling pollers (TEMPORAL.md §2); everything else at SDK defaults.
      workflowTaskPollerBehavior: { type: 'autoscaling' },
      activityTaskPollerBehavior: { type: 'autoscaling' },
    });
    await worker.run();
  } finally {
    await connection.close();
  }
}

if (forkWorkers()) {
  run().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
serveMetrics();
