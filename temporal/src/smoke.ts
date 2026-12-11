// Smoke test: runs each workload once against a Temporal server. Not part of a measured run;
// the load generator drives those. Needs workers on the task queues w, branch and entities.
import { randomUUID } from 'node:crypto';
import { Client, Connection, WithStartWorkflowOperation } from '@temporalio/client';
import { entity, fanout, fanoutBranches, fanoutRemote, incr, seq, seqRemote } from './workflows';

async function main() {
  const address = process.env.TEMPORAL_ADDRESS ?? 'localhost:7233';
  const namespace = process.env.TEMPORAL_NAMESPACE ?? 'default';
  const connection = await Connection.connect({ address });
  const client = new Client({ connection, namespace });
  const id = () => `smoke-${randomUUID()}`;
  const short = (v: unknown) => JSON.stringify(v).slice(0, 60);

  console.log('W1a', short(await client.workflow.execute(seq, { taskQueue: 'w', workflowId: id(), args: [3] })));
  console.log('W1b', short(await client.workflow.execute(seq, { taskQueue: 'w', workflowId: id(), args: [10] })));
  console.log('W2a', short(await client.workflow.execute(seqRemote, { taskQueue: 'w', workflowId: id(), args: [3] })));
  console.log('W2b', short(await client.workflow.execute(seqRemote, { taskQueue: 'w', workflowId: id(), args: [10] })));
  console.log('W3a', short(await client.workflow.execute(fanout, { taskQueue: 'w', workflowId: id() })));
  console.log('W4', short(await client.workflow.execute(fanoutRemote, { taskQueue: 'w', workflowId: id() })));
  console.log('W3b', short(await client.workflow.execute(fanoutBranches, { taskQueue: 'w', workflowId: id() })));

  // A1: Update-with-Start on the entity workflow; the same update ID twice must apply once.
  const entityId = `e-${id()}`;
  const add = (updateId: string, idx: number, delta: number) =>
    client.workflow.executeUpdateWithStart(incr, {
      args: [idx, delta],
      updateId,
      startWorkflowOperation: new WithStartWorkflowOperation(entity, {
        workflowId: entityId,
        taskQueue: 'entities',
        workflowIdConflictPolicy: 'USE_EXISTING',
        args: [{ vals: [0, 0, 0, 0, 0, 0, 0, 0, 0, 10], seen: [] }],
      }),
    });
  console.log('A1 ', await add('r1', 9, 5), await add('r1', 9, 5), await add('r2', 9, 5), '(expect 15 15 20)');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
