/**
 * A worker for the training workflow in TypeScript: `npm run worker`, beside the Python workers.
 *
 * It runs the workflow and no step that trains: those are on the Python workers (`python -m training.worker`, and
 * with `--gpu` for a language model). TEMPORAL_ADDRESS names the Temporal Service, as for the Python workers, and
 * TRAINING_TS_QUEUE the task queue this worker listens on.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { NativeConnection, Worker } from "@temporalio/worker";

/** Run the worker until it is stopped. */
async function main(): Promise<void> {
  const address = process.env.TEMPORAL_ADDRESS ?? "localhost:7233";
  const taskQueue = process.env.TRAINING_TS_QUEUE ?? "training-ts";
  const connection = await NativeConnection.connect({ address });
  const worker = await Worker.create({ connection, taskQueue, workflowsPath: require.resolve("./workflows") });
  console.log(`worker polling task queue '${taskQueue}' on ${address}`);
  await worker.run();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
