// Activities: the steps of W1–W4 (WORKLOAD.md).
import * as bench from './bench';

/** A step (WORKLOAD.md §2.2): in-process, no I/O, returns 128 bytes. */
export async function step(i: number): Promise<string> {
  return bench.step(i);
}

/** Timed W4's first step (S3, S4, F1, F2): step(i), with the time it began. */
export async function stepTimed(i: number): Promise<bench.Started<string>> {
  return bench.startedStep(i);
}
