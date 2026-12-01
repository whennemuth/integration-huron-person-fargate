/**
 * The end of a run's processing in DynamoDB mode: after each chunk reports its CHUNK_STATUS, its processor checks
 * whether every chunk of the run has reported and, if so, triggers the post-processor (deletions and the run summary).
 *
 * A chunk counts once it has reported, whatever its outcome: a failed chunk must not keep the run from being
 * post-processed. Only a TERMINAL_ERROR stops post-processing. Deletions stay safe after a failed chunk because they
 * read the run's population from the raw chunk files, not from what the processors wrote
 * (DeferredDeleteHandlerForDynamoDB), so the people in a failed chunk still count as present.
 *
 * S3 mode reaches the same rule another way: a failed chunk still writes its _processing_complete marker, which the
 * post-processor subscriber counts.
 */
import { SendMessageCommand, SQSClient } from '@aws-sdk/client-sqs';
import { loggableError } from 'integration-huron-person';
import { ChunkStatusCounts } from '../dynamodb/StatisticsTable';

/** What the completion check needs of the statistics table (StatisticsTable) */
export type RunCompletionTable = {
  getChunkStatusCounts(syncRunId: string): Promise<ChunkStatusCounts>;
  readMetadata(syncRunId: string): Promise<Record<string, any> | undefined>;
  readTerminalError(syncRunId: string): Promise<Record<string, any> | undefined>;
  claimPostProcessorTrigger(syncRunId: string, claimedByChunk?: string): Promise<boolean>;
  updateMetadata(syncRunId: string, fields: Record<string, any>): Promise<void>;
};

/** What the post-processor trigger message carries */
export type PostProcessorTrigger = {
  chunkDirectory: string;
  createdAt: string;
  bucketName: string;
};

/** Sends the post-processor trigger message; true if it was sent */
export type SendPostProcessorTrigger = (trigger: PostProcessorTrigger) => Promise<boolean>;

/** What the check found */
export type RunCompletionOutcome =
  /** Not every chunk has reported yet (or the chunker hasn't found the end of the records) */
  | { kind: 'waiting'; reported: number; chunkCount?: number }
  /** Every chunk has reported, but the run is marked failed: never post-processed */
  | { kind: 'terminal-error'; reported: number; chunkCount: number }
  /** Every chunk has reported, but another processor already claimed the trigger */
  | { kind: 'claimed-elsewhere'; reported: number; chunkCount: number }
  /** This processor claimed the trigger; sent says whether the message went out */
  | { kind: 'triggered'; reported: number; chunkCount: number; failed: number; sent: boolean };

/**
 * Check whether the run's processing is over and, if so, trigger its post-processor, exactly once per run.
 *
 * The run is over when the chunker has found the end of the source's records (`partialOrEmptyChunkEncountered`) and
 * the chunks that have reported (completed or failed) reach METADATA's `chunkCount`. `>=` rather than `===`: METADATA
 * isn't written until the post-chunking aggregation completes, by which point the reported count may have reached or
 * passed the true total, so an exact match could be missed entirely. `partialOrEmptyChunkEncountered` is required
 * because `chunkCount` is a running total accumulated by every parallel chunker task, so it can still be growing.
 *
 * Several processors can reach this conclusion at once; only the one that wins `claimPostProcessorTrigger()` sends the
 * message. A run marked failed (TERMINAL_ERROR) never reaches the post-processor.
 */
export const triggerPostProcessorIfRunComplete = async (params: {
  table: RunCompletionTable;
  syncRunId: string;
  chunkId: string;
  chunkDirectory: string;
  bucketName: string;
  send: SendPostProcessorTrigger;
}): Promise<RunCompletionOutcome> => {
  const { table, syncRunId, chunkId, chunkDirectory, bucketName, send } = params;

  const { completed, failed } = await table.getChunkStatusCounts(syncRunId);
  const reported = completed + failed;
  const metadata = await table.readMetadata(syncRunId);
  const chunkCount: number | undefined = metadata?.chunkCount ? Number(metadata.chunkCount) : undefined;

  if (!chunkCount || !metadata?.partialOrEmptyChunkEncountered || reported < chunkCount) {
    console.log(`⏳ Processor (chunk-${chunkId}): ${reported} of ${chunkCount || '?'} chunks reported` +
      `${failed > 0 ? ` (${failed} failed)` : ''}, waiting...`);
    return { kind: 'waiting', reported, chunkCount };
  }

  const terminalError = await table.readTerminalError(syncRunId);
  if (terminalError) {
    console.error(`⛔ Processor (chunk-${chunkId}): every chunk has reported, but the run is marked failed ` +
      `(${terminalError.errorMessage || 'unknown error'}) - post-processor NOT triggered.`);
    return { kind: 'terminal-error', reported, chunkCount };
  }

  if (!await table.claimPostProcessorTrigger(syncRunId, chunkId)) {
    console.log(`⏳ Processor (chunk-${chunkId}): every chunk has reported, but another processor already claimed the post-processor trigger.`);
    return { kind: 'claimed-elsewhere', reported, chunkCount };
  }

  console.log(`✅ Last processor (chunk-${chunkId}): all ${chunkCount} chunks reported` +
    `${failed > 0 ? ` (${failed} failed)` : ''}, triggering post-processor`);
  const sent = await send({ chunkDirectory, createdAt: metadata.createdAt || syncRunId, bucketName });
  if (sent) {
    // For the audit trail
    await table.updateMetadata(syncRunId, {
      postProcessorTriggered: true,
      postProcessorTriggeredAt: new Date().toISOString(),
      postProcessorTriggeredBy: chunkId
    });
  }
  return { kind: 'triggered', reported, chunkCount, failed, sent };
};

/**
 * Sends the post-processor trigger message to its SQS queue.
 * @returns a SendPostProcessorTrigger for the queue, which returns false (and logs why) if the message wasn't sent
 */
export const sqsPostProcessorTrigger = (postProcessorQueueUrl: string | undefined, region?: string): SendPostProcessorTrigger =>
  async ({ chunkDirectory, createdAt, bucketName }) => {
    if (!postProcessorQueueUrl) {
      console.error('Missing required POST_PROCESSOR_QUEUE_URL environment variable');
      return false;
    }
    const message = { chunksBucket: bucketName, chunkDirectory, createdAt };
    try {
      console.log('Sending message to post-processor queue:', JSON.stringify(message));
      await new SQSClient({ region }).send(new SendMessageCommand({
        QueueUrl: postProcessorQueueUrl,
        MessageBody: JSON.stringify(message)
      }));
      console.log('✅ Post-processor trigger message sent successfully');
      return true;
    } catch (error: any) {
      console.error('❌ Failed to send post-processor trigger message:', loggableError(error));
      return false;
    }
  };
