/**
 * Abstract base class for post-processor implementations.
 * 
 * Implements the Template Method pattern to share common logic between
 * S3-based and DynamoDB-based post-processors while allowing mode-specific implementations.
 * 
 * ## Common Responsibilities (Implemented Here)
 * - Reading task parameters from SQS or environment variables
 * - Processing deferred deletions (DeferredDeleteHandler)
 * - Timer management and task protection
 * - Error handling and exit code management
 * 
 * ## Mode-Specific Responsibilities (Subclass Implementation)
 * - merge(): File consolidation logic (S3) or no-op (DynamoDB)
 * 
 * ## Template Method Flow
 * 1. Get task parameters (SQS or environment)
 * 2. Call subclass merge() implementation
 * 3. Process deferred deletions (if configured)
 * 4. Log summary and cleanup
 */

import { DeleteMessageCommand, DeleteMessageCommandInput, DeleteMessageCommandOutput, ReceiveMessageCommand, SQSClient } from '@aws-sdk/client-sqs';
import { Timer } from 'integration-core';
import { TaskProtection } from '../TaskProtection';
import { MetadataFactoryForBootstrap } from '../chunking/metadata';
import { StandardMetadataUtils } from '../chunking/metadata/MetadataUtils';
import { DeletionOutcome, FailedChunk, StatisticsTable } from '../dynamodb/StatisticsTable';
import { AbstractDeferredDeleteHandler } from './AbstractDeferredDeleteHandler';
import { loggableError } from 'integration-huron-person';

export type TaskParameters = {
  createdAt?: string; // Timestamp from chunker metadata (when chunking started)
  chunkDirectory?: string | null;
  chunksBucket?: string;
}

export type MergeResult = { }

export type PostProcessorContext = {
  region?: string;
  dryRun: boolean;
}

/**
 * Abstract post-processor base class implementing Template Method pattern.
 */
export abstract class AbstractPostProcessor {
  protected taskParameters: TaskParameters | null = null;
  protected postProcessorContext: PostProcessorContext | null = null;

  /**
   * Read a message from the SQS queue and delete it after retrieval.
   * @returns The parsed message body if a message was retrieved, or null if no message was available or an error occurred.
   */
  protected async getMessageFromSQS(): Promise<any | null> {
    const { SQS_QUEUE_URL, REGION } = process.env;

    if (SQS_QUEUE_URL) {
      console.log('Running in ECS context - reading task parameters from SQS queue');
      const sqsClient = new SQSClient({ region: REGION });

      try {
        const command = new ReceiveMessageCommand({
          QueueUrl: SQS_QUEUE_URL,
          MaxNumberOfMessages: 1,
          WaitTimeSeconds: 20,
        });

        const response = await sqsClient.send(command);
        const messages = response.Messages || [];

        if (messages.length === 0) {
          console.log('No messages in queue (queue empty or wait expired)');
          console.log('Empty queue - this probably means that the desired count for the ' +
            'service has not scaled down yet to zero after processing the last message and deleting ' +
            'it from the queue. An empty queue will eventually cause the service to scale down to ' +
            'zero, but in the meantime we should just exit the task.');
          console.log('✗ Task cancelled.');
          process.exit(0);
        }

        const message = messages[0];
        const body = JSON.parse(message.Body || '{}');

        // Delete message from queue (prevents reprocessing)
        if (message.ReceiptHandle) {
          const input = {
            QueueUrl: SQS_QUEUE_URL,
            ReceiptHandle: message.ReceiptHandle,
          } as DeleteMessageCommandInput;
          console.log(`Deleting message from queue: ${JSON.stringify(input)}`);
          const output = await sqsClient.send(
            new DeleteMessageCommand({
              QueueUrl: SQS_QUEUE_URL,
              ReceiptHandle: message.ReceiptHandle,
            })
          ) as DeleteMessageCommandOutput;
          output.$metadata.httpStatusCode === 200
            ? console.log('✓ Message deleted from queue successfully')
            : console.warn('✗ Failed to delete message from queue:', output);
        }
        console.log('Task parameters from SQS:', JSON.stringify(body));
        return body;
      } catch (error) {
        console.error('Error reading from SQS queue:', loggableError(error));
        return null;
      }  
    }
    return null;   
  }

  /**
   * Reads task parameters from SQS queue or environment variables.
   * Priority: SQS message > Environment variables
   * 
   * COMMON LOGIC: Same for both S3 and DynamoDB modes
   */  
  public abstract getTaskParameters(): Promise<TaskParameters | null>;

  public abstract getPostProcessorContext(): Promise<PostProcessorContext | null>;

  /**
   * Mode-specific merge implementation.
   * 
   * MODE-SPECIFIC: Must be implemented by subclasses
   * 
   * - S3 mode: Consolidates chunk delta files, merges with baseline
   * - DynamoDB mode: No file consolidation needed (atomic writes to shared tables)
   * 
   * @param context Merge context with common parameters
   * @returns Merge result with statistics
   */
  protected abstract merge(taskParams?: TaskParameters): Promise<MergeResult | null>;

  /**
   * Processes deferred deletions using an instance of AbstractDeferredDeleteHandler.
   * Compares current sync state against previous state to identify records
   * removed from source and soft-deletes them from target API.
   * 
   * @param params Context for deletion processing
   * @returns What the deletion step did, recorded in the run summary
   */
  protected abstract runDeferredDeletes(mergeResult: MergeResult): Promise<DeletionOutcome>;

  /**
   * The run's failed chunks, for its summary: from CHUNK_STATUS records (DynamoDB mode) or failed
   * _processing_complete markers (S3 mode). May throw; the summary is then written without them.
   */
  protected abstract readFailedChunks(params: {
    syncRunId: string; chunkDirectory: string; bucketName?: string; region?: string; statisticsTable: StatisticsTable;
  }): Promise<FailedChunk[]>;

  /** readFailedChunks(), or undefined (logged) if they can't be read: a summary never fails for want of them */
  private async failedChunksForSummary(params: Parameters<AbstractPostProcessor['readFailedChunks']>[0]): Promise<FailedChunk[] | undefined> {
    try {
      const failedChunks = await this.readFailedChunks(params);
      if (failedChunks.length > 0) {
        console.warn(`⚠️  ${failedChunks.length} chunk(s) failed in this run: ${failedChunks.map(({ chunkId }) => chunkId).join(', ')}`);
      }
      return failedChunks;
    } catch (error) {
      console.warn(`⚠️  The run's failed chunks couldn't be read for its summary:`, loggableError(error));
      return undefined;
    }
  } 

  public getChunkingStartTime = async (): Promise<Date | null> => {
    const taskParams = await this.getTaskParameters();
    const { createdAt } = taskParams as TaskParameters;
    return createdAt ? new Date(createdAt) : null;
  }

  /**
   * Write the run's RUN_SUMMARY item. Never throws: a missing summary must not fail post-processing.
   */
  private async writeRunSummary(
    chunkDirectory: string | null | undefined, postProcessingSucceeded: boolean, deletion?: DeletionOutcome, bucketName?: string
  ): Promise<void> {
    const { DYNAMODB_STATISTICS_TABLE_NAME: tableName, REGION: region, DRY_RUN = 'false', PREVIOUS_STORAGE_TYPE } = process.env;
    if (!chunkDirectory || !tableName) {
      console.warn('⚠️  Run summary not written: chunk directory or DYNAMODB_STATISTICS_TABLE_NAME unavailable');
      return;
    }
    try {
      const syncRunId = new StandardMetadataUtils({ chunkDirectory }).extractSyncRunId();
      const statisticsTable = StatisticsTable.fromTableName(tableName, region);
      const summary = await statisticsTable.buildRunSummary(syncRunId, {
        postProcessingSucceeded,
        storageMode: PREVIOUS_STORAGE_TYPE?.toLowerCase(),
        dryRun: `${DRY_RUN}`.trim().toLowerCase() === 'true',
        deletion,
        ...await this.readSummaryFlags(chunkDirectory, bucketName, region),
        failedChunks: await this.failedChunksForSummary({ syncRunId, chunkDirectory, bucketName, region, statisticsTable })
      });
      await statisticsTable.writeRunSummary(summary);
      console.log(`✓ Run summary written for ${syncRunId} (status: ${summary.status})`);
    } catch (error: any) {
      console.warn(`⚠️  Failed to write run summary: ${error.message}`);
    }
  }

  /**
   * What the summary copies from the run's Flags (the statistics table in DynamoDB mode, _flags.json in S3 mode): who
   * or what started the run, and the processor maximum it started with. Never throws: unreadable Flags leave the
   * summary without them.
   */
  private async readSummaryFlags(chunkDirectory: string, bucketName?: string, region?: string): Promise<{
    startedBy?: unknown; processorScalingCapacity?: unknown;
  }> {
    try {
      const { flags } = await new MetadataFactoryForBootstrap().readFlagsForBootstrap({ bucketName, chunkDirectory, region });
      return { startedBy: flags.startedBy, processorScalingCapacity: flags.processorScalingCapacity };
    } catch (error: any) {
      console.warn(`⚠️  The run's flags couldn't be read for its summary: ${error.message}`);
      return {};
    }
  }

  /**
   * Template method orchestrating the entire merge process.
   * 
   * TEMPLATE METHOD: Defines the skeleton of the algorithm
   * 
   * Flow:
   * 1. Get task parameters (common)
   * 2. Prepare merge context (common)
   * 3. Call subclass merge() implementation (mode-specific)
   * 4. Process deferred deletions (common)
   * 5. Log summary and cleanup (common)
   */
  public async main(taskParams?: TaskParameters): Promise<void> {
    const timer = new Timer();
    timer.start();
    let exitCode = 0;
    let chunkingStartTime: Date | null = null;
    let deletion: DeletionOutcome | undefined;

    try {
      // Enable task protection for 1 hour (protects from sigkills by ECS during scale-in)
      await new TaskProtection(60).enable();

      // Step 1: Get task parameters
      if(!taskParams) {
        taskParams = await this.getTaskParameters() || undefined;
      }

      if (!taskParams) {
        exitCode = 1;
        return;
      }

      // Step 2: Call mode-specific merge implementation
      const result = await this.merge(taskParams);
      
      // Step 3: Check if deletion handling is configured
      if (!AbstractDeferredDeleteHandler.isConfiguredForDeletes()) {
        console.log(`\nStep 3.5: Deletion handling disabled (skipping)`);
        deletion = { status: 'SKIPPED', reason: 'DELETES_DISABLED', message: 'Deletion handling disabled' };
        return;
      }

      if (result) {
        // Step 4: Process deferred deletions (if merge produced output)
        deletion = await this.runDeferredDeletes(result);
      } else {
        deletion = { status: 'SKIPPED', reason: 'NO_MERGE_OUTPUT', message: 'Merge produced no output (no deltas)' };
      }

      exitCode = 0;

    } catch (error: any) {
      console.error('\n✗ Post-processing failed:', loggableError(error));
      exitCode = 1;
    } finally {
      timer.stop();

      if (exitCode === 0) {
        timer.logElapsed('\n✓ Post-processing phase duration');

        // Calculate and log full sync duration from chunking start to post-processing end
        const chunkingStartTime = await this.getChunkingStartTime();
        if (chunkingStartTime) {
          const fullDurationMs = Date.now() - chunkingStartTime.getTime();
          const fullDuration = timer.getDuration(fullDurationMs);
          console.log(`✓ Full sync duration (chunking → processing → post-processing): ${fullDuration}`);
        } else {
          console.log('  (Full sync duration unavailable - createdAt timestamp not provided)');
        }
      } else {
        timer.logElapsed('\n✗ Duration until failure');
      }
      await this.writeRunSummary(taskParams?.chunkDirectory, exitCode === 0, deletion, taskParams?.chunksBucket);
      await new TaskProtection().disable();
      process.exit(exitCode);
    }
  }
}
