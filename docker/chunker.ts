/**
 * Chunker Entry Point (Phase 1)
 * 
 * This module runs in a Fargate task caused by SQS messages created by ChunkerSubscriber Lambda.
 * It streams a large JSON file containing person records and breaks it up
 * into smaller NDJSON chunk files for parallel processing.
 * 
 * Two modes of operation:
 * 1. ECS Fargate (production): Reads INPUT_BUCKET and INPUT_KEY from SQS message
 * 2. Local development: Reads INPUT_BUCKET and INPUT_KEY from environment variables (fallback)
 * 
 * Environment Variables:
 * 
 * - (api datasource):
 *   - SECRET_ARN: Secrets Manager ARN containing config (fallback)
 *     and/or...
 *   - HURON_PERSON_CONFIG_PATH: Path to config.json (local dev only)
 *     and/or...
 *   - HURON_PERSON_CONFIG_JSON: Full config as JSON string from TaskDef secrets
 * 
 * - (s3 datasource):
 *   - INPUT_BUCKET: Source bucket containing the JSON file
 *   - INPUT_KEY: Key of the JSON file to process
 * 
 * - (both datasources):
 *   - SYNC_TYPE: 'person-full' or 'person-delta'
 *   - SQS_QUEUE_URL: SQS queue URL to read task parameters from (if running in ECS context)
 *   - CHUNKS_BUCKET: Destination bucket for chunk files
 *   - REGION: AWS region (e.g., 'us-east-2')
 *   - ITEMS_PER_CHUNK: Number of persons per chunk (default: 200)
 *   - PERSON_ID_FIELD: Field name for person IDs (default: 'personid')
 *   - PREVIOUS_STATE_SOURCE: storage or target (a bulk reset), for a local run without a queue message
 *   - DRY_RUN: If 'true', performs a dry run without writing chunks (default: 'false')
 * 
 * Output:
 * - Creates NDJSON chunk files in S3 at: {inputBucket}/chunks/chunk-0000.ndjson, chunk-0001.ndjson, etc.
 *   (Note: inputBucket name becomes the top-level folder prefix in chunks bucket)
 * - Each chunk triggers an S3 event notification that feeds into the processor SQS queue
 * 
 * Example Local Usage:
 * ```bash
 * INPUT_BUCKET=input-bucket INPUT_KEY=data.json CHUNKS_BUCKET=chunks-bucket PREVIOUS_STATE_SOURCE=storage node dist/docker/chunker.js
 * ```
 */

import { Message } from '@aws-sdk/client-sqs';
import { TestEnvironment, Timer } from 'integration-core';
import { BuCdmCurrentTermsDataSource, Config, loggableError } from 'integration-huron-person';
import { ChunkerQueue } from '../src/chunking/ChunkerQueue';
import { ChunkFromAPI } from '../src/chunking/fetch/ChunkFromAPI';
import { ChunkFromS3 } from '../src/chunking/filedrop/ChunkFromS3';
import { MetadataBroker } from '../src/chunking/metadata';
import { PersonCacheFactory } from '../src/person-cache/PersonCacheFactory';
import { AbstractPersonCache } from '../src/person-cache/AbstractPersonCache';
import { TaskProtection } from '../src/TaskProtection';
import { getConfig, getLocalConfig, objectExistsInS3 } from '../src/Utils';
import { ChunkFromParams, IChunkFromSource, SyncPopulation } from './chunkTypes';
import { PreviousStateSource } from '../src/chunking/PreviousStateSource';
import { applyTermsEndpoint, ensureRunCurrentTerms } from '../src/chunking/RunCurrentTerms';

const isEcsTask = () => process.env.IS_ECS_TASK === 'true';

/**
 * Auto scaling grace period: Allow time for ECS auto scaling activity to complete
 * before exiting. When tasks detect that the overall job has finished and exit
 * immediately, it can prevent the scaling activity from reaching a stable state,
 * causing the desired count to remain higher than actual running tasks, even if the ecs
 * service had lowered the desired count as evidenced by the service scaling activities log,
 * that action can be blocked internally by the unstable state.
 * This brief delay ensures the auto scaling system has time to register this task
 * as successfully running before we otherwise exit super early due to rapid job completion.
 * @param seconds Number of seconds to pause before early exit.
 */
const pauseBeforeEarlyExit = async (seconds: number) => {
  if( ! isEcsTask()) {
    return;
  }
  if(`${process.env.PAUSE_BEFORE_EARLY_EXIT}`.toLocaleLowerCase() !== 'true') {
    return;
  }
  console.log(`⏳ Pausing for ${seconds} seconds before early exit to allow ECS auto scaling to stabilize...`);
  await new Promise(resolve => setTimeout(resolve, seconds * 1000));
  console.log(`⏳ Pause complete. Exiting now.`);
};

const getChunkerInstance = async (config: Config, chunkerQueue: ChunkerQueue): Promise<IChunkFromSource | undefined> => {
  
  if (isEcsTask()) {
    // Fargate execution: Message takes priority over config/environment
    console.log('Running in ECS task - checking SQS message first...');

    // Read message, but do not delete it - it must remain as "in-flight" so it 
    // (combined with others) can bear upon the desiredCount of the service.
    const message: Message | undefined = await chunkerQueue.receiveMessageFromQueue();
    const msgBody = chunkerQueue.getMessageBody();
    console.log('Task parameters from SQS:', JSON.stringify(msgBody));
    
    // If queue is empty, exit immediately (popMessageBodyFromQueue already logged)
    if (!msgBody) {     
      return new class implements IChunkFromSource {
        runChunking = async (params: ChunkFromParams) => { return; }
        noMessagesFromQueue = true
        getMessage = () => undefined
        getChunkDirectory = () => ''
        getSyncPopulation = () => SyncPopulation.PersonFull
        getPreviousStateSource = () => undefined
        acquiredCacheLock = false
      }();
    }
    
    // Try S3 chunker with message parameters
    const s3Chunker = new ChunkFromS3();
    s3Chunker.setTaskParametersFromQueueMessage(message);
    if(s3Chunker.hasSufficientTaskInfo()) {
      console.log('Data source type: S3 (person data will be streamed from S3 bucket)');
      return s3Chunker;
    }
    
    // Try API chunker with message parameters (config provides fallback values)
    const apiChunker = new ChunkFromAPI(config);
    apiChunker.setTaskParametersFromQueueMessage(message);
    if(apiChunker.hasSufficientConfig()) {
      console.log('Data source type: API (person data will be fetched from API endpoint)');
      return apiChunker;
    }
  } else {
    // Local execution: Config/environment takes priority
    console.log('Running locally - using config/environment variables...');
    
    // Check S3 from environment first
    const s3Chunker = new ChunkFromS3();
    if(s3Chunker.hasSufficientTaskInfo()) {
      console.log('Data source type: S3 (person data will be streamed from S3 bucket)');
      return s3Chunker;
    }
    
    // Check API from config
    const apiChunker = new ChunkFromAPI(config);
    if(apiChunker.hasSufficientConfig()) {
      console.log('Data source type: API (person data will be fetched from API endpoint)');
      return apiChunker;
    }
    
    // Fallback: try reading message if available. It is ok to delete immediately in local 
    // context since we are not relying on the message for scaling decisions like we are in ECS 
    // context, and this allows us to test the message-based parameter passing in local dev as well.
    const message: Message | undefined = await chunkerQueue.popMessageFromQueue();
    
    s3Chunker.setTaskParametersFromQueueMessage(message);
    if(s3Chunker.hasSufficientTaskInfo(true)) {
      console.log('Data source type: S3 (person data will be streamed from S3 bucket)');
      return s3Chunker;
    }
    
    apiChunker.setTaskParametersFromQueueMessage(message);
    if(apiChunker.hasSufficientTaskInfo(true)) {
      console.log('Data source type: API (person data will be fetched from API endpoint)');
      return apiChunker;
    }
  }
  
  return undefined;
}

/**
 * Check if there is any previous delta storage (baseline person data) to use for delta processing.
 * Without previous data, the run's previous state must come from the target (previousStateSource=target).
 * 
 * Storage Mode Detection:
 * - S3 mode: Checks for previous-input.ndjson file in SHARED_DELTA_STORAGE_DIR
 * - DynamoDB mode: Queries PersonCurrentStateTable for any existing records
 * 
 * If no baseline exists, the chunker must set previousStateSource=target to force target system
 * lookups for each person (to determine CREATE vs UPDATE operations).
 * @param bucket 
 * @param region 
 */
const sharedDeltaStorageExists = async (bucket: string, region?: string): Promise<boolean> => {
  const { SHARED_DELTA_STORAGE_DIR='delta-storage', PREVIOUS_STORAGE_TYPE } = process.env;
  
  if (!PREVIOUS_STORAGE_TYPE) {
    throw new Error('PREVIOUS_STORAGE_TYPE environment variable is required but not set. Cannot determine storage backend.');
  }
  
  const storageType = PREVIOUS_STORAGE_TYPE.toLowerCase();
  
  switch(storageType) {
    case 's3':
      // S3 mode: Check for previous-input.ndjson file
      const deltaStorageKey = `${SHARED_DELTA_STORAGE_DIR}/previous-input.ndjson`;
      const s3Exists = await objectExistsInS3(bucket, deltaStorageKey, region);
      if(s3Exists) {
        console.log(`✓ Found existing delta storage file at s3://${bucket}/${deltaStorageKey} (S3 mode)`);
      } else {
        console.warn(`✗ No existing delta storage file found at s3://${bucket}/${deltaStorageKey} (S3 mode) - ` +
          `setting/overriding previousStateSource=target to force target system lookups to determine ` +
          `create vs update for each person record (this may cause the sync to run slower than usual, ` +
          `or this may be the first time a sync has been run)`);
      }
      return s3Exists;
      
    case 'dynamodb':
      // DynamoDB mode: Check if PersonCurrentStateTable has any records
      const { DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME } = process.env;
      if (!DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME) {
        throw new Error('DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME is required for DynamoDB storage mode');
      }
      
      // Query PersonCurrentStateTable to check if any baseline data exists
      const { DynamoDBClient } = await import('@aws-sdk/client-dynamodb');
      const { DynamoDBDocumentClient, ScanCommand } = await import('@aws-sdk/lib-dynamodb');
      
      const client = DynamoDBDocumentClient.from(new DynamoDBClient({ region }));
      const scanResult = await client.send(new ScanCommand({
        TableName: DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME,
        Limit: 1  // Only need to know if ANY record exists
      }));
      
      const dynamoDbHasRecords = (scanResult.Items && scanResult.Items.length > 0) || false;
      if(dynamoDbHasRecords) {
        console.log(`✓ Found existing baseline data in PersonCurrentStateTable (DynamoDB mode)`);
      } else {
        console.warn(`✗ No baseline data found in PersonCurrentStateTable (DynamoDB mode) - ` +
          `setting/overriding previousStateSource=target to force target system lookups to determine ` +
          `create vs update for each person record (this may cause the sync to run slower than usual, ` +
          `or this may be the first time a sync has been run)`);
      }
      return dynamoDbHasRecords;
      
    default:
      throw new Error(`Unsupported PREVIOUS_STORAGE_TYPE: ${PREVIOUS_STORAGE_TYPE}. Must be 's3', 'file', or 'dynamodb'.`);
  }
}

/**
 * Whether this task should cancel because another task has already reached the end of the run's
 * records (MetadataBroker.isAlreadyFinished()); logs the cancellation when it does.
 *
 * Asked twice: at start-up, and again just before fetching, since the start-up steps between (the
 * person cache, which can take minutes, and the Flags write) let another task reach the end meanwhile.
 * @param when 'start-up' or 'before-fetch', for the log
 * @returns true if the task should cancel
 */
export const cancelIfAlreadyFinished = async (
  metadataBroker: Pick<MetadataBroker, 'isAlreadyFinished'>,
  chunker: IChunkFromSource,
  when: 'start-up' | 'before-fetch'
): Promise<boolean> => {
  if ( ! await metadataBroker.isAlreadyFinished()) {
    return false;
  }
  let messageDetails = '';
  if (chunker instanceof ChunkFromAPI) {
    const { offset, iterationLimit } = chunker.getIterationLimitAndOffset();
    messageDetails = ` [offset=${offset}, iterationLimit=${iterationLimit}, chunkDirectory=${chunker.getChunkDirectory()}]`;
  }
  if (when === 'start-up') {
    console.log(`⊘ Cancelling. This means this task was based on a SQS message that was created before the service "realized" it had reached the end.${messageDetails}`);
  } else {
    console.log(`⊘ Cancelling before fetching. Another task reached the end of the records while this one was starting up (person cache, flags).${messageDetails}`);
  }
  return true;
};

export async function main() {
  console.log('=== Phase 1: Chunker ===\n');

  // Log storage mode and mock target configuration at startup
  const storageMode = process.env.PREVIOUS_STORAGE_TYPE || 'undefined';
  console.log(`Storage mode: ${storageMode}`);
  if (storageMode === 'dynamodb') {
    console.log(`  - PersonCurrentStateTable: ${process.env.DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME || 'not set'}`);
  } else if (storageMode === 's3') {
    console.log(`  - Shared delta storage dir: ${process.env.SHARED_DELTA_STORAGE_DIR || 'not set'}`);
  }
  console.log();

  let chunker: IChunkFromSource | undefined;
  let chunkerQueue: ChunkerQueue = new ChunkerQueue({
    QueueUrl: process.env.SQS_QUEUE_URL,
    region: process.env.REGION,
    isEcsTask: isEcsTask()
  });
  
  let exitCode = 0;
  const timer = new Timer();
  timer.start();

  try {
    // Enable task protection for 4 hours (protects from sigkills by ECS during scale-in)
    await new TaskProtection(60 * 4).enable();

    // Read additional configuration from environment
    const {
      CHUNKS_BUCKET: chunksBucket,
      REGION: region,
      ITEMS_PER_CHUNK: itemsPerChunkStr = '200',
      PERSON_ID_FIELD: personIdField = 'personid',
      DRY_RUN: dryRun = 'false'
    } = process.env;

    // Validate bucket name required for output is provided.
    if (!chunksBucket) {
      console.error('ERROR: CHUNKS_BUCKET environment variable is required');
      exitCode = 1;
      return;
    }

    // Validate items per chunk is a positive integer
    const itemsPerChunk = parseInt(itemsPerChunkStr, 10);
    if (isNaN(itemsPerChunk) || itemsPerChunk <= 0) {
      console.error(`ERROR: Invalid ITEMS_PER_CHUNK: ${itemsPerChunkStr}`);
      exitCode = 1;
      return;
    }

    // Instantiate general chunker params object to pass to either chunking class.
    const chunkFromParams: ChunkFromParams = { 
      chunksBucket, region, itemsPerChunk, personIdField, dryRun
    };

    // Get chunking operation instance based on source type (API or S3)
    const config = await getConfig();
    chunker = await getChunkerInstance(config, chunkerQueue);

    // Bail out if there is some kind of unexpected lapse in configuration or message parameters that leaves us without a clear source of person data to chunk from.
    if(!chunker) {
      console.error('ERROR: Insufficient task parameters. Must provide either API config or S3 input parameters via SQS message or environment variables.');
      exitCode = 1;
      await pauseBeforeEarlyExit(30); // Allow time for ECS auto scaling to stabilize before exiting
      return;
    }

    // Bail out if there are no messages in the queue (this likely means the service is still scaling down after processing the last message and deleting it from the queue, and we should just exit the task)
    if(chunker.noMessagesFromQueue) {
      console.log('⊘ No messages in queue - exiting');
      exitCode = 0;
      await pauseBeforeEarlyExit(30); // Allow time for ECS auto scaling to stabilize before exiting
      return;
    }

    const metadataBroker = new MetadataBroker({
      config, bucketName: chunksBucket, chunkDirectory: chunker?.getChunkDirectory(), region
    });

    const terminalErrorEncountered = await metadataBroker.isTerminalErrorEncountered();
    if (terminalErrorEncountered) {
      console.log('⊘ Cancelling. A terminal chunking error marker already exists for this chunk directory.');
      exitCode = 1;
      await pauseBeforeEarlyExit(30); // Allow time for ECS auto scaling to stabilize before exiting
      return;
    }

    // Completion short-circuit: once any parallel task has encountered a partial batch, the
    // source queue can only be as drained or more drained by now, so a late-arriving task (based
    // on an SQS message created before that happened) can be safely abandoned - see
    // MetadataBroker.isAlreadyFinished doc comment.
    if (await cancelIfAlreadyFinished(metadataBroker, chunker, 'start-up')) {
      await pauseBeforeEarlyExit(30); // Allow time for ECS auto scaling to stabilize before exiting
      exitCode = 0;
      return;
    }

    if(chunker instanceof ChunkFromAPI) {
      const chunkDirectory = chunker.getChunkDirectory();
      if (chunkerQueue.hasAtomicCounterSupport()) {
        chunker.setChunkOrdinalAllocator(chunkerQueue.createChunkOrdinalAllocator());
        console.log('Chunk ordinal mode: atomic-allocator');
      } else {
        console.log('Chunk ordinal mode: offset-derived fallback (non-atomic)');
      }

      // Send next chunking message BEFORE starting this task's processing.
      // This enables true parallelism: the next task can start before the current one finishes.
      //
      // NOTE: Run flags (e.g. previousStateSource, personRecordProcessorAddons) are propagated through
      // subsequent messages for consistency, even though only the first chunker task needs them
      // (to write FLAGS to storage). Subsequent chunker tasks skip the write (conditional write 
      // pattern), so they don't use these flags. Processor tasks read FLAGS from storage, not 
      // from messages. Propagation of this FLAG data is not required for subsequent chunker 
      // tasks - it's only needed for the first task. It's done for consistency and 
      // self-describing messages, not functional necessity.
      const partialOrEmptyChunkEncountered = await metadataBroker.hasAnyTaskEncounteredPartial();
      await chunker.sendNextChunkingMessage(chunkerQueue, dryRun.toLowerCase() === 'true', partialOrEmptyChunkEncountered);
    }

    // Where the run's previous state comes from: the message's previousStateSource, except that a run with no baseline
    // (S3 or DynamoDB) must look every person up in the target, whatever it asked for.
    const hasHistoricalData = await sharedDeltaStorageExists(chunksBucket, region);
    const previousStateSourceFromMessage = chunker.getPreviousStateSource();
    let previousStateSource: PreviousStateSource;
    if (previousStateSourceFromMessage === 'target') {
      console.log('✓ previousStateSource=target from the message - will create person cache for lookups (if not already created).');
      previousStateSource = 'target';
    } else if (!hasHistoricalData) {
      console.log(`✓ No historical data found (checked ${storageMode} storage) - setting previousStateSource=target to force target system lookups`);
      previousStateSource = 'target';
    } else if (previousStateSourceFromMessage === 'storage' || previousStateSourceFromMessage === 'storage-then-target') {
      // storage-then-target looks up only the people with no stored hash, directly: no person cache
      console.log(`✓ Historical data exists in ${storageMode} storage and previousStateSource=${previousStateSourceFromMessage} - using delta comparison`);
      previousStateSource = previousStateSourceFromMessage;
    } else {
      throw new Error('The run has no previousStateSource: its message must say where its previous state comes from');
    }
    chunkFromParams.previousStateSource = previousStateSource;

    // Get syncPopulation from chunker
    const syncPopulation = chunker.getSyncPopulation?.() || SyncPopulation.PersonFull;
    console.log(`Sync population type: ${syncPopulation}`);

    // Get personRecordProcessor addon selection from chunker (comma-delimited Addon keys)
    const personRecordProcessorAddons = chunker.getPersonRecordProcessorAddons?.();
    if (personRecordProcessorAddons) {
      console.log(`personRecordProcessor addon(s) requested: ${personRecordProcessorAddons}`);
    }

    // Terms endpoint override for the processor tasks (set only for simulated-source runs)
    const termsEndpoint = chunker.getTermsEndpoint?.();
    if (termsEndpoint) {
      console.log(`Terms endpoint for this run: ${termsEndpoint.baseUrl}${termsEndpoint.fetchPath}`);
    }

    // Who or what started the run (the dashboard, the schedule, the Runner), for Run history
    const startedBy = chunker.getStartedBy?.();

    // The processor maximum the run started with (its own override, or the landscape's), for Run history
    const processorScalingCapacity = chunker.getProcessorScalingCapacity?.();

    // Write flags file BEFORE chunking starts so processor tasks can read it immediately
    await metadataBroker.writeFlags({
      bucketName: chunksBucket,
      chunkDirectory: chunker.getChunkDirectory(),
      previousStateSource,
      syncPopulation,
      personRecordProcessorAddons,
      termsEndpoint,
      startedBy,
      processorScalingCapacity,
      dryRun: dryRun === 'true',
      region
    });

    // The run's current terms, fetched once for every processor: the task that wins the claim fetches them (up to
    // an hour of retries, then an earlier run's terms), every other task waits. Before any chunk is written, so no
    // processor goes without them; a failure here fails the run (the catch below marks it). The message is kept hidden
    // from other tasks meanwhile.
    const stopVisibilityHeartbeat = chunkerQueue.keepMessageVisible(chunker.getMessage());
    try {
      const termsConfig = applyTermsEndpoint(await getConfig(), termsEndpoint);
      await ensureRunCurrentTerms({
        store: metadataBroker,
        fetchTerms: () => new BuCdmCurrentTermsDataSource({ config: termsConfig }).fetchRaw(),
        claimedBy: chunker.getMessage()?.MessageId ?? 'local'
      });
    } finally {
      stopVisibilityHeartbeat();
    }

    /**
     * Ensure population cache exists for processor lookup.
     * Cache creation is thread-safe; concurrent tasks will coordinate using marker file locks.
     */
    if(previousStateSource === 'target') {
      const config = await getConfig();
      const { CACHE_FILE_NAME } = AbstractPersonCache;
      const cache = PersonCacheFactory.create(config);
      const cacheParams = { 
        bucketName: chunksBucket, 
        key: chunker.getChunkDirectory() + `/${CACHE_FILE_NAME}`, 
        region: region! 
      };
      await cache.ensureCache(cacheParams);
    }

    // Second end check, just before fetching: the start-up steps above (above all the person cache,
    // which can take minutes) leave a window in which another task may reach the end of the records.
    // This narrows that window but can't close it; a single-request source (one person by BUID) can't be
    // fetched twice in a run anyway, since it depletes after its first fetch (DepletingSingleRequestDataSource).
    if (await cancelIfAlreadyFinished(metadataBroker, chunker, 'before-fetch')) {
      await pauseBeforeEarlyExit(30); // Allow time for ECS auto scaling to stabilize before exiting
      exitCode = 0;
      return;
    }

    await chunker.runChunking(chunkFromParams);
  }
  catch (error) {
    console.error('Error in chunking process:', loggableError(error));
    const chunkDirectory = chunker?.getChunkDirectory?.();
    if (chunkDirectory) {
      try {
        const config = await getConfig();
        const metadataBroker = new MetadataBroker({
          config, bucketName: process.env.CHUNKS_BUCKET!, chunkDirectory, region: process.env.REGION
        });
        // The first failure is the run's cause: a task that failed because the run was already marked failed (one
        // waiting for its current terms, say) leaves that marker as it is rather than replace it with its own error
        if (await metadataBroker.isTerminalErrorEncountered()) {
          console.error('The run was already marked failed: its terminal error is left as it is');
        } else {
          await metadataBroker.markRunFailed({
            bucketName: process.env.CHUNKS_BUCKET!,
            chunkDirectory,
            region: process.env.REGION,
            errorMessage: error instanceof Error ? error.message : String(error)
          });
        }
      } catch (markError: any) {
        console.error(`Failed to persist run-failed marker: ${markError.message}`);
      }
    }
    exitCode = 1;
  }
  finally {
    if(chunker) {
      if(!chunker.noMessagesFromQueue) {
        const message = chunker.getMessage();
        await chunkerQueue.deleteMessageFromQueue(message!);
      }
    }
    timer.stop();
    if(exitCode === 0) {
      timer.logElapsed('\n✓ Chunker process completed successfully');
    } else {
      timer.logElapsed('\n✗ Chunker process failed');
    }
    await new TaskProtection().disable();
    process.exit(exitCode);
  }
}

// Run if executed directly
if (require.main === module) {
  const testEnvironment = TestEnvironment('DOCKER_CHUNKER');

  [
    'CHUNKS_BUCKET',
    'REGION',
    'STACK_ID',
    'ITEMS_PER_CHUNK',
    'PERSON_ID_FIELD',
    'DRY_RUN',
    'SQS_QUEUE_URL',
    'SHARED_DELTA_STORAGE_DIR',
    'IS_ECS_TASK',
    'ECS_AGENT_URI',
    'HURON_PERSON_CONFIG_PATH',
    'SECRET_ARN',
    'HURON_PERSON_CONFIG_JSON',
    'POPULATION_SCOPE',
    'POPULATION_TYPE',
    'CHUNK_DIRECTORY',
    'SINGLE_PERSON_BUID',
    'INPUT_BUCKET',
    'INPUT_KEY',
    'PREVIOUS_STATE_SOURCE',
    'MAX_SCALING_CAPACITY',
    'ECS_CLUSTER_NAME',
    'PROCESSOR_ECS_SERVICE_NAME',
    'PROCESSOR_QUEUE_URL',
    'BOOST_PROCESSOR',
    'STOP_AT_FIRST_PARTIAL',
    'MAX_TOTAL_RECORDS',
    'CACHE_ENABLED',
    'CACHE_PATH',
    'RETRY_STRATEGY',
  ].forEach(testEnvironment.getVar);

  main();
}
