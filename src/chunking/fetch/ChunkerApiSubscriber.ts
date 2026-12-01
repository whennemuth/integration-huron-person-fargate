import { SQSClient, SendMessageCommand } from '@aws-sdk/client-sqs';
import { ApiChunkerEvent } from '../ChunkerSubscriber';
import { SyncPopulation } from '../../../docker/chunkTypes';
import { TaskParameters } from './ChunkFromAPI';
import { CHUNKER_SUBSCRIBER_BASE_NAME } from '../../Utils';
import { previousStateRefusal, previousStateSourceIn } from '../PreviousStateSource';
import { loggableError } from 'integration-huron-person';

export const FUNCTION_BASE_NAME = CHUNKER_SUBSCRIBER_BASE_NAME;

const { 
  CHUNKER_QUEUE_URL,
  REGION: region,
  DRY_RUN = 'false' 
} = process.env;

const sqsClient = new SQSClient({ region });

/**
 * API-based Chunker Subscriber
 * 
 * Handles EventBridge schedule events that trigger periodic API-based chunker Fargate tasks via SQS.
 * 
 * This function is called by an EventBridge schedule (configured in ChunkerService) to periodically
 * fetch person records from the BU CDM API endpoint. It sends a message to the chunker's SQS queue
 * with API endpoint parameters. The QueueProcessingFargateService monitors the queue depth and
 * auto-scales to process messages.
 * 
 * NOTE: This function may also be called manually as part of Runner operation or any of its decorators.
 * 
 * Sequence:
 * 1. EventBridge schedule triggers the main ChunkerSubscriber Lambda on a cron schedule
 * 2. ChunkerSubscriber delegates to this handler
 * 3. Handler sends message to SQS queue with task parameters (
 *      DATASOURCE_ENDPOINTCONFIG_PEOPLE_BASE_URL, 
 *      DATASOURCE_ENDPOINTCONFIG_PEOPLE_PATH,
 *      POPULATION_TYPE
 * )
 * 4. QueueProcessingFargateService detects queue depth increase
 * 5. Service auto-scales up (increases desired count)
 * 6. ECS launches Fargate task(s) that read from queue
 * 7. Task fetches person data from API endpoint and creates NDJSON chunks
 * 8. Queue depth decreases, service scales back down
 * 
 * Input Event Structure:
 * {
 *   baseUrl: string,              // API base URL (e.g., 'https://api.bu.edu')
 *   fetchPath: string,            // API fetch path (e.g., '/people/v1')
 *   populationType: string,       // 'person-full' or 'person-delta'
 *   previousStateSource: string,  // 'storage' or 'target' (a bulk reset). Refused when missing, and when the event
 *                                 // carries the bulkReset / trustPreviousStorage pair it replaced.
 *   processingMetadata?: {
 *     processedAt?: string,
 *     processorVersion?: string
 *   }
 * }
 * 
 * The populationType field determines what data is fetched:
 * - 'person-full': Fetch all person records (initial sync or full refresh)
 * - 'person-delta': Fetch only changed person records (incremental sync)
 * 
 * Note: This handler is invoked by the landscape's bulk sync schedule (EventBridge Scheduler)
 * with a synthetic event containing API endpoint configuration (e.g. ScheduledRun.scheduleInput()).
 * The schedule is managed at run time through ScheduledRun (src/schedule/), never deployed.
 * 
 * @param event - API-based chunker event
 * @returns Response object with status code and message
 */
export async function handleApiEvent(event: ApiChunkerEvent, chunkerQueueUrl?:string): Promise<any> {
  // Extract API parameters from event
  const { 
    baseUrl, fetchPath, populationType, iterationLimit = 0, offset = 0,
    chunkDirectory, personRecordProcessorAddons, termsEndpoint, startedBy, processorScalingCapacity,
    processingMetadata: { processedAt, processorVersion } = {} 
  } = event;

  const { PersonDelta, PersonFull } = SyncPopulation;

  // Extract environment variables
  const dryRun = DRY_RUN.toLowerCase() === 'true';

  const QueueUrl = chunkerQueueUrl || CHUNKER_QUEUE_URL;

  // Validate environment variables
  if (!QueueUrl) {
    console.error('Missing required environment variable: CHUNKER_QUEUE_URL');
    return { statusCode: 500, body: 'Server configuration error, missing CHUNKER_QUEUE_URL environment variable' };
  }

  // Validate required event fields
  if (!baseUrl || !fetchPath || !populationType) {
    const errMsg = 'Invalid API event: Missing required fields (baseUrl, fetchPath, populationType)';
    console.error(errMsg);
    return { statusCode: 400, body: errMsg };
  }

  // Validate populationType
  const validPopulationTypes = [PersonFull, PersonDelta];
  if (!validPopulationTypes.includes(populationType)) {
    const errMsg = `Invalid populationType: ${populationType}. Must be one of: ${validPopulationTypes.join(', ')}`;
    console.error(errMsg);
    return { statusCode: 400, body: errMsg };
  }

  // Where the run's previous state comes from: no default (src/chunking/PreviousStateSource.ts)
  const previousStateProblem = previousStateRefusal(event);
  if (previousStateProblem) {
    const errMsg = `Invalid API event: ${previousStateProblem}`;
    console.error(errMsg);
    return { statusCode: 400, body: errMsg };
  }

  // End early if in dry run mode
  if (dryRun) {
    const msg = `[DRY RUN] Would start Fargate task for API fetch: ${baseUrl}${fetchPath} (${populationType})`;
    console.log(msg);
    return { statusCode: 200, body: msg };
  }

  console.log(`Processing API fetch: ${baseUrl}${fetchPath} (${populationType})`);

  // Send message to SQS queue to trigger chunker task
  // The QueueProcessingFargateService will detect the message and auto-scale to process it
  // Message format uses camelCase (standardized across all message bodies)
  const message = {
    baseUrl,
    fetchPath,
    populationType,
    previousStateSource: previousStateSourceIn(event)!,
    iterationLimit,
    offset,
  } as TaskParameters;

  if(chunkDirectory) {
    message.chunkDirectory = chunkDirectory;
  }

  if(personRecordProcessorAddons) {
    message.personRecordProcessorAddons = personRecordProcessorAddons;
  }

  if(termsEndpoint) {
    message.termsEndpoint = termsEndpoint;
  }

  if(startedBy) {
    message.startedBy = startedBy;
  }

  if(processorScalingCapacity) {
    message.processorScalingCapacity = processorScalingCapacity;
  }

  try {
    console.log('📤 Sending message to chunker queue:', JSON.stringify(message));
    await sqsClient.send(new SendMessageCommand({
      QueueUrl,
      MessageBody: JSON.stringify(message),
    }));
    console.log('✅ Message sent to queue successfully');
    console.log('   QueueProcessingFargateService will auto-scale to process this message');
    return { statusCode: 200, body: 'Message sent to chunker queue' };
  } catch (error) {
    console.error('❌ Failed to send message to queue:', loggableError(error));
    throw error;
  }
}
