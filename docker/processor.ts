/**
 * Processor Entry Point Router (Phase 2)
 * 
 * This module acts as a switchboard that routes to the appropriate processor
 * implementation based on storage mode detected from environment variables.
 * 
 * ## Storage Mode Selection
 *
 * Switches on PREVIOUS_STORAGE_TYPE, which CDK bakes into every task definition:
 * - 's3' → S3 mode
 * - 'dynamodb' → DynamoDB mode, which also requires both DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME and
 *   DYNAMODB_PERSON_HISTORY_TABLE_NAME
 * - unset, or any other value → throws
 * 
 * ## Architecture
 * 
 * ### S3 Mode (src/processing/ProcessorForS3.ts)
 * - Writes mini-deltas to S3 for each chunk
 * - Maintains coordination via marker files
 * - Post-processor consolidates all chunk deltas into single previous-input.ndjson
 * 
 * ### DynamoDB Mode (src/processing/ProcessorForDynamoDb.ts)
 * - Writes directly to PersonCurrentState and PersonHistory tables
 * - No mini-deltas or marker files needed
 * - Post-processor only handles deletion detection
 * 
 * ## Deployment
 * 
 * This single entry point is used for both modes:
 * - Docker image: Built once, contains both implementations
 * - ECS task: CMD="node dist/docker/processor.js"
 * - PREVIOUS_STORAGE_TYPE determines which implementation runs
 * 
 * ## Environment Variables
 * 
 * Mode Selection:
 * - PREVIOUS_STORAGE_TYPE: 's3' or 'dynamodb' (required)
 * 
 * Common Variables (both modes):
 * - REGION: AWS region
 * - CHUNKS_BUCKET: S3 bucket with chunk files
 * - CHUNK_KEY or SQS_QUEUE_URL: Chunk location
 * - STATIC_MAP_USAGE: Static map configuration
 * - PREVIOUS_STATE_SOURCE: storage or target, for a chunk whose run has no Flags (a local run)
 * - DRY_RUN: No-op mode
 * 
 * S3 Mode Specific:
 * - SHARED_DELTA_STORAGE_DIR: Path for merged previous-input.ndjson
 * 
 * DynamoDB Mode Specific:
 * - DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME: Current state table
 * - DYNAMODB_PERSON_HISTORY_TABLE_NAME: History audit table
 * - DYNAMODB_STATISTICS_TABLE_NAME: Error tracking table
 */

import { TestEnvironment } from 'integration-core';
import { PersonRecordProcessor, loggableError } from 'integration-huron-person';
import { QueueReader } from '../src/Queue';

// Import both processor implementations
import { IContext } from '../context/IContext';
import { main as mainDynamoDb } from '../src/processing/ProcessorForDynamoDb';
import { main as mainS3 } from '../src/processing/ProcessorForS3';

/**
 * Route to appropriate processor based on storage mode (PREVIOUS_STORAGE_TYPE; see the header above).
 * 
 * @param personRecordProcessor - Optional pre-resolved personRecordProcessor hook, threaded
 * through to whichever implementation is routed to (DRY - callers/tests can inject one instead
 * of relying on each implementation's own Flags-based resolution). If omitted, each
 * implementation resolves it independently from the chunk's Flags.
 */
async function main(queueReader: QueueReader, personRecordProcessor?: PersonRecordProcessor) {
  const { 
    PREVIOUS_STORAGE_TYPE,
    DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME, 
    DYNAMODB_PERSON_HISTORY_TABLE_NAME 
  } = process.env;

  if(!PREVIOUS_STORAGE_TYPE) {
    throw new Error('PREVIOUS_STORAGE_TYPE environment variable is not set.');
  }

  // Detect storage mode from environment
  const previousStorageType = PREVIOUS_STORAGE_TYPE.toLowerCase() as IContext['PREVIOUS_STORAGE_TYPE'];
  switch(previousStorageType) {
    case 's3':
      console.log('🔀 Router: S3 mode (PREVIOUS_STORAGE_TYPE=s3)');
      console.log('   Routing to mainS3\n');
      await mainS3(queueReader, personRecordProcessor);
      break;
    case 'dynamodb':
      if (!DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME || !DYNAMODB_PERSON_HISTORY_TABLE_NAME) {
        throw new Error('DynamoDB mode requires both DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME and DYNAMODB_PERSON_HISTORY_TABLE_NAME to be set.');
      }
      console.log('🔀 Router: DynamoDB mode (PREVIOUS_STORAGE_TYPE=dynamodb)');
      console.log('   Routing to mainDynamoDb\n');
      await mainDynamoDb(queueReader, personRecordProcessor);
      break;
    default:
      throw new Error(`Unsupported storage type: ${previousStorageType}`);
  }
}

// Run if executed directly
if (require.main === module) {
  const testEnvironment = TestEnvironment('DOCKER_PROCESSOR');

  // Declare all environment variables used across both implementations
  [
    // Common variables
    'REGION',
    'CHUNKS_BUCKET',
    'CHUNK_KEY',
    'SQS_QUEUE_URL',
    'HURON_PERSON_CONFIG_JSON',
    'STATIC_MAP_USAGE',
    'PREVIOUS_STORAGE_TYPE',
    'DRY_RUN',
    'PREVIOUS_STATE_SOURCE',
    'RETRY_STRATEGY',
    'IS_ECS_TASK',
    'ECS_AGENT_URI',
    'HURON_PERSON_CONFIG_PATH',
    'SECRET_ARN',
    'CACHE_ENABLED',
    'CACHE_PATH',
    
    // S3 mode specific
    'SHARED_DELTA_STORAGE_DIR',
    
    // DynamoDB mode specific
    'DYNAMODB_PERSON_CURRENT_STATE_TABLE_NAME',
    'DYNAMODB_PERSON_HISTORY_TABLE_NAME',
    'DYNAMODB_STATISTICS_TABLE_NAME'
  ].forEach(testEnvironment.getVar);

  main(QueueReader.getInstance()).catch(error => {
    console.error('Fatal error in processor router:', loggableError(error));
    process.exit(1);
  });
}
