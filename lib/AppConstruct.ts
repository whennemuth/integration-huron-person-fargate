import { Bucket } from 'aws-cdk-lib/aws-s3';
import { Duration, RemovalPolicy, Tags } from 'aws-cdk-lib/core';
import { Construct } from 'constructs';
import { EcrRepository } from './EcrRepository';
import { EcsInfrastructure } from './EcsInfrastructure';
import { IContext } from '../context/IContext';
import { QueueInfrastructure } from './QueueInfrastructure';
import { SubscribingLambdas } from './SubscribingLambdas';
import { DynamoDbTables } from './DynamoDB';
import { Config } from 'integration-huron-person';
import { Simulator } from './Simulator';
import { HuronPersonSecrets } from './Secrets';
import { ConsoleTree } from './ConsoleTree';
import { isMockLandscape, MOCK_LANDSCAPE_PATTERN } from '../src/Utils';

export interface AppConstructProps {
  context: IContext;
  config: Config;
  tags?: { [key: string]: string };
}

/**
 * Top-level application construct
 * Groups all infrastructure components except custom resource providers
 */
export class AppConstruct extends Construct {
  public readonly ecr: EcrRepository;
  public readonly ecs: EcsInfrastructure;
  public readonly queue: QueueInfrastructure;
  public readonly chunksBucket: Bucket;
  public readonly subscribingLambdas: SubscribingLambdas;
  public readonly simulator?: Simulator;
  public readonly huronPersonSecrets: HuronPersonSecrets;
  public readonly dynamoDbTables: DynamoDbTables;

  constructor(scope: Construct, id: string, props: AppConstructProps) {
    super(scope, id);

    const { context: ctx, config, tags } = props;
    const { S3: { chunksBucket }, TAGS: { Landscape } } = ctx;

    // Source simulation entails target simulation: simulated source data must never reach a real
    // target, so the simulator may only exist in a mock landscape (whose target is always mocked).
    if (ctx.LAMBDA.sourceSimulator?.enabled && !isMockLandscape(Landscape.toLowerCase())) {
      throw new Error(
        `LAMBDA.sourceSimulator.enabled is true, but landscape "${Landscape}" is not a mock landscape ` +
        `(must match ${MOCK_LANDSCAPE_PATTERN}). Disable the source simulator or deploy to a mock landscape.`
      );
    }

    // ========================================
    // 1. ECR Repository
    // ========================================
    this.ecr = new EcrRepository(this, 'Ecr', {
      landscape: Landscape,
      registryId: ctx.ACCOUNT,
      tags,
    });

    // ========================================
    // 2. DynamoDB Table for Processor Statistics
    // ========================================
    this.dynamoDbTables = new DynamoDbTables({ scope: this, id: 'DynamoDb', props: {
      context: ctx,
      tags,
    }});

    // ========================================
    // 3. Target Simulator (mock landscapes only) + Secrets Manager Secret for Huron Person Integration
    // ========================================
    // In a mock landscape the integration config's data target is the target simulator, so the
    // ECS tasks call it through their ordinary Huron client code without knowing it is a fake.
    if (isMockLandscape(Landscape.toLowerCase())) {
      this.simulator = new Simulator(this, 'Simulator', {
        context: ctx,
        mockTargetPersonTable: this.dynamoDbTables.mockTargetPersonTable!,
        tags,
      });
    }
    this.huronPersonSecrets = new HuronPersonSecrets(this, props.context, this.simulator?.dataTargetOverride);
    
    // ========================================
    // 4. ECS Infrastructure (Cluster + Task Definitions)
    // ========================================
    this.ecs = new EcsInfrastructure(this, 'Ecs', {
      repository: this.ecr.repository,
      context: ctx,
      config,
      huronPersonSecrets: this.huronPersonSecrets,
      stackScope: scope,  // Pass stack reference for escape hatches
      dynamoDbTables: this.dynamoDbTables, // Pass DynamoDB tables for task definitions (not in IContext)
      tags,
    });

    // ========================================
    // 4. Queue Infrastructure
    // ========================================
    this.queue = new QueueInfrastructure(this, 'Queue', {
      context: ctx,
      tags,
    });

    // Update task definition with their corresponding queue URLs
    this.ecs.taskDefinitions.chunker.taskDefinition.defaultContainer!.addEnvironment(
      'SQS_QUEUE_URL',
      this.queue.chunkerQueue.queueUrl
    );
    // ProcessorServiceBooster reads processor queue depth to decide whether to "hit the ground
    // running" scale the processor service up early, from within the chunker task.
    this.ecs.taskDefinitions.chunker.taskDefinition.defaultContainer!.addEnvironment(
      'PROCESSOR_QUEUE_URL',
      this.queue.processorQueue.queueUrl
    );
    this.ecs.taskDefinitions.processor.taskDefinition.defaultContainer!.addEnvironment(
      'SQS_QUEUE_URL',
      this.queue.processorQueue.queueUrl
    );
    this.ecs.taskDefinitions.postProcessor.taskDefinition.defaultContainer!.addEnvironment(
      'SQS_QUEUE_URL',
      this.queue.postProcessorQueue.queueUrl
    );
    // DynamoDB mode: the last processor to finish sends the post-processor-trigger message itself
    // (no S3 metadata write to fire the PostProcessorSubscriber Lambda), so it needs the post-processor queue's URL too.
    this.ecs.taskDefinitions.processor.taskDefinition.defaultContainer!.addEnvironment(
      'POST_PROCESSOR_QUEUE_URL',
      this.queue.postProcessorQueue.queueUrl
    );

    // ========================================
    // 5. Chunks Bucket
    // ========================================
    this.chunksBucket = new Bucket(this, 'ChunksBucket', {
      bucketName: `${chunksBucket}-${Landscape.toLowerCase()}`,
      // Lifecycle rules:
      // 1. Temporary chunk files (processed immediately) → configured expiration
      // 2. Delta files (merged by post-processor, but need failsafe) → longer expiration
      //    - Protects frequently-updated shared files (previous-input.ndjson)
      //    - Cleans up orphaned delta chunks from failed post-processors
      lifecycleRules: [
        {
          id: 'expire-chunks',
          prefix: 'chunks/',
          expiration: Duration.days(ctx.S3.chunkExpirationDays),
        },
        {
          id: 'expire-deltas',
          prefix: 'deltas/',
          expiration: Duration.days(ctx.S3.deltaExpirationDays),
          // Longer expiration allows failsafe cleanup while protecting active shared files
          // (previous-input.ndjson is overwritten frequently, resetting its age)
        },
      ],
      removalPolicy: RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });
    // In the CloudFormation console tree, not its logical id (AppChunksBucketEAEA0425, which stays as it is)
    ConsoleTree.labelBucket(this.chunksBucket, 'AppChunksBucket');

    // Apply tags to chunks bucket
    if (tags) {
      Object.entries(tags).forEach(([key, value]) => {
        Tags.of(this.chunksBucket).add(key, value);
      });
    }

    // ========================================
    // 6. Subscribing Lambdas (Chunker & Post-processor)
    // ========================================
    // Create subscribing lambdas before services so chunker lambda can be
    // passed to ChunkerService for the bulk sync schedule's role
    this.subscribingLambdas = new SubscribingLambdas(this, 'SubscribingLambdas', {
      ecsInfra: this.ecs,
      chunksBucket: this.chunksBucket,
      chunkerQueueUrl: this.queue.chunkerQueue.queueUrl,
      processorQueueUrl: this.queue.processorQueue.queueUrl,
      processorQueueArn: this.queue.processorQueue.queueArn,
      postProcessorQueueUrl: this.queue.postProcessorQueue.queueUrl,
      stackScope: scope,
      context: ctx,
      tags,
    });

    // ========================================
    // 7. Chunker Service (Phase 1)
    // ========================================
    // Pass chunker lambda for the bulk sync schedule's role, which may invoke it
    this.ecs.createChunkerService(
      this.queue.chunkerQueue,
      this.queue.chunkerDeadLetterQueue,
      this.subscribingLambdas.chunker.function
    );

    // ========================================
    // 8. Processor Service (Phase 2)
    // ========================================
    // Create processor service as child of ECS infrastructure
    this.ecs.createProcessorService(
      this.queue.processorQueue,
      this.queue.processorDeadLetterQueue
    );

    // ========================================
    // 9. Post-Processor Service (Phase 3)
    // ========================================
    // Post-processor service is ALWAYS needed for both S3 and DynamoDB modes:
    // - S3 mode: File consolidation + deferred deletion handling
    // - DynamoDB mode: Deferred deletion handling (no file consolidation)
    // 
    // Both modes require DeferredDeleteHandler to soft-delete records removed from source.
    this.ecs.createPostProcessorService(
      this.queue.postProcessorQueue,
      this.queue.postProcessorDeadLetterQueue
    );
    console.log('[PostProcessorService] Created (both S3 and DynamoDB modes require post-processor for deletion handling)');

    
    // Source simulator (optional, mock landscapes only): mock API for testing without the 30-minute cooldown.
    // Needs the config secret, which in turn needed the target simulator, hence the second step.
    this.simulator?.createSourceSimulator(this.huronPersonSecrets);
  }
}
