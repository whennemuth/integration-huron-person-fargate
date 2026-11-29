import { App, RemovalPolicy, Stack } from 'aws-cdk-lib';
import { Template } from 'aws-cdk-lib/assertions';
import { Code, Function, Runtime } from 'aws-cdk-lib/aws-lambda';
import { Bucket, EventType } from 'aws-cdk-lib/aws-s3';
import { LambdaDestination } from 'aws-cdk-lib/aws-s3-notifications';
import { BucketDeployment, Source } from 'aws-cdk-lib/aws-s3-deployment';
import { RetentionDays } from 'aws-cdk-lib/aws-logs';
import { CustomResourceConfig } from 'aws-cdk-lib/custom-resources';
import * as cxapi from 'aws-cdk-lib/cx-api';
import { Construct } from 'constructs';
import { SingletonPlacementAspect } from '../lib/SingletonPlacement';

const NOTIFICATIONS_HANDLER = 'BucketNotificationsHandler050a0587b7544547bf325f094a3db834';
const AUTO_DELETE_PROVIDER = 'Custom::S3AutoDeleteObjectsCustomResourceProvider';
const AUTO_DELETE_LOGICAL_ID = 'CustomS3AutoDeleteObjectsCustomResourceProvider';
const DEPLOYMENT_LOGICAL_ID = 'CustomCDKBucketDeployment8693BB64968944B69AAFB0CC9EB8756C';

/** Each resource's logical id mapped to its `aws:cdk:path` metadata. */
const pathsOf = (stack: Stack): Record<string, string | undefined> => {
  const resources = Template.fromStack(stack).toJSON().Resources as Record<string, any>;
  return Object.fromEntries(Object.entries(resources).map(([id, r]) => [id, r.Metadata?.[cxapi.PATH_METADATA_KEY]]));
};

/** The paths of the resources whose logical ids start with the given prefix. */
const pathsOfIds = (paths: Record<string, string | undefined>, logicalIdPrefix: string): (string | undefined)[] =>
  Object.entries(paths).filter(([id]) => id.startsWith(logicalIdPrefix)).map(([, p]) => p).sort();

/** The project's feature flags (cdk.json), e.g. the ones that give a Lambda its own log group */
const PROJECT_CONTEXT: Record<string, unknown> = require('../cdk.json').context;

const newStack = (pathMetadata = true, context: Record<string, unknown> = {}): Stack => {
  const app = new App({ context: { ...context, [cxapi.PATH_METADATA_ENABLE_CONTEXT]: pathMetadata } });
  SingletonPlacementAspect.applyTo(app);
  return new Stack(app, 'TestStack');
};

const autoDeleteBucket = (scope: Construct, id: string): Bucket =>
  new Bucket(scope, id, { autoDeleteObjects: true, removalPolicy: RemovalPolicy.DESTROY });

describe('SingletonPlacementAspect', () => {

  it('places the singletons serving one bucket under that bucket\'s custom resources', () => {
    const stack = newStack();
    const app = new Construct(stack, 'App');
    const bucket = autoDeleteBucket(app, 'ChunksBucket');
    const fn = new Function(app, 'Subscriber', {
      runtime: Runtime.NODEJS_20_X, handler: 'index.handler', code: Code.fromInline('exports.handler = () => {}'),
    });
    bucket.addEventNotification(EventType.OBJECT_CREATED, new LambdaDestination(fn));

    const paths = pathsOf(stack);

    expect(pathsOfIds(paths, NOTIFICATIONS_HANDLER)).toEqual([
      'TestStack/App/ChunksBucket/Notifications/Handler/Function',
      'TestStack/App/ChunksBucket/Notifications/Handler/Role',
    ]);
    expect(pathsOfIds(paths, AUTO_DELETE_LOGICAL_ID)).toEqual([
      'TestStack/App/ChunksBucket/AutoDeleteObjectsCustomResource/AutoDeleteProvider/Function',
      'TestStack/App/ChunksBucket/AutoDeleteObjectsCustomResource/AutoDeleteProvider/Role',
    ]);
    // Only the metadata moves: the logical ids stay those of singletons on the stack, so nothing is replaced
    expect(Object.keys(paths)).toEqual(expect.arrayContaining([
      'CustomS3AutoDeleteObjectsCustomResourceProviderHandler9D90184F',
      'CustomS3AutoDeleteObjectsCustomResourceProviderRole3B1BD092',
      `${NOTIFICATIONS_HANDLER}7ECC3691`,
      `${NOTIFICATIONS_HANDLER}RoleB6FB88EC`,
    ]));
  });

  it('places a singleton serving several buckets under their nearest common ancestor', () => {
    const stack = newStack();
    const edge = new Construct(stack, 'Edge');
    autoDeleteBucket(edge, 'LogsBucket');
    autoDeleteBucket(new Construct(edge, 'Context'), 'ConfigBucket');

    expect(pathsOfIds(pathsOf(stack), AUTO_DELETE_LOGICAL_ID)).toEqual([
      'TestStack/Edge/AutoDeleteProvider/Function',
      'TestStack/Edge/AutoDeleteProvider/Role',
    ]);
  });

  it('leaves a singleton whose consumers share no ancestor below the stack where it is', () => {
    const stack = newStack();
    autoDeleteBucket(new Construct(stack, 'One'), 'Bucket');
    autoDeleteBucket(new Construct(stack, 'Two'), 'Bucket');

    expect(pathsOfIds(pathsOf(stack), AUTO_DELETE_LOGICAL_ID)).toEqual([
      `TestStack/${AUTO_DELETE_PROVIDER}/Handler`,
      `TestStack/${AUTO_DELETE_PROVIDER}/Role`,
    ]);
  });

  it('places the bucket deployment handler under its custom resource, with concise labels', () => {
    const stack = newStack(true, PROJECT_CONTEXT);
    const context = new Construct(stack, 'Context');
    new BucketDeployment(context, 'ConfigDeployment', {
      destinationBucket: new Bucket(context, 'ConfigBucket'),
      sources: [Source.data('config.json', '{}')],
    });
    // As the Shibboleth construct does: it gives the handler a log group of its own (`Resource/logGroup`)
    CustomResourceConfig.of(stack).addLogRetentionLifetime(RetentionDays.ONE_WEEK);

    expect(pathsOfIds(pathsOf(stack), DEPLOYMENT_LOGICAL_ID)).toEqual([
      'TestStack/Context/ConfigDeployment/CustomResource/DeploymentProvider/DefaultLogGroup',
      'TestStack/Context/ConfigDeployment/CustomResource/DeploymentProvider/Function',
      'TestStack/Context/ConfigDeployment/CustomResource/DeploymentProvider/LogGroup',
      'TestStack/Context/ConfigDeployment/CustomResource/DeploymentProvider/Role',
      'TestStack/Context/ConfigDeployment/CustomResource/DeploymentProvider/RolePolicy',
    ]);
  });

  it('leaves bucket deployment handlers in place when there is more than one', () => {
    const stack = newStack();
    const bucket = new Bucket(stack, 'Bucket');
    new BucketDeployment(new Construct(stack, 'A'), 'Deployment', { destinationBucket: bucket, sources: [Source.data('a', 'a')] });
    new BucketDeployment(new Construct(stack, 'B'), 'Deployment', {
      destinationBucket: bucket, sources: [Source.data('b', 'b')], memoryLimit: 512,
    });

    const paths = pathsOfIds(pathsOf(stack), DEPLOYMENT_LOGICAL_ID);
    expect(paths.length).toBeGreaterThan(0);
    expect(paths.every(p => p!.startsWith('TestStack/Custom::CDKBucketDeployment'))).toBe(true);
  });

  it('adds no path metadata when the app is synthesized without it', () => {
    const stack = newStack(false);
    autoDeleteBucket(new Construct(stack, 'App'), 'ChunksBucket');

    expect(Object.values(pathsOf(stack)).filter(Boolean)).toEqual([]);
  });
});
