import { App, Aspects, RemovalPolicy, Stack } from 'aws-cdk-lib';
import { Template } from 'aws-cdk-lib/assertions';
import { Code, Function, Runtime } from 'aws-cdk-lib/aws-lambda';
import { Bucket, EventType } from 'aws-cdk-lib/aws-s3';
import { LambdaDestination } from 'aws-cdk-lib/aws-s3-notifications';
import * as cxapi from 'aws-cdk-lib/cx-api';
import { Construct } from 'constructs';
import { SingletonPlacementAspect } from '../lib/SingletonPlacement';

const NOTIFICATIONS_HANDLER = 'BucketNotificationsHandler050a0587b7544547bf325f094a3db834';
const AUTO_DELETE_PROVIDER = 'Custom::S3AutoDeleteObjectsCustomResourceProvider';

/** Each resource's logical id mapped to its `aws:cdk:path` metadata. */
const pathsOf = (stack: Stack): Record<string, string | undefined> => {
  const resources = Template.fromStack(stack).toJSON().Resources as Record<string, any>;
  return Object.fromEntries(Object.entries(resources).map(([id, r]) => [id, r.Metadata?.[cxapi.PATH_METADATA_KEY]]));
};

const pathsUnder = (paths: Record<string, string | undefined>, segment: string): string[] =>
  Object.values(paths).filter((p): p is string => !!p && p.includes(`/${segment}/`)).sort();

const newStack = (pathMetadata = true): Stack => {
  const app = new App({ context: { [cxapi.PATH_METADATA_ENABLE_CONTEXT]: pathMetadata } });
  Aspects.of(app).add(new SingletonPlacementAspect());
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

    expect(pathsUnder(paths, NOTIFICATIONS_HANDLER)).toEqual([
      `TestStack/App/ChunksBucket/Notifications/${NOTIFICATIONS_HANDLER}/Resource`,
      `TestStack/App/ChunksBucket/Notifications/${NOTIFICATIONS_HANDLER}/Role/Resource`,
    ]);
    expect(pathsUnder(paths, AUTO_DELETE_PROVIDER)).toEqual([
      `TestStack/App/ChunksBucket/AutoDeleteObjectsCustomResource/${AUTO_DELETE_PROVIDER}/Handler`,
      `TestStack/App/ChunksBucket/AutoDeleteObjectsCustomResource/${AUTO_DELETE_PROVIDER}/Role`,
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

    expect(pathsUnder(pathsOf(stack), AUTO_DELETE_PROVIDER)).toEqual([
      `TestStack/Edge/${AUTO_DELETE_PROVIDER}/Handler`,
      `TestStack/Edge/${AUTO_DELETE_PROVIDER}/Role`,
    ]);
  });

  it('leaves a singleton whose consumers share no ancestor below the stack where it is', () => {
    const stack = newStack();
    autoDeleteBucket(new Construct(stack, 'One'), 'Bucket');
    autoDeleteBucket(new Construct(stack, 'Two'), 'Bucket');

    expect(pathsUnder(pathsOf(stack), AUTO_DELETE_PROVIDER)).toEqual([
      `TestStack/${AUTO_DELETE_PROVIDER}/Handler`,
      `TestStack/${AUTO_DELETE_PROVIDER}/Role`,
    ]);
  });

  it('adds no path metadata when the app is synthesized without it', () => {
    const stack = newStack(false);
    autoDeleteBucket(new Construct(stack, 'App'), 'ChunksBucket');

    expect(Object.values(pathsOf(stack)).filter(Boolean)).toEqual([]);
  });
});
