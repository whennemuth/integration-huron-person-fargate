import { App, CfnResource, Stack } from 'aws-cdk-lib';
import { Annotations, Match, Template } from 'aws-cdk-lib/assertions';
import { Code, Function, Runtime } from 'aws-cdk-lib/aws-lambda';
import { Bucket, EventType } from 'aws-cdk-lib/aws-s3';
import { LambdaDestination } from 'aws-cdk-lib/aws-s3-notifications';
import * as cxapi from 'aws-cdk-lib/cx-api';
import { Construct } from 'constructs';
import { ConsoleTree } from '../lib/ConsoleTree';

/** The `aws:cdk:path` metadata of each resource of the given type, keyed by logical id. */
const pathsOf = (stack: Stack, type: string): Record<string, string | undefined> => {
  const resources = Template.fromStack(stack).findResources(type);
  return Object.fromEntries(Object.entries(resources).map(([id, r]) => [id, r.Metadata?.[cxapi.PATH_METADATA_KEY]]));
};

const setUp = (pathMetadata = true) => {
  const app = new App({ context: { [cxapi.PATH_METADATA_ENABLE_CONTEXT]: pathMetadata } });
  const stack = new Stack(app, 'TestStack');
  const scope = new Construct(stack, 'App');
  const bucket = new Bucket(scope, 'ChunksBucket');
  const newFunction = (id: string) => new Function(scope, id, {
    runtime: Runtime.NODEJS_20_X, handler: 'index.handler', code: Code.fromInline('exports.handler = () => {}'),
  });
  return { stack, bucket, processor: newFunction('ProcessorFunction'), postProcessor: newFunction('PostProcessorFunction') };
};

describe('ConsoleTree', () => {

  it('labels a bucket under its own construct, keeping its logical id', () => {
    const { stack, bucket } = setUp();
    const logicalIdBefore = stack.getLogicalId(bucket.node.defaultChild as any);

    ConsoleTree.labelBucket(bucket, 'AppChunksBucket');

    expect(pathsOf(stack, 'AWS::S3::Bucket')).toEqual({ [logicalIdBefore]: 'TestStack/App/ChunksBucket/AppChunksBucket' });
  });

  it('places each notification permission under the bucket\'s Notifications, keeping its logical id', () => {
    const { stack, bucket, processor, postProcessor } = setUp();
    bucket.addEventNotification(EventType.OBJECT_CREATED, new LambdaDestination(processor), { prefix: 'chunks/' });
    bucket.addEventNotification(EventType.OBJECT_CREATED, new LambdaDestination(postProcessor), { prefix: 'deltas/' });
    // Not from a synthesized template: an app synthesizes once, so that would freeze the paths before they move
    const logicalIdsBefore = bucket.node.children.filter(CfnResource.isCfnResource)
      .filter(r => r.cfnResourceType === 'AWS::Lambda::Permission').map(r => stack.getLogicalId(r)).sort();

    ConsoleTree.placeNotificationPermission(bucket, processor, 'AllowProcessorFunction');
    ConsoleTree.placeNotificationPermission(bucket, postProcessor, 'AllowPostProcessorFunction');

    const paths = pathsOf(stack, 'AWS::Lambda::Permission');
    expect(logicalIdsBefore).toHaveLength(2);
    expect(Object.keys(paths).sort()).toEqual(logicalIdsBefore);
    expect(Object.values(paths).sort()).toEqual([
      'TestStack/App/ChunksBucket/Notifications/AllowPostProcessorFunction',
      'TestStack/App/ChunksBucket/Notifications/AllowProcessorFunction',
    ]);
    // Each label went to its own function's permission
    const processorPermission = Object.entries(Template.fromStack(stack).findResources('AWS::Lambda::Permission'))
      .find(([, r]) => r.Properties.FunctionName['Fn::GetAtt'][0] === stack.getLogicalId(processor.node.defaultChild as any))!;
    expect(paths[processorPermission[0]]).toBe('TestStack/App/ChunksBucket/Notifications/AllowProcessorFunction');
  });

  it('warns, and moves nothing, when called before addEventNotification()', () => {
    const { stack, bucket, processor } = setUp();

    ConsoleTree.placeNotificationPermission(bucket, processor, 'AllowProcessorFunction');

    Annotations.fromStack(stack).hasWarning('/TestStack/App/ChunksBucket', Match.stringLikeRegexp('No notification permission'));
  });

  it('adds no path metadata when the app is synthesized without it', () => {
    const { stack, bucket } = setUp(false);

    ConsoleTree.labelBucket(bucket, 'AppChunksBucket');

    expect(Object.values(pathsOf(stack, 'AWS::S3::Bucket'))).toEqual([undefined]);
  });
});
