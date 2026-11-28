import { Annotations, CfnResource, Stack } from 'aws-cdk-lib';
import * as cxapi from 'aws-cdk-lib/cx-api';
import { IFunction } from 'aws-cdk-lib/aws-lambda';
import { IBucket } from 'aws-cdk-lib/aws-s3';
import { IConstruct } from 'constructs';

/**
 * Where resources appear in the CloudFormation console's resource tree, which is built from each resource's
 * `aws:cdk:path` metadata: every segment but the last is a group, and the last labels the resource, except that a
 * last segment of `Resource` shows the resource's logical id instead (e.g. `ChunksBucket/Resource` shows as
 * `AppChunksBucketEAEA0425`).
 *
 * These methods change only that metadata: logical ids, properties and the construct tree stay as they are, so a
 * deploy replaces nothing. Paths must stay unique within the template. Without path metadata (`--no-path-metadata`)
 * they do nothing. See also {@link SingletonPlacementAspect} for the stack-wide singletons CDK creates.
 */
export class ConsoleTree {

  /** Shows `resource` in the console tree as `label`, under `parent`. */
  public static place(resource: CfnResource, parent: IConstruct, label: string): void {
    if (resource.getMetadata(cxapi.PATH_METADATA_KEY) !== undefined) {
      resource.addMetadata(cxapi.PATH_METADATA_KEY, `${parent.node.path}/${label}`);
    }
  }

  /**
   * Shows a bucket's own resource as `label` under the bucket's construct, instead of as its logical id (the bucket's
   * path ends in `Resource`).
   */
  public static labelBucket(bucket: IBucket, label: string): void {
    const resource = bucket.node.defaultChild;
    if (CfnResource.isCfnResource(resource)) {
      ConsoleTree.place(resource, bucket, label);
    }
  }

  /**
   * Shows the permission a `LambdaDestination` creates for `bucket.addEventNotification()` as `label`, under the
   * bucket's `Notifications` construct, beside the notifications resource it serves. CDK creates it directly on the
   * bucket with a generated id (`AllowBucketNotificationsTo<function's unique id>`), so call this after
   * `addEventNotification()`.
   */
  public static placeNotificationPermission(bucket: IBucket, fn: IFunction, label: string): void {
    const notifications = bucket.node.tryFindChild('Notifications');
    const stack = Stack.of(bucket);
    const functionArn = JSON.stringify(stack.resolve(fn.functionArn));
    const permission = bucket.node.children
      .filter(CfnResource.isCfnResource)
      .filter(resource => resource.cfnResourceType === 'AWS::Lambda::Permission')
      .find(resource => JSON.stringify(stack.resolve((resource as any).functionName)) === functionArn);

    if ( ! notifications || ! permission) {
      Annotations.of(bucket).addWarningV2(
        'console-tree:notification-permission',
        `No notification permission for ${fn.node.path} found on this bucket, so it stays where CDK put it in the `
        + 'CloudFormation console tree (call placeNotificationPermission() after addEventNotification())'
      );
      return;
    }
    ConsoleTree.place(permission, notifications, label);
  }
}
