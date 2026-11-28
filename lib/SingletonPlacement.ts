import { CfnResource, IAspect, Stack } from 'aws-cdk-lib';
import * as cxapi from 'aws-cdk-lib/cx-api';
import { IConstruct } from 'constructs';

/**
 * A stack-wide singleton CDK creates on the stack itself (`Stack.of(scope)`) for a feature configured on another
 * construct, and how to find the constructs it serves.
 */
interface StackSingleton {
  /** The singleton's construct id, a direct child of the stack. */
  id: string;
  /** The CloudFormation type of the custom resources the singleton backs. */
  consumerType: string;
}

/**
 * The singletons placed by {@link SingletonPlacementAspect}:
 * - `autoDeleteObjects: true` on a bucket: the provider behind its `Custom::S3AutoDeleteObjects` resource
 *   (`<bucket>/AutoDeleteObjectsCustomResource/Default`).
 * - `bucket.addEventNotification()`: the handler behind its `Custom::S3BucketNotifications` resource
 *   (`<bucket>/Notifications/Resource`).
 */
export const STACK_SINGLETONS: StackSingleton[] = [
  { id: 'Custom::S3AutoDeleteObjectsCustomResourceProvider', consumerType: 'Custom::S3AutoDeleteObjects' },
  { id: 'BucketNotificationsHandler050a0587b7544547bf325f094a3db834', consumerType: 'Custom::S3BucketNotifications' },
];

/**
 * Places CDK's stack-wide singletons in the CloudFormation console's resource tree under the constructs they serve,
 * instead of at the top of the stack.
 *
 * The console builds that tree from each resource's `aws:cdk:path` metadata. CDK creates these singletons directly on
 * the stack, and moving the constructs would change their logical ids (replacing the Lambdas and roles), so this
 * rewrites only the path metadata of the singleton's resources: the stack prefix becomes the path of the lowest
 * construct holding everything the singleton serves. One consumer: under that consumer (e.g.
 * `App/ChunksBucket/Notifications/BucketNotificationsHandler.../Resource`); several: under their nearest common
 * ancestor. Logical ids, properties and the construct tree stay as they are, so a deploy changes metadata only.
 *
 * A singleton with no consumers, or whose consumers share no ancestor below the stack, is left where it is, as are
 * resources synthesized without path metadata (`--no-path-metadata`).
 */
export class SingletonPlacementAspect implements IAspect {

  public visit(node: IConstruct): void {
    if ( ! Stack.isStack(node)) {
      return;
    }
    for (const singleton of STACK_SINGLETONS) {
      SingletonPlacementAspect.place(node, singleton);
    }
  }

  private static place(stack: Stack, singleton: StackSingleton): void {
    const construct = stack.node.tryFindChild(singleton.id);
    if ( ! construct) {
      return;
    }

    // Each consumer's resource is the default child of the construct that represents it (the CustomResource L2)
    const consumers = SingletonPlacementAspect.resourcesInStack(stack)
      .filter(resource => resource.cfnResourceType === singleton.consumerType)
      .map(resource => resource.node.scope)
      .filter((scope): scope is IConstruct => scope !== undefined);

    const anchor = SingletonPlacementAspect.commonAncestor(consumers);
    if ( ! anchor || anchor === stack) {
      return;
    }

    const fromPrefix = `${stack.node.path}/${singleton.id}`;
    const toPrefix = `${anchor.node.path}/${singleton.id}`;
    for (const resource of construct.node.findAll().filter(CfnResource.isCfnResource)) {
      const path = resource.getMetadata(cxapi.PATH_METADATA_KEY);
      if (typeof path === 'string' && (path === fromPrefix || path.startsWith(`${fromPrefix}/`))) {
        resource.addMetadata(cxapi.PATH_METADATA_KEY, toPrefix + path.substring(fromPrefix.length));
      }
    }
  }

  /** The stack's own resources, not those of stacks nested in it. */
  private static resourcesInStack(stack: Stack): CfnResource[] {
    return stack.node.findAll()
      .filter(CfnResource.isCfnResource)
      .filter(resource => Stack.of(resource) === stack);
  }

  /** The lowest construct that is, or contains, every one of the given constructs. */
  private static commonAncestor(constructs: IConstruct[]): IConstruct | undefined {
    if (constructs.length === 0) {
      return undefined;
    }
    const lineages = constructs.map(construct => construct.node.scopes);
    let ancestor: IConstruct | undefined;
    for (let depth = 0; lineages.every(lineage => depth < lineage.length); depth++) {
      const candidate = lineages[0][depth];
      if ( ! lineages.every(lineage => lineage[depth] === candidate)) {
        break;
      }
      ancestor = candidate;
    }
    return ancestor;
  }
}
