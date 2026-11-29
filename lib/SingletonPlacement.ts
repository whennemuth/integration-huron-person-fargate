import { AspectPriority, Aspects, CfnResource, IAspect, Stack } from 'aws-cdk-lib';
import * as cxapi from 'aws-cdk-lib/cx-api';
import { IConstruct } from 'constructs';

/**
 * A stack-wide singleton CDK creates on the stack itself (`Stack.of(scope)`) for a feature configured on another
 * construct, how to find the constructs it serves, and the concise names to show it by.
 */
interface StackSingleton {
  /** Matches the singleton's construct id, a direct child of the stack. */
  id: RegExp;
  /** The CloudFormation type of the custom resources the singleton backs. */
  consumerType: string;
  /** The singleton's group in the console tree, in place of its construct id. */
  label: string;
  /**
   * Each of the singleton's resources, by its path below the singleton, mapped to its label in the group. A path not
   * listed keeps its segments (e.g. after a CDK upgrade adds a resource).
   */
  resources: Record<string, string>;
}

/**
 * The singletons placed by {@link SingletonPlacementAspect}:
 * - `autoDeleteObjects: true` on a bucket: the provider behind its `Custom::S3AutoDeleteObjects` resource
 *   (`<bucket>/AutoDeleteObjectsCustomResource/Default`).
 * - `bucket.addEventNotification()`: the handler behind its `Custom::S3BucketNotifications` resource
 *   (`<bucket>/Notifications/Resource`).
 * - A cross-region reference, such as a Lambda@Edge function's ARN read into a distribution's region: the provider
 *   behind its `Custom::CrossRegionStringParameterReader` resources (`<edge function>/ArnReader/Default`).
 * - `BucketDeployment`: the Lambda behind its `Custom::CDKBucketDeployment` resource
 *   (`<deployment>/CustomResource/Default`). Its id ends in a fixed uuid, plus suffixes for any memory, storage or VPC
 *   settings.
 *
 * A last segment of `Resource` would show the resource's logical id, so every label here is something else.
 */
export const STACK_SINGLETONS: StackSingleton[] = [
  {
    id: /^Custom::S3AutoDeleteObjectsCustomResourceProvider$/,
    consumerType: 'Custom::S3AutoDeleteObjects',
    label: 'AutoDeleteProvider',
    resources: { 'Handler': 'Function', 'Role': 'Role' },
  },
  {
    id: /^BucketNotificationsHandler050a0587b7544547bf325f094a3db834$/,
    consumerType: 'Custom::S3BucketNotifications',
    label: 'Handler',
    resources: { 'Resource': 'Function', 'Role/Resource': 'Role' },
  },
  {
    id: /^Custom::CrossRegionStringParameterReaderCustomResourceProvider$/,
    consumerType: 'Custom::CrossRegionStringParameterReader',
    label: 'ArnReaderProvider',
    resources: { 'Handler': 'Function', 'Role': 'Role' },
  },
  {
    id: /^Custom::CDKBucketDeployment8693BB64968944B69AAFB0CC9EB8756C/,
    consumerType: 'Custom::CDKBucketDeployment',
    label: 'DeploymentProvider',
    resources: {
      'Resource': 'Function',
      'Resource/logGroup/Resource': 'LogGroup',
      'LogGroup/Resource': 'DefaultLogGroup',
      'ServiceRole/Resource': 'Role',
      'ServiceRole/DefaultPolicy/Resource': 'RolePolicy',
    },
  },
];

/**
 * Places CDK's stack-wide singletons in the CloudFormation console's resource tree under the constructs they serve,
 * instead of at the top of the stack, with concise names instead of their construct ids.
 *
 * The console builds that tree from each resource's `aws:cdk:path` metadata (see {@link ConsoleTree}). CDK creates
 * these singletons directly on the stack, and moving the constructs would change their logical ids (replacing the
 * Lambdas and roles), so this rewrites only the path metadata of the singleton's resources, to
 * `<anchor>/<label>/<resource label>`, where the anchor is the lowest construct holding everything the singleton
 * serves. One consumer: that consumer (e.g. `App/ChunksBucket/Notifications/Handler/Function`); several: their
 * nearest common ancestor. Logical ids, properties and the construct tree stay as they are, so a deploy changes
 * metadata only.
 *
 * A singleton is left where it is when it has no consumers, when its consumers share no ancestor below the stack, or
 * when more than one construct of its kind is in the stack (e.g. two `BucketDeployment` handlers with different
 * memory settings, whose consumers can't be told apart by type). So are resources synthesized without path metadata
 * (`--no-path-metadata`).
 */
export class SingletonPlacementAspect implements IAspect {

  /** Where each singleton construct goes (`undefined`: it stays), worked out once per singleton. */
  private readonly placements = new Map<IConstruct, { fromPrefix: string; toPrefix: string; singleton: StackSingleton } | undefined>();

  /**
   * Adds the aspect to `scope` (the app, for every stack), after the other aspects on each construct. Some aspects
   * add resources to the singletons while synthesis walks the tree (`CustomResourceConfig.addLogRetentionLifetime()`
   * gives each custom resource handler a `logGroup` when it visits the handler), so the aspect places each resource
   * as it visits it: synthesis visits resources added along the way too.
   */
  public static applyTo(scope: IConstruct): void {
    Aspects.of(scope).add(new SingletonPlacementAspect(), { priority: AspectPriority.READONLY });
  }

  public visit(node: IConstruct): void {
    if ( ! CfnResource.isCfnResource(node)) {
      return;
    }
    const stack = Stack.of(node);
    const scopes = node.node.scopes;
    const singletonConstruct = scopes[scopes.indexOf(stack) + 1];
    if ( ! singletonConstruct) {
      return;
    }
    if ( ! this.placements.has(singletonConstruct)) {
      this.placements.set(singletonConstruct, SingletonPlacementAspect.placementOf(stack, singletonConstruct));
    }
    const placement = this.placements.get(singletonConstruct);
    const path = node.getMetadata(cxapi.PATH_METADATA_KEY);
    if (placement && typeof path === 'string' && path.startsWith(placement.fromPrefix)) {
      const below = path.substring(placement.fromPrefix.length);
      node.addMetadata(cxapi.PATH_METADATA_KEY, placement.toPrefix + (placement.singleton.resources[below] ?? below));
    }
  }

  /** Where a direct child of the stack goes, if it is a singleton this places. */
  private static placementOf(stack: Stack, construct: IConstruct) {
    const singleton = STACK_SINGLETONS.find(s => s.id.test(construct.node.id));
    if ( ! singleton || stack.node.children.filter(child => singleton.id.test(child.node.id)).length !== 1) {
      return undefined;
    }

    // Each consumer's resource is the default child of the construct that represents it (the CustomResource L2)
    const consumers = SingletonPlacementAspect.resourcesInStack(stack)
      .filter(resource => resource.cfnResourceType === singleton.consumerType)
      .map(resource => resource.node.scope)
      .filter((scope): scope is IConstruct => scope !== undefined);

    const anchor = SingletonPlacementAspect.commonAncestor(consumers);
    if ( ! anchor || anchor === stack) {
      return undefined;
    }
    return {
      fromPrefix: `${stack.node.path}/${construct.node.id}/`,
      toPrefix: `${anchor.node.path}/${singleton.label}/`,
      singleton,
    };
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
