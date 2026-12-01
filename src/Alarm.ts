import {
  ApplicationAutoScalingClient,
  DescribeScalingPoliciesCommand,
  ScalingPolicy
} from '@aws-sdk/client-application-auto-scaling';
import {
  CloudWatchClient,
  DescribeAlarmsCommand,
  MetricAlarm,
  StateValue
} from '@aws-sdk/client-cloudwatch';
import { TestEnvironment } from 'integration-core';

export type ServiceScaleInAlarmParams = {
  clusterName: string;
  serviceName: string;
  region: string;
};

export type ServiceScalingAlarmParams = ServiceScaleInAlarmParams;

/** Which of a service's two step-scaling alarms: the one that removes tasks, or the one that adds them */
export type ScalingDirection = 'in' | 'out';

/**
 * Locates and reads one of the specified ECS service's step-scaling CloudWatch alarms: the alarm of its scaling policy
 * with a negative step adjustment (scale-in) or a positive one (scale-out). The pipeline's services each have one of
 * each, on the same queue metric (scale-in at 0 visible messages, scale-out at 1 or more).
 */
export abstract class ServiceScalingAlarm {
  private readonly cloudWatch: CloudWatchClient;
  private readonly appAutoScaling: ApplicationAutoScalingClient;
  private resolvedAlarmName?: string;

  constructor(private readonly params: ServiceScalingAlarmParams, private readonly direction: ScalingDirection) {
    const { region } = params;
    this.cloudWatch = new CloudWatchClient({ region });
    this.appAutoScaling = new ApplicationAutoScalingClient({ region });
  }

  public async getAlarmName(): Promise<string> {
    if (this.resolvedAlarmName) {
      return this.resolvedAlarmName;
    }

    const { clusterName, serviceName } = this.params;
    const resourceId = `service/${clusterName}/${serviceName}`;

    const response = await this.appAutoScaling.send(
      new DescribeScalingPoliciesCommand({
        ServiceNamespace: 'ecs',
        ResourceId: resourceId,
        ScalableDimension: 'ecs:service:DesiredCount'
      })
    );

    const { direction } = this;
    const policy = (response.ScalingPolicies || []).find(
      (candidate: ScalingPolicy) =>
        (candidate.StepScalingPolicyConfiguration?.StepAdjustments || []).some(
          (adjustment) => direction === 'in' ? (adjustment.ScalingAdjustment || 0) < 0 : (adjustment.ScalingAdjustment || 0) > 0
        )
    );

    const alarmName = policy?.Alarms?.[0]?.AlarmName;
    if (!alarmName) {
      throw new Error(
        `Unable to discover scale-${direction} alarm for ${resourceId}. ` +
        `No step scaling policy with a ${direction === 'in' ? 'negative' : 'positive'} scaling adjustment alarm was found.`
      );
    }

    this.resolvedAlarmName = alarmName;
    return alarmName;
  }

  public async getAlarmState(): Promise<StateValue | undefined> {
    const alarm = await this.getMetricAlarmOrThrow();
    return alarm.StateValue;
  }

  /** The alarm's state and when it last changed (StateUpdatedTimestamp), read together */
  public async getAlarmStateAndSince(): Promise<{ state?: StateValue; since?: Date }> {
    const alarm = await this.getMetricAlarmOrThrow();
    return { state: alarm.StateValue, since: alarm.StateUpdatedTimestamp };
  }

  public async getAlarmPeriodSeconds(): Promise<number> {
    const alarm = await this.getMetricAlarmOrThrow();

    if (alarm.Period && alarm.Period > 0) {
      return alarm.Period;
    }

    const metricPeriods = (alarm.Metrics || [])
      .map((metricQuery) => metricQuery.MetricStat?.Period)
      .filter((period): period is number => typeof period === 'number' && period > 0);

    if (metricPeriods.length > 0) {
      return Math.max(...metricPeriods);
    }

    const alarmName = await this.getAlarmName();
    throw new Error(
      `Unable to determine period for alarm ${alarmName}. ` +
      'Alarm has no Period and no Metrics[*].MetricStat.Period values.'
    );
  }

  private async getMetricAlarmOrThrow(): Promise<MetricAlarm> {
    const alarmName = await this.getAlarmName();
    const response = await this.cloudWatch.send(
      new DescribeAlarmsCommand({ AlarmNames: [alarmName] })
    );

    const alarm = response.MetricAlarms?.[0];
    if (!alarm) {
      throw new Error(`Alarm not found: ${alarmName}`);
    }

    return alarm;
  }
}

/**
 * The service's scale-in alarm: in ALARM while its queue is empty, when autoscaling removes tasks. Setting a desired
 * count while it is (or is about to be) in ALARM gets the count taken straight back down (MetricsCatchupDelay).
 */
export class ServiceScaleInAlarm extends ServiceScalingAlarm {
  constructor(params: ServiceScaleInAlarmParams) {
    super(params, 'in');
  }
}

/**
 * The service's scale-out alarm: in ALARM while its queue has messages, when autoscaling adds a task. Autoscaling acts
 * on it a fraction of a second after it enters ALARM, adding to the desired count it read just before, so a desired
 * count set in that instant is overwritten (MetricsCatchupDelay waits it out).
 */
export class ServiceScaleOutAlarm extends ServiceScalingAlarm {
  constructor(params: ServiceScalingAlarmParams) {
    super(params, 'out');
  }
}

async function main(): Promise<void> {
  const {
    TASK: task,
    DIRECTION: direction = 'in',
    ECS_CLUSTER_NAME: clusterName,
    ECS_SERVICE_NAME: serviceName,
    REGION: region
  } = process.env;

  if (!task) {
    throw new Error('TASK environment variable is required. Valid values: get-name, get-state, get-period (DIRECTION: in, the default, or out)');
  }
  if (!clusterName) {
    throw new Error('ECS_CLUSTER_NAME environment variable is required.');
  }
  if (!serviceName) {
    throw new Error('ECS_SERVICE_NAME environment variable is required.');
  }
  if (!region) {
    throw new Error('REGION environment variable is required.');
  }

  if (direction !== 'in' && direction !== 'out') {
    throw new Error(`Unknown DIRECTION value: ${direction}. Valid values: in, out`);
  }
  const alarmParams = { clusterName, serviceName, region };
  const alarm = direction === 'in' ? new ServiceScaleInAlarm(alarmParams) : new ServiceScaleOutAlarm(alarmParams);
  const label = `Scale-${direction} alarm`;

  switch (task as 'get-name' | 'get-state' | 'get-period') {
    case 'get-name': {
      const alarmName = await alarm.getAlarmName();
      console.log(`${label} name: ${alarmName}`);
      break;
    }
    case 'get-state': {
      const { state, since } = await alarm.getAlarmStateAndSince();
      console.log(`${label} state: ${state || 'UNKNOWN'}${since ? ` since ${since.toISOString()}` : ''}`);
      break;
    }
    case 'get-period': {
      const period = await alarm.getAlarmPeriodSeconds();
      console.log(`${label} period: ${period} seconds`);
      break;
    }
    default:
      throw new Error(`Unknown TASK value: ${task}. Valid values: get-name, get-state, get-period`);
  }
}

if (require.main === module) {
  const testEnvironment = TestEnvironment('ALARM');

  [
    'TASK',
    'ECS_CLUSTER_NAME',
    'ECS_SERVICE_NAME',
    'REGION'
  ].forEach(testEnvironment.getVar);
  // Optional: in (the default) or out
  testEnvironment.getVarOrEmptyString('DIRECTION');

  main().catch((error: unknown) => {
    const message = error instanceof Error ? error.message : String(error);
    console.error(`Alarm harness failed: ${message}`);
    process.exitCode = 1;
  });
}
