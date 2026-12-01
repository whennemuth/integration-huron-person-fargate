import { TestEnvironment } from 'integration-core';
import { ServiceScaleInAlarm, ServiceScaleOutAlarm } from '../Alarm';

export type AlarmLookupParams = {
  clusterName?: string;
  serviceName?: string;
  region?: string;
};

export type TemporalParams = {
  countdownStepSeconds?: number;
  additionalDelaySeconds?: number;
  alarmPeriodSeconds?: number;
  /**
   * The most the delay may last, whatever the alarm period and buffer add up to: a caller with a deadline of its own
   * (the chunker subscriber Lambda, whose timeout would otherwise stop it mid-wait) passes its remaining time, less
   * a margin. Unset, the delay is the period plus the buffer, as for the manual Runner.
   */
  maxWaitSeconds?: number;
  /**
   * How long after the scale-out alarm enters ALARM a desired count may be set (default 10): autoscaling acts on it
   * within a fraction of a second (about 150 ms on 2026-12-01), adding to the count it read just before, so a count
   * set in that instant is overwritten. See waitForScaleOutToSettle().
   */
  scaleOutSettleSeconds?: number;
}
export type MetricsCatchupDelayParams = AlarmLookupParams & TemporalParams;

/**
 * MetricsCatchupDelay exists to handle a timing edge-case between queue seeding and autoscaling alarm
 * evaluation. During incident analysis, the lower threshold alarm could still be in ALARM from a prior
 * empty-queue state when a new run starts. Even after new messages are seeded, CloudWatch alarm state
 * does not update instantly because evaluation happens on the alarm metric period.
 *
 * This class waits for one alarm period plus optional buffer before proceeding. It first attempts to
 * resolve the scale-in alarm and read its actual configured period; if lookup is unavailable, it falls
 * back to ALARM_PERIOD_SECONDS and then a default of 60 seconds.
 *
 * During the delay, it logs a countdown every countdownStepSeconds. If alarm lookup is available, it
 * also checks alarm state during each interval and can end early once the alarm is no longer ALARM.
 * If the full delay elapses while state is still ALARM, it emits a warning so callers can decide
 * whether to proceed or bail out.
 *
 * The scale-in alarm isn't the only one that changes the desired count. The scale-out alarm, on the same queue metric
 * (1 or more messages) but evaluated at its own moment, makes autoscaling add a task a fraction of a second after it
 * enters ALARM, to the count autoscaling read just before. A desired count set in that instant is overwritten: on
 * 2026-12-01 preview's processor boost to 10 was replaced by 1 that way, 150 ms later. So once the scale-in alarm has
 * left ALARM, the delay also waits for the scale-out alarm to have been in ALARM for scaleOutSettleSeconds
 * (waitForScaleOutToSettle()), after which autoscaling only adds to the count set (and no further than the maximum).
 */
export class MetricsCatchupDelay {
  private scaleInAlarm?: ServiceScaleInAlarm;
  private scaleOutAlarm?: ServiceScaleOutAlarm;

  constructor(private readonly params?: MetricsCatchupDelayParams) {}

  private getScaleInAlarm = (): ServiceScaleInAlarm | undefined=> {
    if (!this.scaleInAlarm) {
      const { clusterName, serviceName, region } = this.params ?? {};
      if (clusterName && serviceName && region) {
        this.scaleInAlarm = new ServiceScaleInAlarm({ clusterName, serviceName, region });
      }
    }
    return this.scaleInAlarm;
  }

  private getScaleOutAlarm = (): ServiceScaleOutAlarm | undefined => {
    if (!this.scaleOutAlarm) {
      const { clusterName, serviceName, region } = this.params ?? {};
      if (clusterName && serviceName && region) {
        this.scaleOutAlarm = new ServiceScaleOutAlarm({ clusterName, serviceName, region });
      }
    }
    return this.scaleOutAlarm;
  }

  private async getAlarmPeriodSeconds(): Promise<number> {
    const scaleInAlarm = this.getScaleInAlarm();
    if (scaleInAlarm) {
      try {
        const period = await scaleInAlarm.getAlarmPeriodSeconds();
        console.log(`Alarm period obtained by lookup: ${period} seconds`);
        return period;
      }
      catch (error) {
        console.warn(`Failed to lookup alarm period for ${this.params?.clusterName}/${this.params?.serviceName} in ${this.params?.region}: ${error}`);
      }
    }
    const { alarmPeriodSeconds } = this.params ?? {};
    if( alarmPeriodSeconds ) {
      return alarmPeriodSeconds;
    }
    console.warn('No alarm period could be determined; using default of 60 seconds');
    return 60; // default alarm period if lookup fails and no alarmPeriodSeconds provided
  }

  private async getAlarmState(): Promise<string | undefined> {
    const scaleInAlarm = this.getScaleInAlarm();
    if (scaleInAlarm) {
      try {
        const state = await scaleInAlarm.getAlarmState();
        return state;
      }
      catch (error) {
        return undefined;
      }
    }
    return undefined;
  }

  /**
   * @param signal Optional abort signal - when aborted, the delay ends promptly and returns false.
   * @returns true if the alarm is no longer ALARM (safe to proceed with scaling), false if the
   * full delay elapsed while still in ALARM state, or the delay was aborted (caller should NOT
   * proceed with scaling).
   */
  public async startDelay(signal?: AbortSignal): Promise<boolean> {
    const alarmPeriodSeconds = await this.getAlarmPeriodSeconds();
    const {
      // CloudWatch alarm evaluation and SDK-visible alarm state are not always synchronized
      // immediately. In incident follow-up testing, alarm state queried via SDK remained ALARM
      // for roughly 2-3 minutes after queue depth increased and alarm history showed transition.
      // We intentionally use a conservative 5-minute default propagation buffer to avoid scaling
      // into a stale ALARM view that can immediately trigger an unwanted scale-in reaction.
      additionalDelaySeconds=300,
      countdownStepSeconds=5,
      maxWaitSeconds
    } = this.params ?? {};
    const fullDelaySeconds = alarmPeriodSeconds + additionalDelaySeconds;
    const totalDelaySeconds = maxWaitSeconds === undefined ? fullDelaySeconds : Math.max(0, Math.min(fullDelaySeconds, Math.floor(maxWaitSeconds)));

    console.log(
      `\n⏳ Starting metrics catch-up delay using fixed base delay (${alarmPeriodSeconds}s)` +
      `${additionalDelaySeconds > 0 ? ` + ${additionalDelaySeconds}s buffer` : ''}` +
      `${totalDelaySeconds < fullDelaySeconds ? `, limited to ${totalDelaySeconds}s` : ''}.`
    );

    let remaining = totalDelaySeconds;
    let alarmState: string | undefined;
    
    while (remaining > 0) {
      if (signal?.aborted) {
        console.warn(`⚠️ Metrics catch-up delay aborted after ${totalDelaySeconds - remaining} seconds, before alarm state reached OK.`);
        return false;
      }
      alarmState = await this.getAlarmState();
      if (alarmState !== 'OK') {
        console.log(`Alarm state: ${alarmState ? alarmState : 'undefined'} (needs to be OK). ${remaining} of ${totalDelaySeconds} seconds remain to try again, retrying in ${countdownStepSeconds} seconds...`);
      }
      else {
        console.log(`✓ Metrics catch-up delay completed after ${totalDelaySeconds - remaining} seconds (alarm state, ${alarmState}, is no longer ALARM).\n`);
        return this.waitForScaleOutToSettle(alarmPeriodSeconds, maxWaitSeconds === undefined ? undefined : remaining, signal);
      }
      const sleepSeconds = Math.min(countdownStepSeconds, remaining);
      await this.sleep(sleepSeconds * 1000, signal);
      remaining -= sleepSeconds;
    }

    if (signal?.aborted) {
      console.warn(`⚠️ Metrics catch-up delay aborted before alarm state reached OK.`);
      return false;
    }
    if (totalDelaySeconds === 0) {
      // No time to wait at all (a caller's limit used up): still look at the alarm once
      alarmState = await this.getAlarmState();
    }
    if( alarmState === 'ALARM') {
      console.warn(`⚠️ Metrics catch-up delay completed, but alarm state is still ALARM. Scaling may not go as expected.`);
      return false;
    }
    console.log(`✓ Metrics catch-up delay completed.\n`);
    return this.waitForScaleOutToSettle(alarmPeriodSeconds, maxWaitSeconds === undefined ? undefined : 0, signal);
  }

  /**
   * Wait until a desired count set now can't be overwritten by autoscaling's scale-out step: until the scale-out alarm
   * has been in ALARM for scaleOutSettleSeconds. While it is OK (or has no data yet), it enters ALARM at its next
   * evaluation if the queue has messages, so this waits for that, at most one alarm period plus the settle time; if it
   * never does, the queue is empty and no scale-out step is coming. Waits no longer than budgetSeconds when given (a
   * caller's deadline; 0: look once). Without the alarm (no cluster, service and region, or it can't be read), it
   * doesn't wait.
   * @returns false only when aborted; true otherwise (proceed with scaling)
   */
  private async waitForScaleOutToSettle(alarmPeriodSeconds: number, budgetSeconds: number | undefined, signal?: AbortSignal): Promise<boolean> {
    const alarm = this.getScaleOutAlarm();
    if (!alarm) {
      return true;
    }
    const { scaleOutSettleSeconds = 10, countdownStepSeconds = 5 } = this.params ?? {};
    const settleMs = scaleOutSettleSeconds * 1000;
    const limitMs = Math.max(0, budgetSeconds ?? (alarmPeriodSeconds + scaleOutSettleSeconds)) * 1000;
    const started = Date.now();
    let announced = false;
    while (true) {
      if (signal?.aborted) {
        console.warn('⚠️ Metrics catch-up delay aborted while waiting for the scale-out alarm to settle.');
        return false;
      }
      let state: string | undefined;
      let since: Date | undefined;
      try {
        ({ state, since } = await alarm.getAlarmStateAndSince());
      } catch (error) {
        console.warn(`Could not read the scale-out alarm, so not waiting for it: ${error}`);
        return true;
      }
      const leftMs = limitMs - (Date.now() - started);
      if (state === 'ALARM') {
        const ageMs = since ? Date.now() - since.getTime() : Number.POSITIVE_INFINITY;
        if (ageMs >= settleMs) {
          console.log(`✓ Scale-out alarm in ALARM for ${Math.round(ageMs / 1000)}s: autoscaling has acted on it, so a desired count set now stays.\n`);
          return true;
        }
        if (leftMs <= 0) {
          console.warn(`⚠️ Scale-out alarm entered ALARM ${Math.round(ageMs / 1000)}s ago and no time is left to wait: autoscaling may overwrite a desired count set now.`);
          return true;
        }
        const waitMs = Math.min(settleMs - ageMs, leftMs);
        console.log(`Scale-out alarm entered ALARM ${(ageMs / 1000).toFixed(1)}s ago: waiting ${(waitMs / 1000).toFixed(1)}s for autoscaling to act on it first...`);
        await this.sleep(waitMs, signal);
        continue;
      }
      if (leftMs <= 0) {
        if (budgetSeconds === undefined) {
          console.log(`Scale-out alarm still ${state ?? 'unknown'} after waiting: no scale-out step is coming, so proceeding.\n`);
        } else {
          console.warn(`⚠️ Scale-out alarm is ${state ?? 'unknown'} and no time is left to wait for it: autoscaling may overwrite a desired count set now if it enters ALARM.`);
        }
        return true;
      }
      if (!announced) {
        console.log(`Scale-out alarm is ${state ?? 'unknown'}: waiting (up to ${Math.round(leftMs / 1000)}s) for it to enter ALARM and autoscaling to act on it, before scaling...`);
        announced = true;
      }
      await this.sleep(Math.min(countdownStepSeconds * 1000, leftMs), signal);
    }
  }

  private sleep(ms: number, signal?: AbortSignal): Promise<void> {
    return new Promise((resolve) => {
      if (signal?.aborted) {
        return resolve();
      }
      const onAbort = () => {
        clearTimeout(timeoutId);
        resolve();
      };
      const timeoutId = setTimeout(() => {
        signal?.removeEventListener('abort', onAbort);
        resolve();
      }, ms);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }
}

async function main(): Promise<void> {
  const {
    COUNTDOWN_STEP_SECONDS: countdownStepSeconds,
    ADDITIONAL_DELAY_SECONDS: additionalDelaySeconds,
    ALARM_PERIOD_SECONDS: alarmPeriodSeconds,
    REGION: region,
    ECS_CLUSTER_NAME: clusterName,
    ECS_SERVICE_NAME: serviceName
  } = process.env;

  const delay = new MetricsCatchupDelay({
    countdownStepSeconds: countdownStepSeconds ? parseInt(countdownStepSeconds, 10) : undefined,
    additionalDelaySeconds: additionalDelaySeconds ? parseInt(additionalDelaySeconds, 10) : undefined,
    alarmPeriodSeconds: alarmPeriodSeconds ? parseInt(alarmPeriodSeconds, 10) : undefined,
    region,
    clusterName,
    serviceName
  });

  await delay.startDelay();
}

if (require.main === module) {
  const testEnvironment = TestEnvironment('METRICS_CATCHUP_DELAY');

  [
    'COUNTDOWN_STEP_SECONDS',
    'ADDITIONAL_DELAY_SECONDS',
    'ALARM_PERIOD_SECONDS',
    'REGION',
    'ECS_CLUSTER_NAME',
    'ECS_SERVICE_NAME'
  ].forEach(testEnvironment.getVarOrEmptyString);

  main().catch((error: unknown) => {
    const message = error instanceof Error ? error.message : String(error);
    console.error(`MetricsCatchupDelay failed: ${message}`);
    process.exitCode = 1;
  });
}
