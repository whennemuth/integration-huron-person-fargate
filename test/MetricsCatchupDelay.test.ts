/**
 * Tests for MetricsCatchupDelay abort handling
 */

import { ServiceScaleInAlarm, ServiceScaleOutAlarm } from '../src/Alarm';
import { MetricsCatchupDelay } from '../src/runner/MetricsCatchupDelay';

jest.mock('../src/Alarm', () => ({ ServiceScaleInAlarm: jest.fn(), ServiceScaleOutAlarm: jest.fn() }));

describe('MetricsCatchupDelay.startDelay abort', () => {
  beforeEach(() => {
    jest.useFakeTimers();
    jest.spyOn(console, 'log').mockImplementation(() => {});
    jest.spyOn(console, 'warn').mockImplementation(() => {});
  });

  afterEach(() => {
    jest.clearAllTimers();
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  // No cluster/service/region, so alarm state is always undefined (never OK) and the full delay would run.
  const makeDelay = () => new MetricsCatchupDelay({ alarmPeriodSeconds: 60, additionalDelaySeconds: 300, countdownStepSeconds: 5 });

  it('returns false promptly when aborted mid-sleep, without waiting out the full delay', async () => {
    const controller = new AbortController();
    const result = makeDelay().startDelay(controller.signal);

    await jest.advanceTimersByTimeAsync(12_000);
    controller.abort();

    await expect(result).resolves.toBe(false);
    expect(jest.getTimerCount()).toBe(0);
  });

  it("ends within maxWaitSeconds, whatever the period and buffer add up to (a Lambda's remaining time)", async () => {
    const bounded = new MetricsCatchupDelay({ alarmPeriodSeconds: 60, additionalDelaySeconds: 300, countdownStepSeconds: 5, maxWaitSeconds: 10 });
    let settled = false;
    const result = bounded.startDelay().then(value => { settled = true; return value; });
    await jest.advanceTimersByTimeAsync(9_000);
    expect(settled).toBe(false);
    await jest.advanceTimersByTimeAsync(1_000);
    await expect(result).resolves.toBe(true);
    expect(console.log).toHaveBeenCalledWith(expect.stringContaining('limited to 10s'));
  });

  it('waits not at all when the limit is used up, and never a negative time', async () => {
    const none = new MetricsCatchupDelay({ alarmPeriodSeconds: 60, additionalDelaySeconds: 300, maxWaitSeconds: -5 });
    await expect(none.startDelay()).resolves.toBe(true);
    expect(jest.getTimerCount()).toBe(0);
  });

  it('returns false immediately when the signal is already aborted', async () => {
    const controller = new AbortController();
    controller.abort();

    await expect(makeDelay().startDelay(controller.signal)).resolves.toBe(false);
  });
});

describe('MetricsCatchupDelay: waiting for the scale-out alarm to settle', () => {
  const service = { clusterName: 'cluster', serviceName: 'Processor', region: 'us-east-2', alarmPeriodSeconds: 60, countdownStepSeconds: 5 };
  /** The scale-out alarm's state over time: before flipAtMs it is OK; from then on ALARM, since flipAtMs (ms after the start) */
  let flipAtMs: number | undefined;
  let start: number;
  let scaleOutRead: jest.Mock;

  beforeEach(() => {
    jest.useFakeTimers();
    start = Date.now();
    jest.spyOn(console, 'log').mockImplementation(() => {});
    jest.spyOn(console, 'warn').mockImplementation(() => {});
    (ServiceScaleInAlarm as unknown as jest.Mock).mockImplementation(() => ({
      getAlarmPeriodSeconds: jest.fn().mockResolvedValue(60),
      getAlarmState: jest.fn().mockResolvedValue('OK')
    }));
    scaleOutRead = jest.fn(async () => {
      const elapsed = Date.now() - start;
      return flipAtMs !== undefined && elapsed >= flipAtMs
        ? { state: 'ALARM', since: new Date(start + flipAtMs) }
        : { state: 'OK', since: new Date(start - 600_000) };
    });
    (ServiceScaleOutAlarm as unknown as jest.Mock).mockImplementation(() => ({ getAlarmStateAndSince: scaleOutRead }));
  });

  afterEach(() => {
    jest.clearAllTimers();
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  /** Resolve the delay, recording when (ms after the start) it settled */
  const timed = (delay: MetricsCatchupDelay, signal?: AbortSignal) => {
    const outcome: { value?: boolean; atMs?: number } = {};
    const promise = delay.startDelay(signal).then(value => { outcome.value = value; outcome.atMs = Date.now() - start; });
    return { outcome, promise };
  };

  it('proceeds at once when the scale-out alarm has been in ALARM longer than the settle time', async () => {
    flipAtMs = -30_000;
    const { outcome, promise } = timed(new MetricsCatchupDelay(service));
    await jest.advanceTimersByTimeAsync(0);
    await promise;
    expect(outcome).toEqual({ value: true, atMs: 0 });
  });

  it('waits out the rest of the settle time when the scale-out alarm entered ALARM just now (2026-12-01: 150 ms)', async () => {
    flipAtMs = -2_000;
    const { outcome, promise } = timed(new MetricsCatchupDelay(service));
    await jest.advanceTimersByTimeAsync(7_900);
    expect(outcome.value).toBeUndefined();
    await jest.advanceTimersByTimeAsync(200);
    await promise;
    expect(outcome.value).toBe(true);
    expect(outcome.atMs).toBeGreaterThanOrEqual(8_000);
  });

  it('waits for an OK scale-out alarm to enter ALARM, then for autoscaling to act, before the count is set', async () => {
    flipAtMs = 36_000; // as on 2026-12-01: the scale-out alarm entered ALARM 36 s after the scale-in alarm left it
    const { outcome, promise } = timed(new MetricsCatchupDelay(service));
    await jest.advanceTimersByTimeAsync(45_000);
    expect(outcome.value).toBeUndefined();
    await jest.advanceTimersByTimeAsync(5_000);
    await promise;
    expect(outcome.value).toBe(true);
    expect(outcome.atMs).toBeGreaterThanOrEqual(46_000);
    expect(outcome.atMs).toBeLessThanOrEqual(50_000);
  });

  it('proceeds after one alarm period plus the settle time when the scale-out alarm never enters ALARM (an empty queue)', async () => {
    flipAtMs = undefined;
    const { outcome, promise } = timed(new MetricsCatchupDelay(service));
    await jest.advanceTimersByTimeAsync(69_000);
    expect(outcome.value).toBeUndefined();
    await jest.advanceTimersByTimeAsync(1_000);
    await promise;
    expect(outcome).toEqual({ value: true, atMs: 70_000 });
  });

  it("waits no longer than maxWaitSeconds (a Lambda's remaining time), warning that the count may be overwritten", async () => {
    flipAtMs = undefined;
    const { outcome, promise } = timed(new MetricsCatchupDelay({ ...service, maxWaitSeconds: 10 }));
    await jest.advanceTimersByTimeAsync(10_000);
    await promise;
    expect(outcome).toEqual({ value: true, atMs: 10_000 });
    expect(console.warn).toHaveBeenCalledWith(expect.stringContaining('no time is left to wait'));
  });

  it('does not wait when the scale-out alarm cannot be read', async () => {
    scaleOutRead.mockRejectedValue(new Error('AccessDenied'));
    const { outcome, promise } = timed(new MetricsCatchupDelay(service));
    await jest.advanceTimersByTimeAsync(0);
    await promise;
    expect(outcome).toEqual({ value: true, atMs: 0 });
  });

  it('returns false when aborted while waiting for the scale-out alarm', async () => {
    flipAtMs = undefined;
    const controller = new AbortController();
    const { outcome, promise } = timed(new MetricsCatchupDelay(service), controller.signal);
    await jest.advanceTimersByTimeAsync(12_000);
    controller.abort();
    await jest.advanceTimersByTimeAsync(0);
    await promise;
    expect(outcome.value).toBe(false);
  });
});
