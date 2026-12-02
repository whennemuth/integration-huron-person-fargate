/**
 * Tests for a run's current terms (src/chunking/RunCurrentTerms.ts): fetched once per run by the chunker task that wins
 * the claim, with retries, waited for by every other task, and read by the processors.
 */
import {
  CURRENT_TERMS_FALLBACK_MAX_AGE_MS, CURRENT_TERMS_FETCH_BUDGET_MS, CURRENT_TERMS_MIN_RETRY_PAUSE_MS, ensureRunCurrentTerms, MAX_RECORDED_TERMS_FAILURES,
  MAX_TERMS_FAILURE_ERROR_CHARS, readRunTermsDataSource, RunCurrentTermsStore, runTermsDataSource
} from '../src/chunking/RunCurrentTerms';
import { PriorRunCurrentTerms, RunCurrentTerms } from '../src/chunking/metadata/IMetadataStorage';

const terms = [{ term: '2268', termDescription: 'Fall 2026', academicCareer: 'UGRD', currentInd: 'Y' }];

/** An in-memory run: its terms, claim and terminal error */
const store = (state: { currentTerms?: RunCurrentTerms; claimWon?: boolean[]; terminalError?: boolean[] } = {}) => {
  const claims = [...(state.claimWon ?? [true])];
  const terminal = [...(state.terminalError ?? [false])];
  let currentTerms = state.currentTerms;
  const s = {
    readCurrentTerms: jest.fn(async () => currentTerms),
    writeCurrentTerms: jest.fn(async (value: RunCurrentTerms) => { currentTerms = value; }),
    claimCurrentTermsFetch: jest.fn(async (_claimedBy?: string) => claims.length > 1 ? claims.shift()! : claims[0]),
    isTerminalErrorEncountered: jest.fn(async () => terminal.length > 1 ? terminal.shift()! : terminal[0]),
    /** No earlier run has usable terms, unless a test says otherwise */
    readPriorCurrentTerms: jest.fn(async (_maxAgeMs: number): Promise<PriorRunCurrentTerms | undefined> => undefined),
    /** Another task writes the terms */
    arrive: (value: RunCurrentTerms) => { currentTerms = value; }
  };
  return s as jest.Mocked<RunCurrentTermsStore> & typeof s;
};

describe('ensureRunCurrentTerms', () => {
  let sleep: jest.Mock;

  beforeEach(() => {
    sleep = jest.fn(async () => undefined);
    jest.spyOn(console, 'log').mockImplementation(() => undefined);
    jest.spyOn(console, 'error').mockImplementation(() => undefined);
  });

  afterEach(() => jest.restoreAllMocks());

  it('returns terms already written for the run, without claiming or fetching', async () => {
    const existing = { terms, fetchedAt: '2026-11-30T06:00:30.000Z', attempts: 1, fetchedBy: 'msg-1' };
    const s = store({ currentTerms: existing });
    const fetchTerms = jest.fn();

    expect(await ensureRunCurrentTerms({ store: s, fetchTerms, sleep })).toBe(existing);
    expect(s.claimCurrentTermsFetch).not.toHaveBeenCalled();
    expect(fetchTerms).not.toHaveBeenCalled();
  });

  it('fetches and writes them when this task wins the claim', async () => {
    const s = store();
    const fetchTerms = jest.fn().mockResolvedValue(terms);

    const result = await ensureRunCurrentTerms({ store: s, fetchTerms, claimedBy: 'msg-2', sleep });

    expect(s.claimCurrentTermsFetch).toHaveBeenCalledWith('msg-2');
    expect(fetchTerms).toHaveBeenCalledTimes(1);
    expect(result).toMatchObject({ terms, attempts: 1, fetchedBy: 'msg-2' });
    expect(s.writeCurrentTerms).toHaveBeenCalledWith(result);
  });

  /** A clock that sleeping and each fetch advance, the fetch taking fetchMs */
  const clocked = (fetchMs: number, outcome: () => Promise<unknown>) => {
    let clock = 0;
    sleep.mockImplementation(async (ms: number) => { clock += ms; });
    const fetchTerms = jest.fn(async () => { clock += fetchMs; return outcome(); });
    return { fetchTerms, now: () => clock };
  };

  /** The staging terms endpoint's response on 2026-12-02: the gateway's error document, with HTTP 200 */
  const gatewayError = { status_code: 'error', reason: 'REST API service endpoint returned error result: status code = 502' };

  it('retries a failed fetch, and records how many attempts it took', async () => {
    const s = store();
    const fetchTerms = jest.fn()
      .mockRejectedValueOnce(new Error('timeout of 300000ms exceeded'))
      .mockResolvedValueOnce({ not: 'a list' })
      .mockResolvedValueOnce(terms);

    const result = await ensureRunCurrentTerms({ store: s, fetchTerms, sleep });

    expect(result.attempts).toBe(3);
    expect(sleep).toHaveBeenCalledTimes(2);
  });

  it('never stores a response that is not a usable list of terms, retrying it like a timeout', async () => {
    const s = store();
    const fetchTerms = jest.fn()
      .mockResolvedValueOnce([gatewayError])
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([{ ...terms[0], currentInd: 'N' }])
      .mockResolvedValueOnce(terms);

    const result = await ensureRunCurrentTerms({ store: s, fetchTerms, sleep });

    expect(result).toMatchObject({ terms, attempts: 4 });
    expect(s.writeCurrentTerms).toHaveBeenCalledTimes(1);
    expect(s.writeCurrentTerms).toHaveBeenCalledWith(result);
  });

  it('records the attempts that failed with the terms, for the dashboard', async () => {
    const s = store();
    const { fetchTerms, now } = clocked(18_000, async () => {
      if (fetchTerms.mock.calls.length === 1) throw new Error('Failed to fetch data: AxiosError: Request failed with status code 503');
      if (fetchTerms.mock.calls.length === 2) return gatewayError;
      return terms;
    });

    const result = await ensureRunCurrentTerms({ store: s, fetchTerms, sleep, now });

    expect(result.attempts).toBe(3);
    expect(result.failedAttempts).toEqual([
      { attempt: 1, at: new Date(18_000).toISOString(), error: 'Failed to fetch data: AxiosError: Request failed with status code 503' },
      { attempt: 2, at: new Date(78_000).toISOString(), error: expect.stringContaining('gateway error document') }
    ]);
    expect(s.writeCurrentTerms).toHaveBeenCalledWith(result);
  });

  it('records no failed attempts when the first one succeeds', async () => {
    const result = await ensureRunCurrentTerms({ store: store(), fetchTerms: jest.fn().mockResolvedValue(terms), sleep });
    expect(result).not.toHaveProperty('failedAttempts');
  });

  it(`keeps the latest ${MAX_RECORDED_TERMS_FAILURES} failed attempts, each error cut short`, async () => {
    const s = store();
    const long = 'x'.repeat(MAX_TERMS_FAILURE_ERROR_CHARS * 2);
    const { fetchTerms, now } = clocked(1_000, async () => {
      if (fetchTerms.mock.calls.length <= 25) throw new Error(long);
      return terms;
    });

    const result = await ensureRunCurrentTerms({ store: s, fetchTerms, sleep, now, attemptSpacingMs: [1_000], minRetryPauseMs: 1_000 });

    expect(result.attempts).toBe(26);
    expect(result.failedAttempts).toHaveLength(MAX_RECORDED_TERMS_FAILURES);
    expect(result.failedAttempts![0].attempt).toBe(6);
    expect(result.failedAttempts![0].error).toHaveLength(MAX_TERMS_FAILURE_ERROR_CHARS);
  });

  it('spaces fast failures a minute, two, then five minutes apart, and gives up after the hour', async () => {
    const s = store();
    const { fetchTerms, now } = clocked(18_000, async () => gatewayError);

    await expect(ensureRunCurrentTerms({ store: s, fetchTerms, sleep, now }))
      .rejects.toThrow(/^Could not fetch the run's current terms in 58 minutes and 14 attempt\(s\) \(last: .*gateway error document/);
    const pauses = sleep.mock.calls.map(([ms]) => ms);
    expect(pauses.slice(0, 4)).toEqual([42_000, 102_000, 282_000, 282_000]);
    expect(fetchTerms).toHaveBeenCalledTimes(14);
    expect(s.writeCurrentTerms).not.toHaveBeenCalled();
  });

  it('pauses only the minimum after attempts that time out, which also last about an hour', async () => {
    const s = store();
    const { fetchTerms, now } = clocked(300_000, async () => { throw new Error('timeout of 300000ms exceeded'); });

    await expect(ensureRunCurrentTerms({ store: s, fetchTerms, sleep, now }))
      .rejects.toThrow("Could not fetch the run's current terms in 60 minutes and 11 attempt(s) (last: timeout of 300000ms exceeded)");
    expect(new Set(sleep.mock.calls.map(([ms]) => ms))).toEqual(new Set([CURRENT_TERMS_MIN_RETRY_PAUSE_MS]));
  });

  describe("when every attempt fails: an earlier run's terms", () => {
    const yesterday = '2026-12-02T10:00:24.072Z';
    const priorTerms = { terms, fetchedAt: '2026-12-02T10:04:46.381Z', attempts: 1, fetchedBy: 'msg-0' };

    beforeEach(() => jest.spyOn(console, 'warn').mockImplementation(() => undefined));

    it("takes the most recent earlier run's usable terms, keeping when they were fetched, with the failed attempts", async () => {
      const s = store();
      s.readPriorCurrentTerms.mockResolvedValue({ syncRunId: yesterday, currentTerms: priorTerms });
      const { fetchTerms, now } = clocked(18_000, async () => gatewayError);

      const result = await ensureRunCurrentTerms({ store: s, fetchTerms, sleep, now, claimedBy: 'msg-9' });

      expect(s.readPriorCurrentTerms).toHaveBeenCalledWith(CURRENT_TERMS_FALLBACK_MAX_AGE_MS);
      expect(result).toEqual({
        terms, fetchedAt: priorTerms.fetchedAt, attempts: 14, fetchedBy: 'msg-9',
        failedAttempts: expect.arrayContaining([expect.objectContaining({ attempt: 14, error: expect.stringContaining('gateway error document') })]),
        fromPriorRun: { syncRunId: yesterday, takenAt: new Date(now()).toISOString() }
      });
      expect(result.failedAttempts).toHaveLength(14);
      expect(s.writeCurrentTerms).toHaveBeenCalledWith(result);
      expect(console.warn).toHaveBeenCalledWith(expect.stringContaining(`Using the current terms of run ${yesterday} instead`));
    });

    it('names the run that fetched them from the endpoint, when the earlier run had itself taken them', async () => {
      const s = store();
      const copied = { ...priorTerms, fromPriorRun: { syncRunId: '2026-12-01T10:00:00.000Z', takenAt: '2026-12-02T11:05:00.000Z' } };
      s.readPriorCurrentTerms.mockResolvedValue({ syncRunId: yesterday, currentTerms: copied });
      const { fetchTerms, now } = clocked(300_000, async () => { throw new Error('timeout of 300000ms exceeded'); });

      const result = await ensureRunCurrentTerms({ store: s, fetchTerms, sleep, now });

      expect(result.fromPriorRun?.syncRunId).toBe('2026-12-01T10:00:00.000Z');
      expect(result.fetchedAt).toBe(priorTerms.fetchedAt);
    });

    it('fails the run when no earlier run has usable terms within the age limit, or they cannot be looked up', async () => {

      const failing = () => clocked(18_000, async () => gatewayError);

      const none = store();
      await expect(ensureRunCurrentTerms({ store: none, sleep, ...failing() }))
        .rejects.toThrow(/Could not fetch the run's current terms in .*, and no earlier run has usable terms fetched within the last 7 days$/);

      const unreadable = store();
      unreadable.readPriorCurrentTerms.mockRejectedValue(new Error('no run-list-index'));
      await expect(ensureRunCurrentTerms({ store: unreadable, sleep, ...failing() })).rejects.toThrow('no earlier run has usable terms');
      expect(none.writeCurrentTerms).not.toHaveBeenCalled();
      expect(unreadable.writeCurrentTerms).not.toHaveBeenCalled();
    });

    it('never looks for them when an attempt succeeds', async () => {
      const s = store();
      await ensureRunCurrentTerms({ store: s, fetchTerms: jest.fn().mockResolvedValue(terms), sleep });
      expect(s.readPriorCurrentTerms).not.toHaveBeenCalled();
    });
  });

  it('starts no attempt after the budget', async () => {
    const s = store();
    const { fetchTerms, now } = clocked(1_000, async () => { throw new Error('503'); });

    await expect(ensureRunCurrentTerms({ store: s, fetchTerms, sleep, now, budgetMs: CURRENT_TERMS_FETCH_BUDGET_MS }))
      .rejects.toThrow('Could not fetch');
    const starts = sleep.mock.calls.reduce((acc: number[], [ms], i) => [...acc, acc[i] + 1_000 + ms], [0]);
    expect(Math.max(...starts)).toBeLessThanOrEqual(CURRENT_TERMS_FETCH_BUDGET_MS);
  });

  it('waits for the terms while another task holds the claim, never fetching them itself', async () => {
    const s = store({ claimWon: [false] });
    const written = { terms, fetchedAt: '2026-11-30T06:02:00.000Z', attempts: 2, fetchedBy: 'msg-1' };
    sleep.mockImplementation(async () => { if (sleep.mock.calls.length === 3) s.arrive(written); });
    const fetchTerms = jest.fn();

    expect(await ensureRunCurrentTerms({ store: s, fetchTerms, sleep, pollMs: 15_000 })).toBe(written);
    expect(fetchTerms).not.toHaveBeenCalled();
    expect(sleep).toHaveBeenCalledWith(15_000);
  });

  it('takes the fetch over when the claim comes free (its winner died, so the claim went stale)', async () => {
    const s = store({ claimWon: [false, false, true] });
    const fetchTerms = jest.fn().mockResolvedValue(terms);

    expect((await ensureRunCurrentTerms({ store: s, fetchTerms, sleep })).terms).toEqual(terms);
    expect(fetchTerms).toHaveBeenCalledTimes(1);
  });

  it('stops waiting when the run is marked failed', async () => {
    const s = store({ claimWon: [false], terminalError: [false, true] });

    await expect(ensureRunCurrentTerms({ store: s, fetchTerms: jest.fn(), sleep }))
      .rejects.toThrow('The run was marked failed while waiting for its current terms');
  });

  it('stops waiting after maxWaitMs', async () => {
    const s = store({ claimWon: [false] });
    let clock = 0;
    sleep.mockImplementation(async (ms: number) => { clock += ms; });

    await expect(ensureRunCurrentTerms({ store: s, fetchTerms: jest.fn(), sleep, pollMs: 60_000, maxWaitMs: 5 * 60_000, now: () => clock }))
      .rejects.toThrow("Waited 6 minutes for the run's current terms");
  });
});

describe("a processor's terms source", () => {
  const currentTerms = { terms, fetchedAt: '2026-11-30T06:00:30.000Z', attempts: 1 };
  const params = { bucketName: 'chunks', chunkDirectory: 'chunks/person-full/2026-11-30T06:00:23.881Z', region: 'us-east-2' };

  beforeEach(() => {
    jest.spyOn(console, 'log').mockImplementation(() => undefined);
    jest.spyOn(console, 'warn').mockImplementation(() => undefined);
  });

  afterEach(() => jest.restoreAllMocks());

  it("returns the run's terms as a DataSource", async () => {
    const source = runTermsDataSource(currentTerms);
    expect(await source.fetchRaw()).toBe(terms);
    expect(source.name).toBe("The run's current terms");
  });

  it("reads the run's terms for the mapper", async () => {
    const readCurrentTerms = jest.fn().mockResolvedValue(currentTerms);
    const source = await readRunTermsDataSource({ readCurrentTerms }, params);
    expect(readCurrentTerms).toHaveBeenCalledWith(params);
    expect(await source!.fetchRaw()).toBe(terms);
  });

  it('leaves the mapper to fetch them when the recorded terms are unusable (a gateway error document stored as a term)', async () => {
    const recorded = { terms: [{ status_code: 'error', reason: 'status code = 502' }], fetchedAt: '2026-12-02T10:04:46.381Z', attempts: 1 };
    expect(await readRunTermsDataSource({ readCurrentTerms: jest.fn().mockResolvedValue(recorded) }, params)).toBeUndefined();
    expect(console.warn).toHaveBeenCalledWith(expect.stringContaining('unusable'), expect.any(String), expect.stringContaining('status code = 502'));
  });

  it('leaves the mapper to fetch them for a run without them, or when they cannot be read', async () => {
    expect(await readRunTermsDataSource({ readCurrentTerms: jest.fn().mockResolvedValue(undefined) }, params)).toBeUndefined();
    expect(await readRunTermsDataSource({ readCurrentTerms: jest.fn().mockRejectedValue(new Error('throttled')) }, params)).toBeUndefined();
  });
});
