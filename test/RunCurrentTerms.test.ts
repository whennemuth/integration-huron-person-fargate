/**
 * Tests for a run's current terms (src/chunking/RunCurrentTerms.ts): fetched once per run by the chunker task that wins
 * the claim, with retries, waited for by every other task, and read by the processors.
 */
import {
  CURRENT_TERMS_FETCH_ATTEMPTS, ensureRunCurrentTerms, readRunTermsDataSource, RunCurrentTermsStore, runTermsDataSource
} from '../src/chunking/RunCurrentTerms';
import { RunCurrentTerms } from '../src/chunking/metadata/IMetadataStorage';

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

  it('retries a failed fetch, pausing between attempts, and records how many it took', async () => {
    const s = store();
    const fetchTerms = jest.fn()
      .mockRejectedValueOnce(new Error('timeout of 300000ms exceeded'))
      .mockResolvedValueOnce({ not: 'a list' })
      .mockResolvedValueOnce(terms);

    const result = await ensureRunCurrentTerms({ store: s, fetchTerms, sleep, retryPauseMs: 30_000 });

    expect(result.attempts).toBe(3);
    expect(sleep).toHaveBeenCalledTimes(2);
    expect(sleep).toHaveBeenCalledWith(30_000);
  });

  it(`gives up after ${CURRENT_TERMS_FETCH_ATTEMPTS} attempts, writing nothing, so the chunker fails the run`, async () => {
    const s = store();
    const fetchTerms = jest.fn().mockRejectedValue(new Error('timeout of 300000ms exceeded'));

    await expect(ensureRunCurrentTerms({ store: s, fetchTerms, sleep }))
      .rejects.toThrow(`Could not fetch the run's current terms in ${CURRENT_TERMS_FETCH_ATTEMPTS} attempts (last: timeout of 300000ms exceeded)`);
    expect(fetchTerms).toHaveBeenCalledTimes(CURRENT_TERMS_FETCH_ATTEMPTS);
    expect(sleep).toHaveBeenCalledTimes(CURRENT_TERMS_FETCH_ATTEMPTS - 1);
    expect(s.writeCurrentTerms).not.toHaveBeenCalled();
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

  it('leaves the mapper to fetch them for a run without them, or when they cannot be read', async () => {
    expect(await readRunTermsDataSource({ readCurrentTerms: jest.fn().mockResolvedValue(undefined) }, params)).toBeUndefined();
    expect(await readRunTermsDataSource({ readCurrentTerms: jest.fn().mockRejectedValue(new Error('throttled')) }, params)).toBeUndefined();
  });
});
