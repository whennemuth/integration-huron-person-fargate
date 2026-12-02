/**
 * Tests for a run's fallback current terms (src/chunking/metadata/PriorCurrentTerms.ts): the most recent earlier run's
 * usable terms, fetched from the endpoint within the age limit, found by walking the run list back.
 */
import { findPriorCurrentTerms } from '../src/chunking/metadata/PriorCurrentTerms';
import { RunCurrentTerms } from '../src/chunking/metadata/IMetadataStorage';

const DAY = 24 * 60 * 60_000;
const NOW = Date.parse('2026-12-03T11:05:00.000Z');
const THIS_RUN = '2026-12-03T10:00:00.000Z';
const terms = [{ term: '2268', termDescription: 'Fall 2026', academicCareer: 'UGRD', currentInd: 'Y' }];

/** A run's id, started `days` before THIS_RUN */
const runDaysAgo = (days: number) => new Date(Date.parse(THIS_RUN) - days * DAY).toISOString();

/** Terms a run fetched shortly after it started */
const fetchedBy = (syncRunId: string, extra: Partial<RunCurrentTerms> = {}): RunCurrentTerms => ({
  terms, fetchedAt: new Date(Date.parse(syncRunId) + 4 * 60_000).toISOString(), attempts: 1, ...extra
});

/** A run list (newest first, as the run-list-index pages it) and each run's recorded terms */
const runs = (recorded: Record<string, RunCurrentTerms | undefined | Error>, pageSize?: number) => {
  const ids = [THIS_RUN, ...Object.keys(recorded)].sort().reverse();
  const listRuns = jest.fn(async ({ limit, before }: { limit: number, before?: string }) => {
    const older = ids.filter(id => before === undefined || id < before);
    const size = pageSize ?? limit;
    return { syncRunIds: older.slice(0, size), hasOlder: older.length > size };
  });
  const readRunCurrentTerms = jest.fn(async (syncRunId: string) => {
    const value = recorded[syncRunId];
    if (value instanceof Error) throw value;
    return value;
  });
  return { listRuns, readRunCurrentTerms };
};

const find = (source: ReturnType<typeof runs>) =>
  findPriorCurrentTerms({ syncRunId: THIS_RUN, maxAgeMs: 7 * DAY, now: () => NOW, ...source });

describe('findPriorCurrentTerms', () => {
  beforeEach(() => jest.spyOn(console, 'warn').mockImplementation(() => undefined));
  afterEach(() => jest.restoreAllMocks());

  it("takes the previous run's terms, never reading the run looking for them", async () => {
    const yesterday = runDaysAgo(1);
    const source = runs({ [yesterday]: fetchedBy(yesterday), [runDaysAgo(2)]: fetchedBy(runDaysAgo(2)) });

    expect(await find(source)).toEqual({ syncRunId: yesterday, currentTerms: fetchedBy(yesterday) });
    expect(source.listRuns).toHaveBeenCalledWith(expect.objectContaining({ before: THIS_RUN }));
    expect(source.readRunCurrentTerms).toHaveBeenCalledTimes(1);
    expect(source.readRunCurrentTerms).not.toHaveBeenCalledWith(THIS_RUN);
  });

  it('passes over runs without terms, with unusable terms, or whose terms cannot be read', async () => {
    const usable = runDaysAgo(4);
    const source = runs({
      [runDaysAgo(1)]: undefined,
      [runDaysAgo(2)]: fetchedBy(runDaysAgo(2), { terms: [{ status_code: 'error', reason: 'status code = 502' }] }),
      [runDaysAgo(3)]: new Error('throttled'),
      [usable]: fetchedBy(usable)
    });

    expect((await find(source))?.syncRunId).toBe(usable);
  });

  it('never takes terms fetched from the endpoint more than the age limit ago, even from a recent run that copied them', async () => {
    const copied = runDaysAgo(1);
    const source = runs({
      [copied]: { ...fetchedBy(runDaysAgo(8)), fromPriorRun: { syncRunId: runDaysAgo(8), takenAt: copied } },
      [runDaysAgo(8)]: fetchedBy(runDaysAgo(8))
    });

    expect(await find(source)).toBeUndefined();
  });

  it('takes a recent copy of terms that are still within the age limit', async () => {
    const copied = runDaysAgo(1);
    const recorded = { ...fetchedBy(runDaysAgo(3)), fromPriorRun: { syncRunId: runDaysAgo(3), takenAt: copied } };
    expect(await find(runs({ [copied]: recorded }))).toEqual({ syncRunId: copied, currentTerms: recorded });
  });

  it('stops reading once runs started too long ago to hold terms within the limit', async () => {
    const source = runs({ [runDaysAgo(1)]: undefined, [runDaysAgo(9)]: fetchedBy(runDaysAgo(9)), [runDaysAgo(10)]: undefined });

    expect(await find(source)).toBeUndefined();
    expect(source.readRunCurrentTerms).toHaveBeenCalledTimes(1);
  });

  it('reads on through older pages of the run list', async () => {
    const days = [1, 2, 3, 4, 5];
    const recorded: Record<string, RunCurrentTerms | undefined> = Object.fromEntries(days.map(day => [runDaysAgo(day), undefined]));
    recorded[runDaysAgo(5)] = fetchedBy(runDaysAgo(5));
    const source = runs(recorded, 2);

    expect((await find(source))?.syncRunId).toBe(runDaysAgo(5));
    expect(source.listRuns).toHaveBeenCalledTimes(3);
  });

  it('finds nothing when no earlier run has terms', async () => {
    expect(await find(runs({}))).toBeUndefined();
    expect(await find(runs({ [runDaysAgo(1)]: undefined }))).toBeUndefined();
  });
});
