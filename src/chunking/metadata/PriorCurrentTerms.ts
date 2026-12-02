/**
 * A run's fallback for its current terms: the most recent earlier run's, when its own fetch failed for the whole of its
 * budget (src/chunking/RunCurrentTerms.ts). Earlier runs are listed newest first through the statistics table's
 * run-list-index, so no table scan is needed; the first whose recorded terms are usable and were fetched from the
 * endpoint within maxAgeMs is taken. Terms older than that are never used: across a semester change they would leave
 * no student enrolled, as a run without terms would (staging, 2026-12-02).
 */
import { validateTerms } from 'integration-huron-person';
import { RunIdPage } from '../../dynamodb/StatisticsTable';
import { PriorRunCurrentTerms, RunCurrentTerms } from './IMetadataStorage';

/** How many runs one page of the run list holds while looking back */
const RUN_PAGE_SIZE = 20;

/**
 * How much earlier than maxAgeMs a run may have started and still hold terms fetched within it: a run's terms are
 * fetched within its first hours (the fetch budget, after waiting for another task's claim)
 */
const FETCH_AFTER_START_MARGIN_MS = 3 * 60 * 60_000;

export type FindPriorCurrentTermsParams = {
  /** The run looking for terms: only runs before it are read */
  syncRunId: string;
  /** Terms fetched from the endpoint longer ago than this are never used */
  maxAgeMs: number;
  /** Earlier runs, newest first (StatisticsTable.getRunIdsPage()) */
  listRuns: (params: { limit: number, before?: string }) => Promise<RunIdPage>;
  /** One run's recorded current terms, or undefined */
  readRunCurrentTerms: (syncRunId: string) => Promise<RunCurrentTerms | undefined>;
  now?: () => number;
};

/**
 * The most recent earlier run's usable current terms, fetched from the endpoint within maxAgeMs, or undefined. A run
 * whose terms were themselves a fallback is judged by when its terms were fetched from the endpoint (fetchedAt, which a
 * fallback keeps), so a copy of a copy never passes for fresh. A run whose terms can't be read is passed over.
 */
export const findPriorCurrentTerms = async (params: FindPriorCurrentTermsParams): Promise<PriorRunCurrentTerms | undefined> => {
  const { syncRunId, maxAgeMs, listRuns, readRunCurrentTerms, now = Date.now } = params;
  const oldestFetch = now() - maxAgeMs;
  const oldestStart = oldestFetch - FETCH_AFTER_START_MARGIN_MS;
  let before = syncRunId;
  while (true) {
    const page = await listRuns({ limit: RUN_PAGE_SIZE, before });
    for (const candidate of page.syncRunIds) {
      const started = Date.parse(candidate);
      if (Number.isFinite(started) && started < oldestStart) {
        return undefined;
      }
      let currentTerms: RunCurrentTerms | undefined;
      try {
        currentTerms = await readRunCurrentTerms(candidate);
      } catch (error) {
        console.warn(`Could not read the current terms of run ${candidate}: ${error instanceof Error ? error.message : error}`);
        continue;
      }
      if (!currentTerms || !isUsable(currentTerms) || !(Date.parse(currentTerms.fetchedAt) >= oldestFetch)) {
        continue;
      }
      return { syncRunId: candidate, currentTerms };
    }
    const oldest = page.syncRunIds[page.syncRunIds.length - 1];
    if (!page.hasOlder || !oldest) {
      return undefined;
    }
    before = oldest;
  }
};

const isUsable = (currentTerms: RunCurrentTerms): boolean => {
  try {
    validateTerms(currentTerms.terms);
    return true;
  } catch {
    return false;
  }
};
