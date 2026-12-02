/**
 * A run's current terms, fetched once per run rather than once per chunk.
 *
 * The mapper needs the current terms to judge students' enrollment (integration-huron-person's OrgMapper). Each
 * processor used to fetch them for its own chunk: hundreds of requests per run, several at once, so one slow response
 * from the terms endpoint failed chunks by the handful (staging, 2026-11-30: five chunks timed out after 5 minutes).
 *
 * Now the run fetches them once, before any chunk exists: every chunker task calls ensureRunCurrentTerms() after
 * writing the run's Flags and before chunking. The task that wins the run's CURRENT_TERMS_FETCH_CLAIM fetches them,
 * retrying for up to CURRENT_TERMS_FETCH_BUDGET_MS, and writes them (CURRENT_TERMS); every other task waits for them.
 * So no chunk is written before its run's terms, and the processors read them (runTermsDataSource()) instead of
 * fetching. If no attempt succeeds, the run takes the terms of the most recent earlier run that has usable ones,
 * fetched from the endpoint within CURRENT_TERMS_FALLBACK_MAX_AGE_MS (readPriorCurrentTerms(), recorded as
 * fromPriorRun); with none, the run fails: without the terms the mapper can't judge anyone's enrollment.
 *
 * A response that isn't a usable list of terms (validateTerms()) is a failed attempt, like a timeout. On 2026-12-02
 * staging's terms endpoint returned the gateway's error document with HTTP 200; it was stored as the run's one "term",
 * no student had a current semester, and tens of thousands of students were updated as affiliates or skipped.
 */
import { DataSource } from 'integration-core';
import { Config, loggableError, validateTerms } from 'integration-huron-person';
import { Flags, IMetadataStorage, PriorRunCurrentTerms, RunCurrentTerms, TermsFetchFailure } from './metadata/IMetadataStorage';

/** How long the claim's winner keeps trying the terms endpoint: no attempt starts after this */
export const CURRENT_TERMS_FETCH_BUDGET_MS = 60 * 60_000;

/**
 * How far apart attempts start: the second a minute after the first, the third two minutes after that, then every five
 * minutes. So a fast failure (a 503, or a gateway error document in 18 seconds) waits out the hour in about 14 attempts
 * rather than hammering the endpoint, while an attempt that times out after 5 minutes is already past its spacing and
 * gets only the minimum pause (about 11 attempts in the hour).
 */
export const CURRENT_TERMS_ATTEMPT_SPACING_MS = [60_000, 120_000, 300_000];

/** The least pause after a failed attempt, however long it took */
export const CURRENT_TERMS_MIN_RETRY_PAUSE_MS = 30_000;

/** How many failed attempts the run's terms record keeps (the latest): more than an hour's attempts */
export const MAX_RECORDED_TERMS_FAILURES = 20;

/** How much of a failed attempt's error message the run's terms record keeps */
export const MAX_TERMS_FAILURE_ERROR_CHARS = 500;

/**
 * How old a prior run's terms may be (since they were fetched from the endpoint) for a run whose own fetch failed to
 * take them instead. Older terms may predate a semester change, which would leave no student enrolled.
 */
export const CURRENT_TERMS_FALLBACK_MAX_AGE_MS = 7 * 24 * 60 * 60_000;

/** How often a task that lost the claim checks whether the terms have arrived */
export const CURRENT_TERMS_POLL_MS = 15_000;

/**
 * How long a task waits for the terms at most: past the claim's staleness (70 minutes, when a waiting task takes the
 * fetch over from a winner that died) plus a full fetch of its own
 */
export const CURRENT_TERMS_MAX_WAIT_MS = 150 * 60_000;

/** What ensureRunCurrentTerms() needs of the run's metadata (MetadataBroker) */
export type RunCurrentTermsStore = {
  readCurrentTerms(): Promise<RunCurrentTerms | undefined>;
  writeCurrentTerms(currentTerms: RunCurrentTerms): Promise<void>;
  claimCurrentTermsFetch(claimedBy?: string): Promise<boolean>;
  isTerminalErrorEncountered(): Promise<boolean>;
  readPriorCurrentTerms(maxAgeMs: number): Promise<PriorRunCurrentTerms | undefined>;
};

export type EnsureRunCurrentTermsParams = {
  store: RunCurrentTermsStore;
  /** Fetches the terms from the terms endpoint (BuCdmCurrentTermsDataSource.fetchRaw(), with the run's endpoint) */
  fetchTerms: () => Promise<unknown>;
  /** Identifies this chunker task (its queue message id), recorded with the claim and the terms */
  claimedBy?: string;
  budgetMs?: number;
  attemptSpacingMs?: number[];
  minRetryPauseMs?: number;
  fallbackMaxAgeMs?: number;
  pollMs?: number;
  maxWaitMs?: number;
  sleep?: (ms: number) => Promise<void>;
  now?: () => number;
};

const realSleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

/**
 * The run's current terms: already written, fetched by this task (if it wins the claim), or waited for (if another task
 * holds it), or an earlier run's when every attempt to fetch them fails. Throws when every attempt fails and no earlier
 * run's terms will do, when the run is marked failed meanwhile, or after waiting
 * maxWaitMs: the chunker then marks the run failed (docker/chunker.ts), so no chunk is written without its terms.
 */
export const ensureRunCurrentTerms = async (params: EnsureRunCurrentTermsParams): Promise<RunCurrentTerms> => {
  const { store, claimedBy, pollMs = CURRENT_TERMS_POLL_MS, maxWaitMs = CURRENT_TERMS_MAX_WAIT_MS, sleep = realSleep, now = Date.now } = params;
  const started = now();
  let waiting = false;
  while (true) {
    const existing = await store.readCurrentTerms();
    if (existing) {
      console.log(`✓ The run's current terms: ${existing.terms.length} term(s), fetched at ${existing.fetchedAt}` +
        `${existing.fetchedBy ? ` by ${existing.fetchedBy}` : ''}`);
      return existing;
    }
    if (await store.isTerminalErrorEncountered()) {
      throw new Error("The run was marked failed while waiting for its current terms");
    }
    if (await store.claimCurrentTermsFetch(claimedBy)) {
      return fetchAndWrite(params);
    }
    const waitedMs = now() - started;
    if (waitedMs > maxWaitMs) {
      throw new Error(`Waited ${Math.round(waitedMs / 60_000)} minutes for the run's current terms, which another ` +
        `chunker task claimed and never wrote`);
    }
    if (!waiting) {
      console.log('⏳ Another chunker task is fetching the run\'s current terms: waiting for them before chunking');
      waiting = true;
    }
    await sleep(pollMs);
  }
};

/**
 * Fetch the terms and write them for the run, retrying until an attempt returns a usable list of terms
 * (validateTerms()) or the budget is spent: no attempt starts more than budgetMs after the first. Attempts start
 * attemptSpacingMs apart (its last value repeating), with at least minRetryPauseMs between the end of one and the start
 * of the next. The attempts that failed are written with the terms (failedAttempts), so the dashboard can show a run
 * that got its terms only after failures. When no attempt succeeds, takes an earlier run's terms (takePriorRunTerms()),
 * and throws only when there are none.
 */
const fetchAndWrite = async (params: EnsureRunCurrentTermsParams): Promise<RunCurrentTerms> => {
  const {
    store, fetchTerms, claimedBy, budgetMs = CURRENT_TERMS_FETCH_BUDGET_MS, attemptSpacingMs = CURRENT_TERMS_ATTEMPT_SPACING_MS,
    minRetryPauseMs = CURRENT_TERMS_MIN_RETRY_PAUSE_MS, sleep = realSleep, now = Date.now
  } = params;
  const started = now();
  let attempt = 0;
  let lastError: unknown;
  const failedAttempts: TermsFetchFailure[] = [];
  while (true) {
    attempt++;
    const attemptStarted = now();
    try {
      console.log(`Fetching the run's current terms (attempt ${attempt})...`);
      // fetchRaw() validates what it returns; validating here too keeps that true of any fetchTerms
      const terms = validateTerms(await fetchTerms());
      const currentTerms: RunCurrentTerms = {
        terms, fetchedAt: new Date().toISOString(), attempts: attempt, ...(claimedBy ? { fetchedBy: claimedBy } : {}),
        ...(failedAttempts.length > 0 ? { failedAttempts: failedAttempts.slice(-MAX_RECORDED_TERMS_FAILURES) } : {})
      };
      await store.writeCurrentTerms(currentTerms);
      console.log(`✓ The run's current terms written: ${terms.length} term(s), on attempt ${attempt}`);
      return currentTerms;
    } catch (error) {
      lastError = error;
      const message = error instanceof Error ? error.message : String(error);
      failedAttempts.push({ attempt, at: new Date(now()).toISOString(), error: message.slice(0, MAX_TERMS_FAILURE_ERROR_CHARS) });
      const spacing = attemptSpacingMs[Math.min(attempt, attemptSpacingMs.length) - 1] ?? 0;
      const pause = Math.max(minRetryPauseMs, attemptStarted + spacing - now());
      const retry = now() + pause - started <= budgetMs;
      console.error(`✗ Fetching the run's current terms failed (attempt ${attempt}; ` +
        `${retry ? `retrying in ${Math.round(pause / 1000)} seconds` : 'giving up'}):`, loggableError(error));
      if (!retry) {
        break;
      }
      await sleep(pause);
    }
  }
  const reason = lastError instanceof Error ? lastError.message : String(lastError);
  const minutes = Math.round((now() - started) / 60_000);
  const failure = `Could not fetch the run's current terms in ${minutes} minutes and ${attempt} attempt(s) (last: ${reason})`;
  const fallback = await takePriorRunTerms(params, { attempts: attempt, failedAttempts, failure });
  if (fallback) {
    return fallback;
  }
  throw new Error(`${failure}, and no earlier run has usable terms fetched within the last ` +
    `${Math.round((params.fallbackMaxAgeMs ?? CURRENT_TERMS_FALLBACK_MAX_AGE_MS) / 86_400_000)} days`);
};

/**
 * The fallback for a run whose own fetch failed: the terms of the most recent earlier run that has usable ones fetched
 * within fallbackMaxAgeMs, written as this run's with the failed attempts and fromPriorRun (naming the run that fetched
 * them from the endpoint, through any run that had itself taken them), or undefined when there are none or they can't
 * be looked up. They keep their own fetchedAt, so they never pass for fresher than they are.
 */
const takePriorRunTerms = async (
  params: EnsureRunCurrentTermsParams,
  ownFetch: { attempts: number; failedAttempts: TermsFetchFailure[]; failure: string }
): Promise<RunCurrentTerms | undefined> => {
  const { store, claimedBy, fallbackMaxAgeMs = CURRENT_TERMS_FALLBACK_MAX_AGE_MS, now = Date.now } = params;
  let prior: PriorRunCurrentTerms | undefined;
  try {
    prior = await store.readPriorCurrentTerms(fallbackMaxAgeMs);
  } catch (error) {
    console.error("✗ Could not look for an earlier run's current terms:", loggableError(error));
    return undefined;
  }
  if (!prior) {
    return undefined;
  }
  const { syncRunId, currentTerms: { terms, fetchedAt, fromPriorRun } } = prior;
  const currentTerms: RunCurrentTerms = {
    terms, fetchedAt, attempts: ownFetch.attempts, ...(claimedBy ? { fetchedBy: claimedBy } : {}),
    failedAttempts: ownFetch.failedAttempts.slice(-MAX_RECORDED_TERMS_FAILURES),
    fromPriorRun: { syncRunId: fromPriorRun?.syncRunId ?? syncRunId, takenAt: new Date(now()).toISOString() }
  };
  await store.writeCurrentTerms(currentTerms);
  console.warn(`⚠ ${ownFetch.failure}. Using the current terms of run ${currentTerms.fromPriorRun!.syncRunId} instead: ` +
    `${terms.length} term(s), fetched from the endpoint at ${fetchedAt}`);
  return currentTerms;
};

/**
 * A DataSource that returns a run's current terms, for a processor's mapper (HuronPersonIntegration's
 * termsDataSource) in place of fetching them from the terms endpoint
 */
export const runTermsDataSource = (currentTerms: RunCurrentTerms): DataSource => ({
  name: "The run's current terms",
  description: `${currentTerms.terms.length} term(s) fetched once for the run at ${currentTerms.fetchedAt}`,
  fetchRaw: async () => currentTerms.terms
});

/**
 * Applies a run's terms endpoint override (flags.termsEndpoint, set only for simulated-source runs) to the config, for
 * the chunker's fetch of the run's terms and a processor's fallback fetch: only baseUrl and fetchPath change, the
 * apiKey and timeout stay as configured. Returns a copy; the config is returned as-is if there is no override or no
 * terms data source.
 */
export function applyTermsEndpoint(config: Config, termsEndpoint?: Flags['termsEndpoint']): Config {
  const { terms } = config.dataSource ?? {};
  if (!termsEndpoint || !terms) {
    return config;
  }
  const { baseUrl, fetchPath } = termsEndpoint;
  console.log(`Terms endpoint: ${baseUrl}${fetchPath} (from flags)`);
  return {
    ...config,
    dataSource: {
      ...config.dataSource,
      terms: { ...terms, fetchPath, endpointConfig: { ...terms.endpointConfig, baseUrl } }
    }
  };
}

/**
 * A processor's terms source: the run's current terms when the chunker fetched them, else undefined, which leaves the
 * mapper to fetch them from the terms endpoint as before (a run started before terms were fetched per run, or a
 * local run). A failure to read them is logged and falls back the same way, and so do recorded terms the mapper can't
 * use (validateTerms(): a run whose chunker stored a bad response before the chunker checked them), whose fallback
 * fetch then either gets good terms or fails the chunk, rather than mapping it without a current term.
 */
export const readRunTermsDataSource = async (
  metadata: Pick<IMetadataStorage, 'readCurrentTerms'>,
  params: { bucketName?: string; chunkDirectory: string; region?: string }
): Promise<DataSource | undefined> => {
  try {
    const currentTerms = await metadata.readCurrentTerms(params);
    if (!currentTerms) {
      console.log("The run has no current terms recorded: the mapper fetches them from the terms endpoint");
      return undefined;
    }
    try {
      validateTerms(currentTerms.terms);
    } catch (invalid) {
      console.warn("The run's recorded current terms are unusable, so the mapper fetches them:", loggableError(invalid),
        `Recorded terms: ${JSON.stringify(currentTerms.terms).slice(0, 100_000)}`);
      return undefined;
    }
    console.log(`Using the run's current terms: ${currentTerms.terms.length} term(s), fetched at ${currentTerms.fetchedAt}`);
    return runTermsDataSource(currentTerms);
  } catch (error) {
    console.warn("Could not read the run's current terms, so the mapper fetches them:", loggableError(error));
    return undefined;
  }
};
