/**
 * A run's current terms, fetched once per run rather than once per chunk.
 *
 * The mapper needs the current terms to judge students' enrollment (integration-huron-person's OrgMapper). Each
 * processor used to fetch them for its own chunk: hundreds of requests per run, several at once, so one slow response
 * from the terms endpoint failed chunks by the handful (staging, 2026-11-30: five chunks timed out after 5 minutes).
 *
 * Now the run fetches them once, before any chunk exists: every chunker task calls ensureRunCurrentTerms() after
 * writing the run's Flags and before chunking. The task that wins the run's CURRENT_TERMS_FETCH_CLAIM fetches them
 * (up to CURRENT_TERMS_FETCH_ATTEMPTS attempts, each with the terms endpoint's configured timeout) and writes them
 * (CURRENT_TERMS); every other task waits for them. So no chunk is written before its run's terms, and the processors
 * read them (runTermsDataSource()) instead of fetching. If every attempt fails, the run fails: without the terms the
 * mapper can't judge anyone's enrollment, and every chunk would fail anyway.
 */
import { DataSource } from 'integration-core';
import { Config, loggableError } from 'integration-huron-person';
import { Flags, IMetadataStorage, RunCurrentTerms } from './metadata/IMetadataStorage';

/** How many times the claim's winner tries the terms endpoint: with its 5-minute timeout, up to an hour */
export const CURRENT_TERMS_FETCH_ATTEMPTS = 12;

/** The pause between attempts, so a fast failure (a 503) doesn't use every attempt in a moment */
export const CURRENT_TERMS_RETRY_PAUSE_MS = 30_000;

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
};

export type EnsureRunCurrentTermsParams = {
  store: RunCurrentTermsStore;
  /** Fetches the terms from the terms endpoint (BuCdmCurrentTermsDataSource.fetchRaw(), with the run's endpoint) */
  fetchTerms: () => Promise<Record<string, any>[]>;
  /** Identifies this chunker task (its queue message id), recorded with the claim and the terms */
  claimedBy?: string;
  attempts?: number;
  retryPauseMs?: number;
  pollMs?: number;
  maxWaitMs?: number;
  sleep?: (ms: number) => Promise<void>;
  now?: () => number;
};

const realSleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

/**
 * The run's current terms: already written, fetched by this task (if it wins the claim), or waited for (if another task
 * holds it). Throws when every attempt to fetch them fails, when the run is marked failed meanwhile, or after waiting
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

/** Fetch the terms (with retries) and write them for the run; throws when every attempt fails */
const fetchAndWrite = async (params: EnsureRunCurrentTermsParams): Promise<RunCurrentTerms> => {
  const { store, fetchTerms, claimedBy, attempts = CURRENT_TERMS_FETCH_ATTEMPTS, retryPauseMs = CURRENT_TERMS_RETRY_PAUSE_MS, sleep = realSleep } = params;
  let lastError: unknown;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    try {
      console.log(`Fetching the run's current terms (attempt ${attempt} of ${attempts})...`);
      const terms = await fetchTerms();
      if (!Array.isArray(terms)) {
        throw new Error(`The terms endpoint returned ${typeof terms}, not a list of terms`);
      }
      const currentTerms: RunCurrentTerms = {
        terms, fetchedAt: new Date().toISOString(), attempts: attempt, ...(claimedBy ? { fetchedBy: claimedBy } : {})
      };
      await store.writeCurrentTerms(currentTerms);
      console.log(`✓ The run's current terms written: ${terms.length} term(s), on attempt ${attempt}`);
      return currentTerms;
    } catch (error) {
      lastError = error;
      console.error(`✗ Fetching the run's current terms failed (attempt ${attempt} of ${attempts}):`, loggableError(error));
      if (attempt < attempts) {
        await sleep(retryPauseMs);
      }
    }
  }
  const reason = lastError instanceof Error ? lastError.message : String(lastError);
  throw new Error(`Could not fetch the run's current terms in ${attempts} attempts (last: ${reason})`);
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
 * local run). A failure to read them is logged and falls back the same way.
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
    console.log(`Using the run's current terms: ${currentTerms.terms.length} term(s), fetched at ${currentTerms.fetchedAt}`);
    return runTermsDataSource(currentTerms);
  } catch (error) {
    console.warn("Could not read the run's current terms, so the mapper fetches them:", loggableError(error));
    return undefined;
  }
};
