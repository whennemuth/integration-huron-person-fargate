/**
 * Offline run reporting for local development (LOCAL_OFFLINE=true): a deterministic history of about
 * forty sync runs over six weeks, rich enough to show every state the run reporting screens handle.
 *
 * - OfflineRunCatalog builds the runs and everything recorded for them: reports, chunk statistics, errors and
 *   person changes, kept consistent with one another (chunk statistics sum to the summary, or to an unfinished
 *   run's progress, through sumChunkStatistics() as a real landscape's do; error items to its errorsByStatus,
 *   change items to its added/updated/removed counts).
 * - OfflineRunReportingService serves the catalog through the same RunReportingService interface as the real
 *   RunReporting, with the same page limits and ReportingError codes, so the screens' paging and error
 *   handling are exercised as they are against a real landscape.
 *
 * OFFLINE_STORAGE_MODE (dynamodb, the default, or s3) selects the storage mode the offline run reporting reports. In S3 mode no
 * per-person change list is kept, so getRunChanges() refuses, as RunReporting does.
 */
import { RunStarter, StartedBy } from '../../../src/chunking/StartedBy';
import type { ProcessorCapacityRecord } from '../../../src/chunking/ProcessorCapacityRecord';
import {
  Capabilities, ChangeType, DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT, Page, pageOfRunIds, ReportingError, RunIdPage, RunReport
} from '../../../src/reporting/RunReporting';
import {
  DeletionOutcome, FailedChunk, RunSummary, RunSummaryStatus, summarizeFailedChunks, sumChunkStatistics
} from '../../../src/dynamodb/StatisticsTable';
import { StatisticsItem } from '../../../src/ApiErrorTracking';
import { PersonHistoryRecord } from '../../../src/dynamodb/PersonHistoryTable';
import { RunReportingService } from '../services/ServiceTypes';
import { LOCAL_LANDSCAPE } from '../services/LandscapeRegistry';

export type OfflineStorageMode = 'dynamodb' | 's3';
export const OFFLINE_STORAGE_MODES: OfflineStorageMode[] = ['dynamodb', 's3'];

/** The newest offline run: the nightly run of 2026-11-04 */
export const NEWEST_OFFLINE_RUN = '2026-11-04T02:00:00.000Z';
export const OFFLINE_RUN_COUNT = 40;

const MINUTE = 60 * 1000;
const DAY = 24 * 60 * MINUTE;
const FULL_POPULATION = 14_500;
const ITEMS_PER_CHUNK = 1000;
const ERROR_STATUS_CODES = [400, 404, 429, 500] as const;

/**
 * How an offline run ended. STOPPED: every chunk reported, some failed, and post-processing never started (as
 * failed chunks once ended a run); CHUNKS_FAILED: post-processed despite failed chunks.
 */
type Outcome = 'SUCCEEDED' | 'CHUNKS_FAILED' | 'FAILED' | 'POST_PROCESSING_FAILED' | 'INCOMPLETE' | 'STOPPED' | 'TERMINAL_ERROR';

/** What a failed chunk records: the 2026-11-30 staging failure */
const TERMS_TIMEOUT = 'Failed to fetch data from Boston University CDM Current Terms Data Source: AxiosError: timeout of 300000ms exceeded';

/** The errors of a run's failed attempts to fetch its current terms, in order (RunReport.termsFetch.failedAttempts) */
const TERMS_FETCH_ERRORS = [
  'Failed to fetch data from Boston University CDM Current Terms Data Source: AxiosError: Request failed with status code 503',
  'Failed to fetch data from Boston University CDM Current Terms Data Source: Error: Unusable current terms response (HTTP 200): '
    + 'The terms response is a gateway error document: REST API service endpoint returned error result: status code = 502, '
    + 'reason phrase = Bad Gateway, refer to the error_entity field in the error view document for more details',
  TERMS_TIMEOUT
];

/** One run, as the catalog defines it: everything else is derived from this */
type OfflineRunSpec = {
  syncRunId: string;
  outcome: Outcome;
  syncPopulation: 'person-full' | 'person-delta';
  /** The BUID of a single-person run (recorded in its source URL) */
  buid?: string;
  totalRecords: number;
  added: number;
  updated: number;
  /** Of the updated, the people who returned after being marked deleted (their history records are REACTIVATED) */
  reactivated?: number;
  /** People deactivated by the post-processor's deferred deletes */
  deactivated: number;
  /**
   * People ineligible for the sync, as the processors report them: those deactivated (also pushed: in the chunks'
   * processed, succeeded and removed counts) and those left out (in no other count). None for runs from before the
   * eligibility rules
   */
  ineligible?: { deactivated: number; leftOut: number };
  errorsByStatus: Partial<Record<typeof ERROR_STATUS_CODES[number], number>>;
  dryRun: boolean;
  bulkReset: boolean;
  durationMinutes: number;
  deletion?: DeletionOutcome;
  /** Who or what started it; none for the oldest runs, from before it was recorded */
  startedBy?: StartedBy;
  /** The processor maximum it started with; none for runs from before it was recorded */
  processorScalingCapacity?: ProcessorCapacityRecord;
  /** How many attempts to fetch its current terms failed before one succeeded (none by default), or in all */
  termsFailures?: number;
  /** Every attempt failed, so the run took the terms of the day before's run */
  termsFromPriorRun?: boolean;
};

/** A small deterministic hash, so generated values look varied but never change between requests */
const hash = (...parts: (string | number)[]): number => {
  let h = 2166136261;
  for (const char of parts.join('|')) {
    h = Math.imul(h ^ char.charCodeAt(0), 16777619) >>> 0;
  }
  return h;
};

const hex = (...parts: (string | number)[]): string =>
  [0, 1, 2, 3].map(n => hash(...parts, n).toString(16).padStart(8, '0')).join('');

const buidFor = (...parts: (string | number)[]): string => `U${String(hash(...parts) % 100_000_000).padStart(8, '0')}`;

/**
 * The offline runs and what is recorded for each. Runs are numbered from the newest (0) back; the special
 * cases sit at fixed positions, and the rest are nightly runs: a full sync every seventh night, and a delta
 * sync of the changed people on the others.
 */
export class OfflineRunCatalog {
  /** The newest runs record who started them; older ones (from before it was recorded) don't */
  static readonly STARTED_BY_RECORDED_FOR = 30;

  private readonly specs: OfflineRunSpec[];
  private readonly byId: Map<string, OfflineRunSpec>;
  /** Generated lists, kept: a list is paged a slice at a time, and the largest holds ~14,000 changes */
  private readonly cache = new Map<string, any>();
  private static readonly shared = new Map<OfflineStorageMode, OfflineRunCatalog>();

  constructor(public readonly storageMode: OfflineStorageMode = 'dynamodb') {
    this.specs = Array.from({ length: OFFLINE_RUN_COUNT }, (_, n) => OfflineRunCatalog.spec(n));
    this.byId = new Map(this.specs.map(spec => [spec.syncRunId, spec]));
  }

  /** One catalog per storage mode, shared by every service instance (the provider makes one per request) */
  static for(storageMode: OfflineStorageMode): OfflineRunCatalog {
    let catalog = OfflineRunCatalog.shared.get(storageMode);
    if (!catalog) {
      catalog = new OfflineRunCatalog(storageMode);
      OfflineRunCatalog.shared.set(storageMode, catalog);
    }
    return catalog;
  }

  private cached<T>(key: string, build: () => T): T {
    if (!this.cache.has(key)) {
      this.cache.set(key, build());
    }
    return this.cache.get(key);
  }

  /** @returns the syncRunIds, oldest first (as RunReporting.listRuns() returns them) */
  syncRunIds(): string[] {
    return this.specs.map(spec => spec.syncRunId).reverse();
  }

  has(syncRunId: string): boolean {
    return this.byId.has(syncRunId);
  }

  report(syncRunId: string): RunReport | undefined {
    const spec = this.byId.get(syncRunId);
    if (!spec) {
      return undefined;
    }
    if (spec.outcome === 'INCOMPLETE' || spec.outcome === 'STOPPED' || spec.outcome === 'TERMINAL_ERROR') {
      // The post-processor never ran, so there's no summary: only what the chunker recorded
      const failed = spec.outcome === 'TERMINAL_ERROR';
      const chunkDirectory = `chunks/${spec.syncPopulation}/${syncRunId}`;
      return {
        syncRunId,
        status: failed ? 'FAILED' : 'INCOMPLETE',
        metadata: {
          createdAt: syncRunId,
          chunkDirectory,
          syncPopulation: spec.syncPopulation,
          previousStateSource: spec.bulkReset ? 'target' : 'storage-then-target',
          itemsPerChunk: ITEMS_PER_CHUNK,
          source: OfflineRunCatalog.source(spec),
          // Its chunker found the end of the source records (every chunk is written); only some are processed
          ...(failed ? {} : { chunkCount: OfflineRunCatalog.chunkCount(spec), totalRecords: spec.totalRecords, partialOrEmptyChunkEncountered: true })
        },
        flags: {
          previousStateSource: spec.bulkReset ? 'target' : 'storage-then-target',
          syncPopulation: spec.syncPopulation as any,
          ...(spec.startedBy ? { startedBy: spec.startedBy } : {}),
          ...(spec.processorScalingCapacity ? { processorScalingCapacity: spec.processorScalingCapacity } : {}),
          ...(failed ? {
            runFailed: true,
            runFailureMessage: 'Source API returned 503 Service Unavailable after 5 attempts',
            runFailureTimestamp: new Date(Date.parse(syncRunId) + 4 * MINUTE).toISOString()
          } : {})
        },
        ...(failed ? {
          terminalError: {
            stage: 'chunking',
            chunkDirectory,
            errorMessage: 'Source API returned 503 Service Unavailable after 5 attempts',
            errorTimestamp: new Date(Date.parse(syncRunId) + 4 * MINUTE).toISOString()
          }
        } : {}),
        // What its processors reported before it stopped, summed as RunReporting sums it
        progress: sumChunkStatistics(this.chunkStatistics(syncRunId)),
        ...(failed ? {} : this.chunkOutcomes(spec)),
        ...this.reactivatedCount(syncRunId),
        ...OfflineRunCatalog.termsFetch(spec)
      };
    }
    const summary = this.summary(spec);
    return { syncRunId, status: summary.status, summary, ...this.reactivatedCount(syncRunId), ...OfflineRunCatalog.termsFetch(spec) };
  }

  /**
   * RunReport.termsFetch: the run's current terms, fetched a minute in, or after its failed attempts (TERMS_FETCH_ERRORS
   * in turn) a minute apart. A run whose every attempt failed (termsFromPriorRun) tried for an hour, then took the
   * terms the day before's run fetched. None for a run whose chunking failed: it failed before they were written.
   */
  private static termsFetch(spec: OfflineRunSpec): Pick<RunReport, 'termsFetch'> {
    if (spec.outcome === 'TERMINAL_ERROR') {
      return {};
    }
    const started = Date.parse(spec.syncRunId);
    const failures = spec.termsFailures ?? 0;
    const apart = spec.termsFromPriorRun ? 4 : 1;
    const failedAttempts = Array.from({ length: failures }, (_, i) => ({
      attempt: i + 1,
      at: new Date(started + (i * apart + 1) * MINUTE).toISOString(),
      error: TERMS_FETCH_ERRORS[i % TERMS_FETCH_ERRORS.length]
    }));
    if (spec.termsFromPriorRun) {
      const priorRun = new Date(started - DAY).toISOString();
      return {
        termsFetch: {
          fetchedAt: new Date(started - DAY + 4 * MINUTE).toISOString(),
          attempts: failures,
          failedAttempts,
          fromPriorRun: { syncRunId: priorRun, takenAt: new Date(started + 61 * MINUTE).toISOString() }
        }
      };
    }
    return {
      termsFetch: {
        fetchedAt: new Date(started + (failures + 1) * MINUTE).toISOString(),
        attempts: failures + 1,
        ...(failures > 0 ? { failedAttempts } : {})
      }
    };
  }

  /**
   * RunReport.chunkOutcomes, as RunReporting reads them from CHUNK_STATUS records (DynamoDB mode only): an incomplete
   * run's reported chunks all completed; a stopped run's every chunk reported, some failed. No claimed trigger.
   */
  private chunkOutcomes(spec: OfflineRunSpec): Pick<RunReport, 'chunkOutcomes'> {
    if (this.storageMode !== 'dynamodb') {
      return {};
    }
    const failures = OfflineRunCatalog.failedChunks(spec);
    const completed = this.chunkStatistics(spec.syncRunId).length - failures.length;
    return { chunkOutcomes: { completed, failed: failures.length, failures: summarizeFailedChunks(failures).failedChunks ?? [] } };
  }

  /** The chunks that failed: two of a stopped run's, or of one post-processed despite them; none otherwise */
  private static failedChunks(spec: OfflineRunSpec): FailedChunk[] {
    if (spec.outcome !== 'STOPPED' && spec.outcome !== 'CHUNKS_FAILED') {
      return [];
    }
    const failedAt = new Date(Date.parse(spec.syncRunId) + 22 * MINUTE).toISOString();
    return [3, 9].map(chunk => ({ chunkId: String(chunk).padStart(4, '0'), error: TERMS_TIMEOUT, failedAt }));
  }

  /** RunReport.reactivated: the run's REACTIVATED history records, as RunReporting counts them (DynamoDB mode only) */
  private reactivatedCount(syncRunId: string): { reactivated?: number } {
    return this.storageMode === 'dynamodb' ? { reactivated: this.changes(syncRunId, 'REACTIVATED').length } : {};
  }

  /** Per-chunk statistics, summing to the run's summary. An incomplete run has only some of its chunks */
  chunkStatistics(syncRunId: string): StatisticsItem[] {
    return this.cached(`chunks|${syncRunId}`, () => this.buildChunkStatistics(syncRunId));
  }

  private buildChunkStatistics(syncRunId: string): StatisticsItem[] {
    const spec = this.byId.get(syncRunId);
    if (!spec || spec.outcome === 'TERMINAL_ERROR') {
      return [];
    }
    const chunkCount = OfflineRunCatalog.chunkCount(spec);
    const reported = spec.outcome === 'INCOMPLETE' ? Math.ceil(chunkCount * 0.6) : chunkCount;
    const share = (total: number, chunk: number) => Math.floor(total / chunkCount) + (chunk < total % chunkCount ? 1 : 0);
    const start = Date.parse(syncRunId);
    return Array.from({ length: reported }, (_, chunk): StatisticsItem => {
      const chunkId = String(chunk).padStart(4, '0');
      const errorsByStatus = Object.fromEntries(Object.entries(spec.errorsByStatus)
        .map(([status, count]) => [status, share(count ?? 0, chunk)])
        .filter(([, count]) => (count as number) > 0)) as Record<number, number>;
      const totalErrors = Object.values(errorsByStatus).reduce((sum, count) => sum + count, 0);
      const throttleCount = errorsByStatus[429] ?? 0;
      const failureCount = totalErrors - throttleCount;
      // As a processor reports it: only the people sent to Huron (those that changed), not everyone in the chunk
      const ineligibleDeactivated = spec.ineligible ? share(spec.ineligible.deactivated, chunk) : 0;
      const totalRecords = share(spec.added, chunk) + share(spec.updated, chunk) + ineligibleDeactivated + failureCount;
      return {
        integrationTimestamp: syncRunId,
        eventType: `STATISTICS-chunk-${chunkId}`,
        errorType: 'STATISTICS',
        chunkId,
        startTimestamp: new Date(start + (chunk + 1) * MINUTE).toISOString(),
        endTimestamp: new Date(start + (chunk + 2) * MINUTE + (hash(syncRunId, chunk) % 50) * 1000).toISOString(),
        chunkCount,
        chunkSize: ITEMS_PER_CHUNK,
        totalRecords,
        sourceDescription: OfflineRunCatalog.source(spec),
        successCount: totalRecords - failureCount,
        failureCount,
        skippedCount: 0,
        addedCount: share(spec.added, chunk),
        updatedCount: share(spec.updated, chunk),
        removedCount: ineligibleDeactivated,
        ...(spec.ineligible ? {
          ineligibleCount: ineligibleDeactivated + share(spec.ineligible.leftOut, chunk),
          ineligibleDeactivatedCount: ineligibleDeactivated,
          ineligibleNotInTargetCount: 0,
          ineligibleDeactivationFailedCount: 0,
          ineligibleLeftOutCount: share(spec.ineligible.leftOut, chunk)
        } : {}),
        totalErrors,
        throttleCount,
        errorsByStatus
      };
    });
  }

  /**
   * The run's error items, in the order RunReporting pages them (sort key ERROR:<statusCode>:<timestamp>),
   * optionally only those of one status code
   */
  errors(syncRunId: string, statusCode?: number): Record<string, any>[] {
    return this.cached(`errors|${syncRunId}|${statusCode ?? ''}`, () => this.buildErrors(syncRunId, statusCode));
  }

  private buildErrors(syncRunId: string, statusCode?: number): Record<string, any>[] {
    const spec = this.byId.get(syncRunId);
    if (!spec || spec.outcome === 'TERMINAL_ERROR') {
      return [];
    }
    const recorded = this.chunkStatistics(syncRunId).reduce((counts, chunk) => {
      for (const [status, count] of Object.entries(chunk.errorsByStatus)) {
        counts[Number(status)] = (counts[Number(status)] ?? 0) + count;
      }
      return counts;
    }, {} as Record<number, number>);
    const start = Date.parse(syncRunId);
    return ERROR_STATUS_CODES
      .filter(code => statusCode === undefined || code === statusCode)
      .flatMap(code => Array.from({ length: recorded[code] ?? 0 }, (_, n) => {
        const timestamp = new Date(start + 90 * 1000 + n * 7 * 1000 + (hash(syncRunId, code, n) % 5000)).toISOString();
        const buid = buidFor(syncRunId, code, n);
        return {
          integrationTimestamp: syncRunId,
          eventType: `ERROR:${code}:${timestamp}`,
          errorType: `ERROR:${code}`,
          timestamp,
          statusCode: code,
          ...OfflineRunCatalog.errorDetail(code, buid, hash(syncRunId, code, n))
        };
      }));
  }

  /** The person changes of one type recorded for the run (DynamoDB mode keeps them; see getRunChanges) */
  changes(syncRunId: string, changeType: ChangeType): PersonHistoryRecord[] {
    return this.cached(`changes|${syncRunId}|${changeType}`, () => this.buildChanges(syncRunId, changeType));
  }

  private buildChanges(syncRunId: string, changeType: ChangeType): PersonHistoryRecord[] {
    const spec = this.byId.get(syncRunId);
    if (!spec || spec.outcome === 'TERMINAL_ERROR' || spec.dryRun) {
      return [];
    }
    const recordedFraction = spec.outcome === 'INCOMPLETE' ? 0.6 : 1;
    // A reactivation is pushed as an update, so the summary's updated count includes the reactivated
    const reactivated = Math.min(spec.reactivated ?? 0, spec.updated);
    const counts: Record<ChangeType, number> = {
      // Deleted: the post-processor's deactivations, and the ineligible people the processors deactivated (markDeleted)
      NEW: spec.added, UPDATED: spec.updated - reactivated, REACTIVATED: reactivated,
      DELETED: spec.deactivated + (spec.ineligible?.deactivated ?? 0)
    };
    const count = Math.floor(counts[changeType] * recordedFraction);
    return Array.from({ length: count }, (_, n): PersonHistoryRecord => ({
      personId: spec.buid ?? buidFor(syncRunId, changeType, n),
      syncRunId,
      hash: hex(syncRunId, changeType, n),
      changeType,
      ...(changeType === 'NEW' ? {} : { previousHash: hex(syncRunId, changeType, n, 'previous') })
    })).sort((a, b) => a.personId < b.personId ? -1 : a.personId > b.personId ? 1 : 0);
  }

  private summary(spec: OfflineRunSpec): RunSummary {
    // Summed as the post-processor sums a run's chunks
    const { lastChunkAt: _, ...totals } = sumChunkStatistics(this.chunkStatistics(spec.syncRunId));
    const statusFor: Record<string, RunSummaryStatus> = {
      SUCCEEDED: 'SUCCEEDED', CHUNKS_FAILED: 'CHUNKS_FAILED', FAILED: 'FAILED', POST_PROCESSING_FAILED: 'POST_PROCESSING_FAILED'
    };
    return {
      syncRunId: spec.syncRunId,
      status: statusFor[spec.outcome],
      storageMode: this.storageMode,
      dryRun: spec.dryRun,
      createdAt: spec.syncRunId,
      completedAt: new Date(Date.parse(spec.syncRunId) + spec.durationMinutes * MINUTE).toISOString(),
      syncPopulation: spec.syncPopulation,
      previousStateSource: spec.bulkReset ? 'target' : 'storage-then-target',
      chunkCount: OfflineRunCatalog.chunkCount(spec),
      totalRecords: spec.totalRecords,
      ...totals,
      ...summarizeFailedChunks(OfflineRunCatalog.failedChunks(spec)),
      deletion: spec.deletion,
      ...(spec.startedBy ? { startedBy: spec.startedBy } : {}),
      ...(spec.processorScalingCapacity ? { processorScalingCapacity: spec.processorScalingCapacity } : {})
    };
  }

  private static chunkCount(spec: OfflineRunSpec): number {
    return Math.max(1, Math.ceil(spec.totalRecords / ITEMS_PER_CHUNK));
  }

  private static source(spec: OfflineRunSpec): string {
    return `https://cdm.example.bu.edu/api/people${spec.buid ? `/person?buid=${spec.buid}` : ''}`;
  }

  /** An error's fields after its code: like ApiErrorTracking's, the person it concerns is in detailsObj (a JSON string) */
  private static errorDetail(code: number, buid: string, seed: number): Record<string, any> {
    return {
      ...OfflineRunCatalog.errorText(code, buid, seed),
      detailsObj: JSON.stringify({ hrn: `hrn:hrs:persons:${buid}`, sourceIdentifier: buid })
    };
  }

  private static errorText(code: number, buid: string, seed: number): Record<string, any> {
    switch (code) {
      case 400:
        return { statusText: 'Bad Request', message: `Validation failed for ${buid}: organization hrn:hrs:orgs:${1000 + seed % 900} does not exist`, isThrottled: false };
      case 404:
        return { statusText: 'Not Found', message: `No person hrn:hrs:persons:${buid} to update`, isThrottled: false };
      case 429:
        return { statusText: 'Too Many Requests', message: `Rate limit exceeded while updating ${buid}; retried`, isThrottled: true };
      default:
        return { statusText: 'Internal Server Error', message: `Huron returned an unexpected error for ${buid}`, incidentId: `INC-${String(seed % 1_000_000).padStart(6, '0')}`, isThrottled: false };
    }
  }

  /** Run n, counting back from the newest (0) */
  private static spec(n: number): OfflineRunSpec {
    const nightly = Date.parse(NEWEST_OFFLINE_RUN) - n * DAY;
    const seed = hash('run', n);
    const full = n % 7 === 0;
    const base: OfflineRunSpec = {
      syncRunId: new Date(nightly).toISOString(),
      outcome: 'SUCCEEDED',
      syncPopulation: full ? 'person-full' : 'person-delta',
      totalRecords: full ? FULL_POPULATION : 300 + seed % 600,
      added: 2 + seed % 9,
      updated: 20 + seed % 80,
      // A full sync now and then brings back someone deactivated earlier
      reactivated: full ? seed % 3 : 0,
      deactivated: full ? 1 + seed % 6 : 0,
      errorsByStatus: { 400: seed % 3, 429: (seed >> 3) % 4, 500: (seed >> 5) % 2 },
      dryRun: false,
      bulkReset: false,
      durationMinutes: full ? 38 + seed % 15 : 6 + seed % 6,
      // The nightly runs are the schedule's; the oldest are from before who started a run was recorded
      startedBy: n < OfflineRunCatalog.STARTED_BY_RECORDED_FOR ? RunStarter.SCHEDULE : undefined
    };
    const spec: OfflineRunSpec = { ...base, ...OfflineRunCatalog.specialCase(n, base, seed) };
    if (spec.deletion === undefined && ['SUCCEEDED', 'CHUNKS_FAILED', 'FAILED', 'POST_PROCESSING_FAILED'].includes(spec.outcome)) {
      spec.deletion = OfflineRunCatalog.deletion(spec);
    }
    return spec;
  }

  /** The runs that differ from a nightly run, at fixed positions from the newest */
  private static specialCase(n: number, base: OfflineRunSpec, seed: number): Partial<OfflineRunSpec> {
    const afternoon = (day: number) => new Date(Date.parse(NEWEST_OFFLINE_RUN) - day * DAY + 13 * 60 * MINUTE + 17 * MINUTE).toISOString();
    switch (n) {
      case 0: // The latest run: a full sync with enough errors and changes to need several pages
        return {
          syncPopulation: 'person-full', totalRecords: FULL_POPULATION, added: 130, updated: 240, deactivated: 12,
          errorsByStatus: { 400: 40, 404: 25, 429: 120, 500: 75 }, durationMinutes: 47,
          // The first run under the eligibility rules: some people already in Huron become ineligible
          ineligible: { deactivated: 18, leftOut: 2700 }
        };
      case 1: // Stopped part way, without being marked failed (or still running), started from Bulk sync with 8 processors
        return {
          outcome: 'INCOMPLETE', syncPopulation: 'person-full', totalRecords: FULL_POPULATION, deactivated: 0,
          startedBy: RunStarter.dashboard('jdoe'), processorScalingCapacity: { maxTasks: 8, overridden: true }
        };
      case 2: // Every chunk reported but two failed, and post-processing never started (the 2026-11-30 staging run)
        return {
          outcome: 'STOPPED', syncPopulation: 'person-full', totalRecords: FULL_POPULATION, deactivated: 0,
          processorScalingCapacity: { maxTasks: 10, overridden: true }
        };
      case 3: // A single person, synced from the dashboard in the afternoon
      case 17:
        return {
          syncRunId: afternoon(n), syncPopulation: 'person-delta', buid: buidFor('single', n), totalRecords: 1,
          added: 0, updated: 1, deactivated: 0, errorsByStatus: {}, durationMinutes: 2,
          startedBy: RunStarter.dashboard(n === 3 ? 'jdoe' : 'asmith')
        };
      case 4: // Succeeded, but its current terms took four attempts: the terms endpoint failed three times first
        return { termsFailures: 3 };
      case 5: // Chunking failed, so the run was marked failed and never post-processed
        return { outcome: 'TERMINAL_ERROR', syncPopulation: 'person-full', totalRecords: 0 };
      case 7: // Two chunks failed, and the run was post-processed anyway: their people weren't synced
        return { outcome: 'CHUNKS_FAILED', durationMinutes: 52 };
      case 8: // A dry run: mapped and compared, nothing sent
        return {
          dryRun: true, errorsByStatus: {},
          deletion: { status: 'SKIPPED', reason: 'DELETES_DISABLED', message: 'Dry run: deletions are not applied' }
        };
      case 9: // Every attempt to fetch its current terms failed for an hour, so it took the day before's run's
        return { termsFailures: 14, termsFromPriorRun: true, durationMinutes: 108 };
      case 11: // The post-processor itself failed
        return {
          outcome: 'POST_PROCESSING_FAILED', syncPopulation: 'person-full', totalRecords: FULL_POPULATION,
          deletion: { status: 'FAILED', message: 'Timed out reading the person current-state table' }
        };
      case 14: // Failed: the run was marked failed, so post-processing skipped the deletes
        return {
          outcome: 'FAILED', syncPopulation: 'person-full', totalRecords: FULL_POPULATION, deactivated: 0,
          errorsByStatus: { 500: 18 + seed % 10, 429: 6 },
          deletion: { status: 'SKIPPED', reason: 'TERMINAL_ERROR', message: 'The run is marked failed: deletions skipped' }
        };
      case 20: // A bulk reset: everyone re-sent, from the manual Runner
        return {
          bulkReset: true, syncPopulation: 'person-full', totalRecords: FULL_POPULATION,
          added: 0, updated: FULL_POPULATION - 40, deactivated: 0, durationMinutes: 95, startedBy: RunStarter.RUNNER
        };
      default:
        return {};
    }
  }

  private static deletion(spec: OfflineRunSpec): DeletionOutcome {
    if (spec.syncPopulation === 'person-delta') {
      return { status: 'SKIPPED', reason: 'PERSON_DELTA', message: 'Deletions are detected only in a full sync' };
    }
    return {
      status: 'COMPLETED', deletedCount: spec.deactivated, failedCount: 0, totalProcessed: spec.deactivated,
      message: `Deactivated ${spec.deactivated} people no longer in the source`
    };
  }
}

/**
 * Pages over an in-memory list with offset cursors that, like RunReporting's, only continue the listing
 * they came from: the cursor carries the query it belongs to, and any other is an INVALID_CURSOR.
 */
export class OffsetPager {
  constructor(private readonly query: Record<string, string | number | undefined>) {}

  page<T>(items: T[], page: { limit?: number; cursor?: string } = {}): Page<T> {
    const limit = OffsetPager.resolveLimit(page.limit);
    const offset = page.cursor ? this.decode(page.cursor) : 0;
    const next = offset + limit;
    return {
      items: items.slice(offset, next),
      ...(next < items.length ? { cursor: this.encode(next) } : {})
    };
  }

  private encode(offset: number): string {
    return Buffer.from(JSON.stringify({ ...this.query, offset })).toString('base64url');
  }

  private decode(cursor: string): number {
    let key: any;
    try {
      key = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8'));
    } catch {
      throw new ReportingError('INVALID_CURSOR', 'cursor is not valid');
    }
    if (!key || typeof key !== 'object' || !Number.isInteger(key.offset) || key.offset < 0) {
      throw new ReportingError('INVALID_CURSOR', 'cursor is not valid');
    }
    for (const [name, value] of Object.entries(this.query)) {
      if (key[name] !== value) {
        throw new ReportingError('INVALID_CURSOR', 'cursor does not belong to this query');
      }
    }
    return key.offset;
  }

  private static resolveLimit(limit?: number): number {
    if (limit === undefined) return DEFAULT_PAGE_LIMIT;
    if (!Number.isInteger(limit) || limit < 1 || limit > MAX_PAGE_LIMIT) {
      throw new ReportingError('INVALID_LIMIT', `limit must be an integer from 1 to ${MAX_PAGE_LIMIT}`);
    }
    return limit;
  }
}

export class OfflineRunReportingService implements RunReportingService {
  private readonly catalog: OfflineRunCatalog;

  /** @param storageMode the storage mode to report (default: OFFLINE_STORAGE_MODE, or MOCK_STORAGE_MODE, its name before 2026-11-15; else dynamodb) */
  constructor(storageMode: string | undefined = process.env.OFFLINE_STORAGE_MODE ?? process.env.MOCK_STORAGE_MODE) {
    this.catalog = OfflineRunCatalog.for(OfflineRunReportingService.parseStorageMode(storageMode));
  }

  static parseStorageMode(value?: string): OfflineStorageMode {
    const mode = (value || 'dynamodb').trim().toLowerCase();
    if (!OFFLINE_STORAGE_MODES.includes(mode as OfflineStorageMode)) {
      throw new Error(`OFFLINE_STORAGE_MODE must be one of ${OFFLINE_STORAGE_MODES.join(', ')} (got '${value}')`);
    }
    return mode as OfflineStorageMode;
  }

  getCapabilities(): Capabilities {
    const { storageMode } = this.catalog;
    return { landscape: process.env.LANDSCAPE || LOCAL_LANDSCAPE, storageMode, changesSupported: storageMode === 'dynamodb' };
  }

  async listRuns(): Promise<string[]> {
    return this.catalog.syncRunIds();
  }

  async listRunPage(params: { limit: number; before?: string }): Promise<RunIdPage> {
    return pageOfRunIds(this.catalog.syncRunIds(), params);
  }

  async getRunReport(syncRunId: string): Promise<RunReport | undefined> {
    return this.catalog.report(syncRunId);
  }

  async getRunChunkStatistics(syncRunId: string): Promise<StatisticsItem[]> {
    return this.catalog.chunkStatistics(syncRunId);
  }

  async getRunErrors(syncRunId: string, page: { statusCode?: number; limit?: number; cursor?: string } = {}): Promise<Page<Record<string, any>>> {
    const { statusCode, ...paging } = page;
    return new OffsetPager({ syncRunId, statusCode }).page(this.catalog.errors(syncRunId, statusCode), paging);
  }

  async getRunChanges(syncRunId: string, changeType: ChangeType, page: { limit?: number; cursor?: string } = {}): Promise<Page<PersonHistoryRecord>> {
    if (this.catalog.storageMode !== 'dynamodb') {
      throw new ReportingError('UNSUPPORTED_IN_STORAGE_MODE',
        `Per-person change lists are not recorded in ${this.catalog.storageMode} storage mode`);
    }
    return new OffsetPager({ syncRunId, changeType }).page(this.catalog.changes(syncRunId, changeType), page);
  }
}
