import { SourceEndpoint, SyncPopulation } from '../../../docker/chunkTypes';
import type { StartedBy } from '../StartedBy';
import type { ProcessorCapacityRecord } from '../ProcessorCapacityRecord';
import type { PreviousStateSource } from '../PreviousStateSource';

/**
 * Flags configuration for chunking pipeline.
 * 
 * These flags control sync behavior and are written early (before chunking starts)
 * so processors can read them immediately.
 *
 * Runs recorded before previousStateSource existed have bulkReset and trustPreviousStorage instead. The pipeline no
 * longer reads them (src/chunking/PreviousStateSource.ts refuses them); only Run history does, to show old runs.
 */
export type Flags = {
  /** Where the run's previous state comes from: `storage`, or `target` (a bulk reset, or a run with no baseline) */
  previousStateSource: PreviousStateSource;
  syncPopulation: SyncPopulation;
  runFailed?: boolean;
  runFailureMessage?: string;
  runFailureTimestamp?: string;
  /**
   * Comma-delimited list of personRecordProcessor Addon enum keys (see
   * src/processing/addon/AbstractAddonPersonProcessor.ts) to activate for this run, e.g.
   * 'ORG_COMPARISON_LOGGING' or 'ORG_COMPARISON_LOGGING,SOME_OTHER_ADDON'. Propagated
   * from the Runner/EventBridge schedule through to processor tasks via this Flags record
   * (not baked into task definition environment variables), so it can be changed per-run
   * without a stack redeploy.
   */
  personRecordProcessorAddons?: string;
  /**
   * Terms data source endpoint for this run, overriding the config's dataSource.terms baseUrl and
   * fetchPath (not its apiKey) in the processor tasks. Set only when the source is the source
   * simulator, so a simulated run also gets simulated terms. Absent otherwise, including hybrid runs
   * (real source -> mock target), which use the configured terms endpoint.
   */
  termsEndpoint?: SourceEndpoint;
  /**
   * Who or what started the run (src/chunking/StartedBy.ts): the dashboard (with the signed-in user's buPrincipal),
   * the schedule or the manual Runner. Absent for runs started before it was recorded, and for the S3 file drop.
   * Copied into the run's summary by the post-processor, for Run history's "Started by".
   */
  startedBy?: StartedBy;
  /**
   * The processor service's maximum tasks the run started with (src/chunking/ProcessorCapacityRecord.ts): its own
   * override, or the landscape's maxScalingCapacity. Copied into the run's summary by the post-processor, for Run
   * history. Absent when its start didn't set one, and for runs from before it was recorded.
   */
  processorScalingCapacity?: ProcessorCapacityRecord;
  [key: string]: any; // Allow additional fields for flexibility
}

/**
 * Core metadata fields shared between input parameters and stored metadata.
 * These fields are always present when writing and expected when reading properly formed metadata.
 */
type CoreMetadataFields = Flags & {
  source: string;
  target?: string;
  chunkDirectory: string;
  itemsPerChunk: number;
};

/**
 * Stored metadata format - what gets persisted to storage.
 * This is the canonical definition used throughout the codebase.
 * 
 * Aggregate fields usage:
 * - chunkCount: REQUIRED by post-processor for completion validation (ensures all expected chunks are processed)
 * - totalRecords: Used for statistics and audit trail
 * - chunkKeys: Used for debugging and audit trail (not used by post-processor for validation)
 */
export type ChunkMetadata = CoreMetadataFields & {
  deltaStoragePath: string;
  createdAt: string;
  chunkCount?: number;
  totalRecords?: number;
  chunkKeys?: string[];
  /** True once any parallel chunker task has detected the end of the source records - an empty batch, or (only if STOP_AT_FIRST_PARTIAL=true) a smaller-than-requested batch (the name predates that distinction). The source queue only depletes, never refills, so this is a reliable "nothing meaningful left" signal for later/other tasks, regardless of which task set it. The sole completion signal (isAlreadyFinished(), post-processor-trigger gate, chain-stop). */
  partialOrEmptyChunkEncountered?: boolean;
};

/**
 * Input parameters for writing metadata.
 * Extends core fields with write-specific operational parameters.
 * 
 * Aggregate values usage:
 * - chunkCount: Should be provided for post-processor completion validation
 * - totalRecords: Optional, used for statistics and audit trail
 * - chunkKeys: Optional, used for debugging and audit trail
 */
export type WriteMetadataParams = CoreMetadataFields & {
  bucketName?: string;
  dryRun?: boolean;
  replace?: boolean; // Whether to replace existing metadata file if it exists (default: false)
  region?: string;
  chunkCount?: number;
  totalRecords?: number;
  chunkKeys?: string[];
};

/**
 * Parameters for reading metadata
 */
export interface ReadMetadataParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
}

/**
 * Parameters for writing flags
 */
export type WriteFlagsParams = Flags & {
  bucketName?: string;
  chunkDirectory: string;
  dryRun?: boolean;
  replace?: boolean; // Whether to replace existing flags file if it exists (default: false)
  region?: string;
};

/**
 * Parameters for reading flags
 */
export interface ReadFlagsParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
}

/**
 * Parameters for marking a run as failed
 */
export interface MarkRunFailedParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
  errorMessage?: string;
}

/**
 * Parameters for reading terminal error marker
 */
export interface ReadTerminalErrorParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
}

/**
 * Terminal error marker structure
 */
export type TerminalError = {
  stage: 'chunking';
  chunkDirectory: string;
  errorMessage?: string;
  errorTimestamp: string;
};

/**
 * Parameters for claiming/releasing the processor-boost claim (ProcessorServiceBooster).
 * Stored as its own dedicated record - deliberately NOT part of ChunkMetadata/Flags, since
 * both of those have write-once/overwrite semantics on write() that this claim (set, possibly
 * released, and re-claimed during a single run) must not collide with.
 */
export interface ClaimProcessorBoostParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
  /** Identifies which parallel chunker task/offset claimed it, so its log stream can be found later. */
  claimedByChunk?: string;
}

/**
 * Parameters for claiming a run's one fetch of a single-request source (SingleRequestSource.ts). Its own
 * dedicated record (SINGLE_REQUEST_FETCH_CLAIM) for the same reason as ClaimProcessorBoostParams.
 */
export type ClaimSingleRequestFetchParams = ClaimProcessorBoostParams;

/**
 * Parameters for claiming a run's one fetch of its current terms (src/chunking/RunCurrentTerms.ts). Its own dedicated
 * record (CURRENT_TERMS_FETCH_CLAIM) for the same reason as ClaimProcessorBoostParams; claimedByChunk names the
 * chunker task that claimed it.
 */
export type ClaimCurrentTermsFetchParams = ClaimProcessorBoostParams;

/**
 * A run's current terms, fetched once, before any chunk is written, by the chunker task that won the fetch claim, and
 * read by every processor of the run (src/chunking/RunCurrentTerms.ts). The terms are the terms endpoint's records
 * (integration-huron-person's Term), kept as they came.
 */
export type RunCurrentTerms = {
  terms: Record<string, any>[];
  /** When the terms were fetched from the endpoint: for terms taken from a prior run, when that run fetched them */
  fetchedAt: string;
  /** How many attempts the fetch took (with fromPriorRun: how many were made, all of which failed) */
  attempts: number;
  /** The chunker task that fetched them, or took them from a prior run (its queue message id) */
  fetchedBy?: string;
  /**
   * Set when every attempt failed for the whole fetch budget and the run took the terms of a prior run instead
   * (src/chunking/metadata/PriorCurrentTerms.ts): the run that fetched them from the endpoint (followed back through any
   * run that had itself taken them from another), and when they were taken
   */
  fromPriorRun?: { syncRunId: string; takenAt: string };
  /**
   * The attempts that failed before one succeeded, oldest first (at most MAX_RECORDED_TERMS_FAILURES, the latest),
   * for the dashboard: a run that got its terms only after retrying shows it. Absent when the first attempt succeeded,
   * and for runs fetched before 2026-12-02, which recorded only how many attempts it took.
   */
  failedAttempts?: TermsFetchFailure[];
};

/** A prior run's current terms, and the run whose record they were read from */
export type PriorRunCurrentTerms = { syncRunId: string; currentTerms: RunCurrentTerms };

/** Where to look for a prior run's current terms: the run looking (its chunk directory), and how old they may be */
export type ReadPriorCurrentTermsParams = CurrentTermsParams & { maxAgeMs: number };

/** One failed attempt to fetch a run's current terms */
export type TermsFetchFailure = {
  attempt: number;
  /** When it failed */
  at: string;
  /** Its error message, cut to MAX_TERMS_FAILURE_ERROR_CHARS */
  error: string;
};

/** Where a run's current terms are kept: its chunk directory (S3 mode), or its syncRunId derived from it (DynamoDB) */
export interface CurrentTermsParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
}

export type WriteCurrentTermsParams = CurrentTermsParams & { currentTerms: RunCurrentTerms };

/**
 * Parameters for atomically adding this task's own chunkCount/totalRecords contribution to the
 * run's METADATA record. Every parallel chunker task calls this once (partial or full), replacing
 * the old single-writer S3 rescan - see StatisticsTable.addToMetadataTotals for the DynamoDB
 * implementation details.
 */
export interface AccumulateMetadataTotalsParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
  source: string;
  target?: string;
  itemsPerChunk: number;
  previousStateSource: PreviousStateSource;
  syncPopulation: SyncPopulation;
  chunkCountDelta: number;
  totalRecordsDelta: number;
  /** SET only when true (never explicitly cleared back to false) - see partialOrEmptyChunkEncountered on ChunkMetadata. */
  partialOrEmptyChunkEncountered?: boolean;
}

/**
 * The run's failure, merged into its METADATA by recordRunFailure(). The descriptive fields only fill in a record no
 * task has written yet.
 */
export interface RecordRunFailureParams {
  bucketName?: string;
  chunkDirectory: string;
  region?: string;
  source: string;
  target?: string;
  itemsPerChunk: number;
  previousStateSource: PreviousStateSource;
  syncPopulation: SyncPopulation;
  runFailureMessage: string;
  runFailureTimestamp: string;
  dryRun?: boolean;
}


/**
 * IMetadataStorage - Core metadata storage operations interface
 * 
 * Defines truly common metadata operations that both S3 and DynamoDB implementations support.
 * This interface excludes chunk file management operations (listChunkFiles, computeTotalRecords,
 * buildAggregatedMetadata) which are S3-specific concerns handled by ChunkFileManager.
 * 
 * ## Design Rationale
 * 
 * Previously, AbstractMetadata forced both implementations to provide chunk file operations
 * that only made sense for S3. This led to "NOT IMPLEMENTED" errors in MetadataForDynamoDb
 * for operations that required direct filesystem access.
 * 
 * The split recognizes that:
 * - **Metadata Storage**: Storage-agnostic (FLAGS, METADATA, TERMINAL_ERROR records)
 * - **Chunk File Management**: Always S3-based (listing/reading actual chunk files)
 * 
 * Both S3 and DynamoDB modes store chunk files in S3, but only differ in where they
 * store metadata about those chunks.
 * 
 * @see ChunkFileManager for S3 chunk file operations
 * @see MetadataForS3 for S3 implementation
 * @see MetadataForDynamoDb for DynamoDB implementation
 */
export interface IMetadataStorage {
  /**
   * Write chunk metadata to storage.
   * Persists only the run manifest (flags, paths, timestamps).
   * Parameters like chunkCount, totalRecords, chunkKeys are accepted for caller convenience but NOT persisted.
   */
  write(params: WriteMetadataParams): Promise<void>;

  /**
   * Write flags to storage before chunking starts.
   * This file contains the flags processors need (previousStateSource, syncPopulation, ...).
   * Written early so processor tasks can read flags even before chunking completes.
   */
  writeFlags(params: WriteFlagsParams): Promise<void>;

  /**
   * Read chunk metadata from storage.
   */
  read(params: ReadMetadataParams): Promise<Partial<ChunkMetadata>>;

  /**
   * Read flags from storage.
   * Flags file contains the flags processors need (previousStateSource, syncPopulation, ...).
   */
  readFlags(params: ReadFlagsParams): Promise<Partial<Flags>>;

  /**
   * Mark the chunking run as failed.
   * This prevents post-processor orchestration from treating partial chunk output as successful completion.
   */
  markRunFailed(params: MarkRunFailedParams): Promise<void>;

  /**
   * Determine whether the run has been explicitly marked as failed.
   */
  isRunFailed(params: ReadFlagsParams): Promise<boolean>;

  /**
   * Check whether a terminal error marker exists for the run.
   */
  terminalErrorExists(params: ReadTerminalErrorParams): Promise<boolean>;

  /**
   * Read terminal error marker details if present.
   */
  readTerminalError(params: ReadTerminalErrorParams): Promise<TerminalError | undefined>;

  /**
   * Read flags from a chunk file key by deriving the chunk directory.
   * 
   * @param bucketName - S3 bucket name (optional for DynamoDB)
   * @param chunkS3Key - Full S3 key to chunk file (e.g., "chunks/person-full/.../chunk-0000.ndjson")
   * @param region - AWS region
   */
  readFlagsFromChunkKey(
    bucketName: string | undefined,
    chunkS3Key: string,
    region?: string
  ): Promise<Partial<Flags>>;

  /**
   * Read metadata from a chunk file key by deriving the chunk directory.
   * 
   * @param bucketName - S3 bucket name (optional for DynamoDB)
   * @param chunkS3Key - Full S3 key to chunk file (e.g., "chunks/person-full/.../chunk-0000.ndjson")
   * @param region - AWS region
   */
  readFromChunkKey(
    bucketName: string | undefined,
    chunkS3Key: string,
    region?: string
  ): Promise<Partial<ChunkMetadata>>;

  /**
   * Attempt to claim the exclusive right to perform the processor-boost check/delay/scale-up
   * for this run. Returns true if this call won the claim (no prior claim existed), false if
   * another task already holds it.
   */
  claimProcessorBoost(params: ClaimProcessorBoostParams): Promise<boolean>;

  /**
   * Release a previously-won processor-boost claim (e.g. after a failed/abandoned attempt),
   * allowing another task to win it later.
   */
  releaseProcessorBoostClaim(params: ClaimProcessorBoostParams): Promise<void>;

  /**
   * Attempt to claim the run's one fetch of a single-request source (a person by BUID; see
   * SingleRequestSource.ts). Returns true if this call won (fetch the source), false if another task
   * already made the run's one fetch. First writer wins, never released.
   */
  claimSingleRequestFetch(params: ClaimSingleRequestFetchParams): Promise<boolean>;

  /**
   * Attempt to claim the run's one fetch of its current terms. Returns true if this call won (fetch them), false if
   * another task holds the claim. A claim older than the fetch can take is taken over (its winner died).
   */
  claimCurrentTermsFetch(params: ClaimCurrentTermsFetchParams): Promise<boolean>;

  /** Write the run's current terms (DynamoDB: CURRENT_TERMS in the statistics table; S3: _current_terms.json) */
  writeCurrentTerms(params: WriteCurrentTermsParams): Promise<void>;

  /** The run's current terms, or undefined if they haven't been fetched (or the run predates them) */
  readCurrentTerms(params: CurrentTermsParams): Promise<RunCurrentTerms | undefined>;

  /**
   * The most recent earlier run's usable current terms, fetched from the endpoint within maxAgeMs, or undefined: a
   * run's fallback when its own fetch fails (findPriorCurrentTerms(), over the statistics table's run-list-index)
   */
  readPriorCurrentTerms(params: ReadPriorCurrentTermsParams): Promise<PriorRunCurrentTerms | undefined>;

  /**
   * Atomically add this task's own chunkCount/totalRecords contribution to the run's METADATA
   * record, creating it (with one-time descriptive fields) on first contribution.
   */
  accumulateMetadataTotals(params: AccumulateMetadataTotalsParams): Promise<{ chunkCount: number; totalRecords: number }>;

  /**
   * Merge the run's failure (runFailed, runFailureMessage, runFailureTimestamp) into its METADATA record, keeping
   * everything already there (the run totals accumulateMetadataTotals() built, partialOrEmptyChunkEncountered), and
   * creating the record if no task has written it yet. Diagnostic only: the TERMINAL_ERROR marker (markRunFailed())
   * is what stops the run.
   */
  recordRunFailure(params: RecordRunFailureParams): Promise<void>;
}
