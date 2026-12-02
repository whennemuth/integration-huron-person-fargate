import { Config } from 'integration-huron-person';
import { StatisticsTable } from '../../dynamodb/StatisticsTable';
import {
  IMetadataStorage,
  AccumulateMetadataTotalsParams,
  ChunkMetadata,
  ClaimProcessorBoostParams,
  ClaimSingleRequestFetchParams,
  ClaimCurrentTermsFetchParams,
  CurrentTermsParams,
  PriorRunCurrentTerms,
  ReadPriorCurrentTermsParams,
  RunCurrentTerms,
  WriteCurrentTermsParams,
  Flags,
  MarkRunFailedParams,
  ReadFlagsParams,
  ReadMetadataParams,
  ReadTerminalErrorParams,
  RecordRunFailureParams,
  TerminalError,
  WriteFlagsParams,
  WriteMetadataParams
} from './IMetadataStorage';
import { StandardMetadataUtils, validateMetadata } from './MetadataUtils';
import { findPriorCurrentTerms } from './PriorCurrentTerms';

/**
 * DynamoDB-based metadata management implementation.
 * 
 * Stores metadata as records in StatisticsTable with different eventType values:
 * - eventType="METADATA": Run manifest and configuration
 * - eventType="FLAGS": Sync configuration flags
 * - eventType="TERMINAL_ERROR": Terminal error marker
 * - eventType="PROCESSOR_BOOST_CLAIM": Processor-boost claim (see claimProcessorBoost)
 * - eventType="SINGLE_REQUEST_FETCH_CLAIM": A single-request run's one fetch (see claimSingleRequestFetch)
 * 
 * ## Record Structure
 * All records use:
 * - PK: syncRunId (ISO timestamp extracted from chunkDirectory)
 * - SK: eventType ("METADATA" | "FLAGS" | "TERMINAL_ERROR" | "PROCESSOR_BOOST_CLAIM" | "SINGLE_REQUEST_FETCH_CLAIM")
 * - Additional fields: Varies by eventType
 * 
 * ## Design Notes
 * 
 * Unlike S3 implementation which stores chunk files in the storage system,
 * DynamoDB implementation only stores metadata. The actual chunk files and
 * delta storage still use S3/file system.
 * 
 * For chunk file operations (listChunkFiles, computeTotalRecords, buildAggregatedMetadata),
 * use ChunkFileManager directly. These operations are not part of the metadata storage
 * abstraction because chunk files are always stored in S3 regardless of metadata storage mode.
 * 
 * ## Usage:
 * ```typescript
 * const metadata = new MetadataForDynamoDb({ config, statisticsTableName });
 * await metadata.writeFlags({ chunkDirectory, ...flags });
 * await metadata.write({ chunkDirectory, itemsPerChunk, source, ...flags });
 * 
 * // For chunk file operations:
 * const chunkManager = new ChunkFileManager();
 * const chunkKeys = await chunkManager.listChunkFiles(bucket, chunkDirectory, region);
 * ```
 */
export class MetadataForDynamoDb implements IMetadataStorage {
  protected config: Config;
  private statisticsTable: StatisticsTable;
  private metadataUtils: StandardMetadataUtils;

  constructor(params: { config: Config; statisticsTableName: string; region?: string }) {
    this.config = params.config;
    this.statisticsTable = StatisticsTable.fromTableName(params.statisticsTableName, params.region);
    this.metadataUtils = new StandardMetadataUtils({});
  }

  /**
   * Write chunk metadata to DynamoDB.
   * Creates a record with PK=syncRunId, SK="METADATA".
   */
  public async write(params: WriteMetadataParams): Promise<void> {
    const { 
      chunkDirectory, itemsPerChunk,
      source,
      target,
      previousStateSource,
      syncPopulation,
      runFailed,
      runFailureMessage,
      runFailureTimestamp,
      chunkCount,
      totalRecords,
      chunkKeys,
      dryRun = false,
      replace = false
    } = params;

    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);
    const deltaStoragePath = this.metadataUtils.deriveDeltaStoragePath(chunkDirectory);

    const metadata: ChunkMetadata = {
      itemsPerChunk, source, chunkDirectory,
      deltaStoragePath, previousStateSource, syncPopulation, 
      createdAt: new Date().toISOString()
    };

    // Add optional target field
    if (target) {
      metadata.target = target;
    }
    if (runFailed !== undefined) {
      metadata.runFailed = runFailed;
    }
    if (runFailureMessage !== undefined) {
      metadata.runFailureMessage = runFailureMessage;
    }
    if (runFailureTimestamp !== undefined) {
      metadata.runFailureTimestamp = runFailureTimestamp;
    }

    // Add aggregate data for post-processor completion validation
    if (chunkCount !== undefined) {
      metadata.chunkCount = chunkCount;
    }
    if (totalRecords !== undefined) {
      metadata.totalRecords = totalRecords;
    }
    if (chunkKeys !== undefined) {
      metadata.chunkKeys = chunkKeys;
    }

    if (dryRun) {
      console.log(`[DRY RUN] Would write metadata to DynamoDB:`);
      console.log(`[DRY RUN] syncRunId: ${syncRunId}`);
      console.log(`[DRY RUN] Content: ${JSON.stringify(metadata, null, 2)}`);
      return;
    }

    // Check if metadata already exists (unless replace=true)
    if (!replace) {
      const existing = await this.statisticsTable.readMetadata(syncRunId);
      if (existing) {
        console.warn(`Metadata already exists for syncRunId ${syncRunId}. Skipping write.`);
        return;
      }
    }

    await this.statisticsTable.writeMetadata(syncRunId, metadata);
    console.log(`\n✓ Metadata written to DynamoDB: syncRunId=${syncRunId}`);
  }

  /**
   * Write flags to DynamoDB before chunking starts.
   * Creates a record with PK=syncRunId, SK="FLAGS".
   */
  public async writeFlags(params: WriteFlagsParams): Promise<void> {
    const {
      chunkDirectory,
      previousStateSource,
      syncPopulation,
      runFailed,
      runFailureMessage,
      runFailureTimestamp,
      personRecordProcessorAddons,
      termsEndpoint,
      startedBy,
      processorScalingCapacity,
      dryRun = false,
      replace = false
    } = params;

    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);

    const flags: Flags = {
      previousStateSource,
      syncPopulation
    };

    if (runFailed !== undefined) {
      flags.runFailed = runFailed;
    }
    if (runFailureMessage !== undefined) {
      flags.runFailureMessage = runFailureMessage;
    }
    if (runFailureTimestamp !== undefined) {
      flags.runFailureTimestamp = runFailureTimestamp;
    }
    if (personRecordProcessorAddons !== undefined) {
      flags.personRecordProcessorAddons = personRecordProcessorAddons;
    }
    if (termsEndpoint !== undefined) {
      flags.termsEndpoint = termsEndpoint;
    }
    if (startedBy !== undefined) {
      flags.startedBy = startedBy;
    }
    if (processorScalingCapacity !== undefined) {
      flags.processorScalingCapacity = processorScalingCapacity;
    }

    if (dryRun) {
      console.log(`[DRY RUN] Would write flags to DynamoDB:`);
      console.log(`[DRY RUN] syncRunId: ${syncRunId}`);
      console.log(`[DRY RUN] Content: ${JSON.stringify(flags, null, 2)}`);
      return;
    }

    // Check if flags already exist (unless replace=true)
    if (!replace) {
      const existing = await this.statisticsTable.readFlags(syncRunId);
      if (existing) {
        console.warn(`Flags already exist for syncRunId ${syncRunId}. Skipping write.`);
        return;
      }
    }

    await this.statisticsTable.writeFlags(syncRunId, flags);
    console.log(`✓ Flags written to DynamoDB: syncRunId=${syncRunId}`);
  }

  /**
   * Read chunk metadata from DynamoDB.
   */
  public async read(params: ReadMetadataParams): Promise<Partial<ChunkMetadata>> {
    const { chunkDirectory } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);

    try {
      const metadata = await this.statisticsTable.readMetadata(syncRunId);
      
      if (!metadata) {
        return {};
      }

      console.log(`✓ Metadata loaded: ${JSON.stringify(metadata)}`);
      
      // Log warnings for missing expected fields
      validateMetadata(metadata as ChunkMetadata);
      
      return metadata as Partial<ChunkMetadata>;
    } catch (error: any) {
      console.warn(`Warning: Could not read metadata: ${error.message}`);
      console.warn('Falling back to environment variables for configuration');
      return {};
    }
  }

  /**
   * Read flags from DynamoDB.
   */
  public async readFlags(params: ReadFlagsParams): Promise<Partial<Flags>> {
    const { chunkDirectory } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);

    try {
      console.log(`Reading flags from DynamoDB: syncRunId=${syncRunId}`);
      
      const flags = await this.statisticsTable.readFlags(syncRunId);
      
      if (!flags) {
        console.log(`No flags found for syncRunId ${syncRunId} (chunking may not have started yet)`);
        return {};
      }

      console.log(`✓ Flags loaded: ${JSON.stringify(flags)}`);
      
      return flags as Partial<Flags>;
    } catch (error: any) {
      console.warn(`Warning: Could not read flags: ${error.message}`);
      console.warn('Falling back to environment variables for configuration');
      return {};
    }
  }

  /**
   * Mark the chunking run as failed.
   * Creates a record with PK=syncRunId, SK="TERMINAL_ERROR".
   */
  public async markRunFailed(params: MarkRunFailedParams): Promise<void> {
    const { chunkDirectory, errorMessage } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);

    const marker: TerminalError = {
      stage: 'chunking',
      chunkDirectory,
      errorMessage,
      errorTimestamp: new Date().toISOString()
    };

    await this.statisticsTable.writeTerminalError(syncRunId, marker);

    console.error(`⛔ Terminal error marker written to DynamoDB: syncRunId=${syncRunId}`);
  }

  /**
   * Determine whether the run has been explicitly marked as failed.
   */
  public async isRunFailed(params: ReadFlagsParams): Promise<boolean> {
    const flags = await this.readFlags(params);
    return flags.runFailed === true;
  }

  /**
   * Check whether a terminal error marker exists for the run.
   */
  public async terminalErrorExists(params: ReadTerminalErrorParams): Promise<boolean> {
    const { chunkDirectory } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);

    try {
      const error = await this.readTerminalError(params);
      return error !== undefined;
    } catch (error: any) {
      return false;
    }
  }

  /**
   * Read terminal error marker details if present.
   */
  public async readTerminalError(params: ReadTerminalErrorParams): Promise<TerminalError | undefined> {
    const { chunkDirectory } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);

    try {
      const marker = await this.statisticsTable.readTerminalError(syncRunId);
      return marker ? marker as TerminalError : undefined;
    } catch (error: any) {
      console.warn(`Warning: Could not read terminal error: ${error.message}`);
      return undefined;
    }
  }

  /**
   * Read flags from a chunk file key by deriving the chunk directory
   */
  public async readFlagsFromChunkKey(
    bucketName: string | undefined,
    chunkS3Key: string,
    region?: string
  ): Promise<Partial<Flags>> {
    // Derive chunk directory from chunk key
    // "chunks/person-full/2026-03-03T19:58:41.277Z/chunk-0000.ndjson" 
    // -> "chunks/person-full/2026-03-03T19:58:41.277Z"
    const chunkDirectory = chunkS3Key.substring(0, chunkS3Key.lastIndexOf('/'));
    
    return this.readFlags({ chunkDirectory });
  }

  /**
   * Read metadata from a chunk file key by deriving the chunk directory
   */
  public async readFromChunkKey(
    bucketName: string | undefined,
    chunkS3Key: string,
    region?: string
  ): Promise<Partial<ChunkMetadata>> {
    // Derive chunk directory from chunk key
    // "chunks/person-full/2026-03-03T19:58:41.277Z/chunk-0000.ndjson" 
    // -> "chunks/person-full/2026-03-03T19:58:41.277Z"
    const chunkDirectory = chunkS3Key.substring(0, chunkS3Key.lastIndexOf('/'));
    
    return this.read({ chunkDirectory });
  }

  /**
   * Attempt to claim the processor-boost record for this run.
   */
  public async claimProcessorBoost(params: ClaimProcessorBoostParams): Promise<boolean> {
    const { chunkDirectory, claimedByChunk } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);
    return this.statisticsTable.claimProcessorBoost(syncRunId, claimedByChunk);
  }

  /**
   * Release a previously-won processor-boost claim for this run.
   */
  public async releaseProcessorBoostClaim(params: ClaimProcessorBoostParams): Promise<void> {
    const { chunkDirectory } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);
    await this.statisticsTable.releaseProcessorBoostClaim(syncRunId);
  }

  /**
   * Attempt to claim the run's one fetch of a single-request source.
   */
  /** Claim the run's one fetch of its current terms (CURRENT_TERMS_FETCH_CLAIM in the statistics table) */
  public async claimCurrentTermsFetch(params: ClaimCurrentTermsFetchParams): Promise<boolean> {
    const { chunkDirectory, claimedByChunk } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);
    return this.statisticsTable.claimCurrentTermsFetch(syncRunId, claimedByChunk);
  }

  /** Write the run's current terms (CURRENT_TERMS in the statistics table) */
  public async writeCurrentTerms(params: WriteCurrentTermsParams): Promise<void> {
    const syncRunId = this.metadataUtils.extractSyncRunId(params.chunkDirectory);
    await this.statisticsTable.writeCurrentTerms(syncRunId, params.currentTerms);
  }

  /** The run's current terms (CURRENT_TERMS in the statistics table), or undefined */
  public async readCurrentTerms(params: CurrentTermsParams): Promise<RunCurrentTerms | undefined> {
    const syncRunId = this.metadataUtils.extractSyncRunId(params.chunkDirectory);
    return await this.statisticsTable.readCurrentTerms(syncRunId) as RunCurrentTerms | undefined;
  }

  /** The most recent earlier run's usable current terms within maxAgeMs (their CURRENT_TERMS), or undefined */
  public async readPriorCurrentTerms(params: ReadPriorCurrentTermsParams): Promise<PriorRunCurrentTerms | undefined> {
    const { statisticsTable } = this;
    return findPriorCurrentTerms({
      syncRunId: this.metadataUtils.extractSyncRunId(params.chunkDirectory),
      maxAgeMs: params.maxAgeMs,
      listRuns: page => statisticsTable.getRunIdsPage(page),
      readRunCurrentTerms: async syncRunId => await statisticsTable.readCurrentTerms(syncRunId) as RunCurrentTerms | undefined
    });
  }

  public async claimSingleRequestFetch(params: ClaimSingleRequestFetchParams): Promise<boolean> {
    const { chunkDirectory, claimedByChunk } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);
    return this.statisticsTable.claimSingleRequestFetch(syncRunId, claimedByChunk);
  }

  /**
   * Atomically add this task's own chunkCount/totalRecords contribution to the run's METADATA record.
   */
  public async accumulateMetadataTotals(params: AccumulateMetadataTotalsParams): Promise<{ chunkCount: number; totalRecords: number }> {
    const {
      chunkDirectory, source, target, itemsPerChunk, previousStateSource,
      syncPopulation, chunkCountDelta, totalRecordsDelta, partialOrEmptyChunkEncountered
    } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);
    const deltaStoragePath = this.metadataUtils.deriveDeltaStoragePath(chunkDirectory);
    return this.statisticsTable.addToMetadataTotals(syncRunId, {
      source, target, chunkDirectory, itemsPerChunk, previousStateSource,
      syncPopulation, deltaStoragePath, chunkCountDelta, totalRecordsDelta, partialOrEmptyChunkEncountered
    });
  }

  /**
   * Merge the run's failure into its METADATA record with an UpdateItem, keeping the totals accumulated so far.
   */
  public async recordRunFailure(params: RecordRunFailureParams): Promise<void> {
    const {
      chunkDirectory, source, target, itemsPerChunk, previousStateSource,
      syncPopulation, runFailureMessage, runFailureTimestamp, dryRun = false
    } = params;
    const syncRunId = this.metadataUtils.extractSyncRunId(chunkDirectory);

    if (dryRun) {
      console.log(`[DRY RUN] Would merge run failure into DynamoDB METADATA: syncRunId=${syncRunId}`);
      console.log(`[DRY RUN] Content: ${JSON.stringify({ runFailed: true, runFailureMessage, runFailureTimestamp }, null, 2)}`);
      return;
    }

    const deltaStoragePath = this.metadataUtils.deriveDeltaStoragePath(chunkDirectory);
    await this.statisticsTable.mergeRunFailure(syncRunId, {
      source, target, chunkDirectory, itemsPerChunk, previousStateSource,
      syncPopulation, deltaStoragePath, runFailureMessage, runFailureTimestamp
    });
    console.log(`✓ Run failure merged into DynamoDB METADATA: syncRunId=${syncRunId}`);
  }
}
