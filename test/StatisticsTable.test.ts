import { mockClient } from 'aws-sdk-client-mock';
import { DynamoDBDocumentClient, GetCommand, QueryCommand, BatchWriteCommand, UpdateCommand, ScanCommand } from '@aws-sdk/lib-dynamodb';
import { MAX_FAILED_CHUNK_ERROR_LENGTH, MAX_FAILED_CHUNKS_LISTED, StatisticsTable, summarizeFailedChunks, sumChunkStatistics } from '../src/dynamodb/StatisticsTable';
import { IContext } from '../context/IContext';
import { StatisticsItem } from '../src/ApiErrorTracking';

const dynamoMock = mockClient(DynamoDBDocumentClient);

describe('StatisticsTable', () => {
  let statisticsTable: StatisticsTable;
  const mockContext = {
    STACK_ID: 'test-stack',
    REGION: 'us-east-1',
    ACCOUNT: '123456789012',
    TAGS: {
      Landscape: 'test',
      Service: 'integration',
      Function: 'person-sync'
    }
  } as unknown as IContext;

  const integrationTimestamp = '2026-05-14T12:00:00.000Z';

  beforeEach(() => {
    dynamoMock.reset();
    statisticsTable = new StatisticsTable(mockContext);
  });

  describe('run summary', () => {
    const chunk = (chunkId: string, overrides: Partial<StatisticsItem> = {}): StatisticsItem => ({
      integrationTimestamp,
      eventType: `STATISTICS-${chunkId}`,
      errorType: 'STATISTICS',
      chunkId,
      startTimestamp: '2026-05-14T12:00:00.000Z',
      endTimestamp: '2026-05-14T12:01:00.000Z',
      chunkCount: 1,
      chunkSize: 200,
      totalRecords: 200,
      sourceDescription: chunkId,
      totalErrors: 0,
      throttleCount: 0,
      errorsByStatus: {},
      ...overrides
    });

    const mockRun = (chunks: StatisticsItem[]) => {
      dynamoMock.on(GetCommand).resolves({ Item: {
        integrationTimestamp, eventType: 'METADATA',
        createdAt: '2026-05-14T11:59:00.000Z', syncPopulation: 'person-full', previousStateSource: 'storage' as const,
        chunkCount: 3, totalRecords: 600
      } });
      dynamoMock.on(QueryCommand).resolves({ Items: chunks });
    };

    it('sums chunk counts and errors and folds in METADATA and the deletion outcome', async () => {
      mockRun([
        chunk('chunk-0000', { successCount: 190, failureCount: 10, addedCount: 5, updatedCount: 185,
          totalErrors: 10, throttleCount: 2, errorsByStatus: { 500: 8, 429: 2 } }),
        chunk('chunk-0001', { successCount: 200, addedCount: 1, updatedCount: 199,
          totalErrors: 1, errorsByStatus: { 500: 1 } })
      ]);
      const deletion = { status: 'COMPLETED' as const, deletedCount: 3, failedCount: 0, totalProcessed: 3, message: 'ok' };

      const summary = await statisticsTable.buildRunSummary(integrationTimestamp, {
        postProcessingSucceeded: true, storageMode: 'dynamodb', dryRun: false, deletion
      });

      expect(summary).toMatchObject({
        syncRunId: integrationTimestamp,
        status: 'SUCCEEDED',
        storageMode: 'dynamodb',
        createdAt: '2026-05-14T11:59:00.000Z',
        syncPopulation: 'person-full',
        previousStateSource: 'storage' as const,
        chunkCount: 3,
        totalRecords: 600,
        chunksReported: 2,
        results: { processed: 400, succeeded: 390, failed: 10, skipped: 0, added: 6, updated: 384, removed: 0 },
        totalErrors: 11,
        throttleCount: 2,
        errorsByStatus: { '500': 9, '429': 2 },
        deletion
      });
    });

    it('leaves previousStateSource out of the summary of a run recorded before it existed (bulkReset / trustPreviousStorage)', async () => {
      dynamoMock.on(GetCommand).resolves({ Item: {
        integrationTimestamp, eventType: 'METADATA', syncPopulation: 'person-full', bulkReset: true, trustPreviousStorage: false
      } });
      dynamoMock.on(QueryCommand).resolves({ Items: [] });
      const summary = await statisticsTable.buildRunSummary(integrationTimestamp, { postProcessingSucceeded: true, dryRun: false });
      expect(summary).not.toHaveProperty('previousStateSource');
      expect(summary).not.toHaveProperty('bulkReset');
    });

    it('is FAILED when deletions were skipped because the run was marked failed', async () => {
      mockRun([]);
      const summary = await statisticsTable.buildRunSummary(integrationTimestamp, {
        postProcessingSucceeded: true, dryRun: false,
        deletion: { status: 'SKIPPED', reason: 'TERMINAL_ERROR', message: 'marked failed' }
      });
      expect(summary.status).toBe('FAILED');
    });

    it("copies who started the run from its flags, keeping only a recognized value", async () => {
      mockRun([]);
      const summary = (startedBy: unknown) => statisticsTable.buildRunSummary(integrationTimestamp, {
        postProcessingSucceeded: true, dryRun: false, startedBy
      });
      expect((await summary({ by: 'dashboard', principal: 'jdoe' })).startedBy).toEqual({ by: 'dashboard', principal: 'jdoe' });
      expect(await summary(undefined)).not.toHaveProperty('startedBy');
      expect(await summary({ by: 'someone' })).not.toHaveProperty('startedBy');
    });

    it("copies the processor maximum the run started with from its flags, keeping only a recognized value", async () => {
      mockRun([]);
      const summary = (processorScalingCapacity: unknown) => statisticsTable.buildRunSummary(integrationTimestamp, {
        postProcessingSucceeded: true, dryRun: false, processorScalingCapacity
      });
      expect((await summary({ maxTasks: 8, overridden: true, extra: 1 })).processorScalingCapacity).toEqual({ maxTasks: 8, overridden: true });
      expect(await summary(undefined)).not.toHaveProperty('processorScalingCapacity');
      expect(await summary({ maxTasks: 0 })).not.toHaveProperty('processorScalingCapacity');
    });

    it('is POST_PROCESSING_FAILED when post-processing failed', async () => {
      mockRun([]);
      const summary = await statisticsTable.buildRunSummary(integrationTimestamp, {
        postProcessingSucceeded: false, dryRun: false
      });
      expect(summary.status).toBe('POST_PROCESSING_FAILED');
    });

    describe('failed chunks', () => {
      const failedChunks = [
        { chunkId: '0100', error: 'terms timeout', failedAt: '2026-05-14T12:05:00.000Z' },
        { chunkId: '0049', error: 'terms timeout' }
      ];

      it('is CHUNKS_FAILED, counting and listing them by chunk, when post-processing ran and some chunks failed', async () => {
        mockRun([]);
        const summary = await statisticsTable.buildRunSummary(integrationTimestamp, {
          postProcessingSucceeded: true, dryRun: false, failedChunks
        });
        expect(summary.status).toBe('CHUNKS_FAILED');
        expect(summary.chunksFailed).toBe(2);
        expect(summary.failedChunks).toEqual([
          { chunkId: '0049', error: 'terms timeout' },
          { chunkId: '0100', error: 'terms timeout', failedAt: '2026-05-14T12:05:00.000Z' }
        ]);
      });

      it('gives way to FAILED and POST_PROCESSING_FAILED', async () => {
        mockRun([]);
        const failedRun = await statisticsTable.buildRunSummary(integrationTimestamp, {
          postProcessingSucceeded: true, dryRun: false, failedChunks,
          deletion: { status: 'SKIPPED', reason: 'TERMINAL_ERROR', message: 'marked failed' }
        });
        const failedPostProcessing = await statisticsTable.buildRunSummary(integrationTimestamp, {
          postProcessingSucceeded: false, dryRun: false, failedChunks
        });
        expect(failedRun.status).toBe('FAILED');
        expect(failedPostProcessing.status).toBe('POST_PROCESSING_FAILED');
        expect(failedPostProcessing.chunksFailed).toBe(2);
      });

      it('is SUCCEEDED with a count of 0 when none failed, and has neither field when they could not be read', async () => {
        mockRun([]);
        const none = await statisticsTable.buildRunSummary(integrationTimestamp, {
          postProcessingSucceeded: true, dryRun: false, failedChunks: []
        });
        const unread = await statisticsTable.buildRunSummary(integrationTimestamp, { postProcessingSucceeded: true, dryRun: false });
        expect(none.status).toBe('SUCCEEDED');
        expect(none.chunksFailed).toBe(0);
        expect(none).not.toHaveProperty('failedChunks');
        expect(unread.status).toBe('SUCCEEDED');
        expect(unread).not.toHaveProperty('chunksFailed');
        expect(unread).not.toHaveProperty('failedChunks');
      });

      it('lists at most MAX_FAILED_CHUNKS_LISTED, each error cut to MAX_FAILED_CHUNK_ERROR_LENGTH, but counts them all', () => {
        const many = Array.from({ length: MAX_FAILED_CHUNKS_LISTED + 5 }, (_, i) => ({
          chunkId: String(i).padStart(4, '0'), error: 'x'.repeat(MAX_FAILED_CHUNK_ERROR_LENGTH + 50)
        }));
        const { chunksFailed, failedChunks: listed } = summarizeFailedChunks(many);
        expect(chunksFailed).toBe(MAX_FAILED_CHUNKS_LISTED + 5);
        expect(listed).toHaveLength(MAX_FAILED_CHUNKS_LISTED);
        expect(listed![0].chunkId).toBe('0000');
        expect(listed![0].error).toHaveLength(MAX_FAILED_CHUNK_ERROR_LENGTH + 3);
      });
    });

    it('writes and reads the summary under the RUN_SUMMARY sort key', async () => {
      dynamoMock.on(BatchWriteCommand).resolves({});
      mockRun([]);
      const summary = await statisticsTable.buildRunSummary(integrationTimestamp, { postProcessingSucceeded: true, dryRun: true });

      await statisticsTable.writeRunSummary(summary);

      const requestItems = Object.values(dynamoMock.commandCalls(BatchWriteCommand)[0].args[0].input.RequestItems!)[0] as any[];
      expect(requestItems[0].PutRequest.Item).toMatchObject({ integrationTimestamp, eventType: 'RUN_SUMMARY', status: 'SUCCEEDED', dryRun: true });

      dynamoMock.on(GetCommand).resolves({ Item: { integrationTimestamp, eventType: 'RUN_SUMMARY', ...summary } });
      expect(await statisticsTable.readRunSummary(integrationTimestamp)).toEqual(summary);
      expect(dynamoMock.commandCalls(GetCommand).at(-1)!.args[0].input.Key).toEqual({ integrationTimestamp, eventType: 'RUN_SUMMARY' });
    });

    it('readRunSummary returns undefined when no summary was written', async () => {
      dynamoMock.on(GetCommand).resolves({ Item: undefined });
      expect(await statisticsTable.readRunSummary(integrationTimestamp)).toBeUndefined();
    });

    it('leaves the latest chunk time out of the summary, which has its own completedAt', async () => {
      mockRun([chunk('chunk-0000')]);
      const summary = await statisticsTable.buildRunSummary(integrationTimestamp, { postProcessingSucceeded: true, dryRun: false });
      expect(summary).not.toHaveProperty('lastChunkAt');
    });

    describe('sumChunkStatistics', () => {
      it('sums the chunks\' counts and errors, and finds the latest chunk end time', () => {
        const totals = sumChunkStatistics([
          chunk('chunk-0001', { successCount: 200, addedCount: 2, updatedCount: 198, removedCount: 0,
            totalErrors: 3, throttleCount: 3, errorsByStatus: { 429: 3 }, endTimestamp: '2026-05-14T12:09:00.000Z' }),
          chunk('chunk-0000', { successCount: 195, failureCount: 4, skippedCount: 1, removedCount: 7,
            totalErrors: 4, errorsByStatus: { 500: 4 }, endTimestamp: '2026-05-14T12:03:00.000Z' })
        ]);
        expect(totals).toEqual({
          chunksReported: 2,
          results: { processed: 400, succeeded: 395, failed: 4, skipped: 1, added: 2, updated: 198, removed: 7 },
          totalErrors: 7,
          throttleCount: 3,
          errorsByStatus: { '429': 3, '500': 4 },
          lastChunkAt: '2026-05-14T12:09:00.000Z'
        });
      });

      it('counts nothing, with no latest chunk time, when no chunk has reported', () => {
        expect(sumChunkStatistics([])).toEqual({
          chunksReported: 0,
          results: { processed: 0, succeeded: 0, failed: 0, skipped: 0, added: 0, updated: 0, removed: 0 },
          totalErrors: 0,
          throttleCount: 0,
          errorsByStatus: {}
        });
      });

      it('sums the ineligible counts of the chunks that reported them', () => {
        const { results } = sumChunkStatistics([
          chunk('chunk-0000', { removedCount: 6, ineligibleCount: 50, ineligibleDeactivatedCount: 5, ineligibleNotInTargetCount: 1,
            ineligibleDeactivationFailedCount: 2, ineligibleLeftOutCount: 42 }),
          chunk('chunk-0001', { ineligibleCount: 10, ineligibleDeactivatedCount: 1, ineligibleNotInTargetCount: 0,
            ineligibleDeactivationFailedCount: 0, ineligibleLeftOutCount: 9 }),
          chunk('chunk-0002')
        ]);
        expect(results.ineligible).toEqual({ ineligible: 60, deactivated: 6, notInTarget: 1, deactivationFailed: 2, leftOut: 51 });
        expect(results.removed).toBe(6);
      });

      it('reports no ineligible figures when no chunk reported them', () => {
        expect(sumChunkStatistics([chunk('chunk-0000'), chunk('chunk-0001')]).results.ineligible).toBeUndefined();
      });

      it('treats counts missing from older chunk items as zero', () => {
        const { results } = sumChunkStatistics([chunk('chunk-0000')]);
        expect(results).toEqual({ processed: 200, succeeded: 0, failed: 0, skipped: 0, added: 0, updated: 0, removed: 0 });
      });
    });
  });

  describe('getRunErrorsPage', () => {
    it('queries one page of ERROR items, optionally for one status code', async () => {
      dynamoMock.on(QueryCommand).resolves({ Items: [{ eventType: 'ERROR:500:t1' }], LastEvaluatedKey: { k: 1 } });

      const page = await statisticsTable.getRunErrorsPage(integrationTimestamp, { limit: 10 });
      await statisticsTable.getRunErrorsPage(integrationTimestamp, { statusCode: 429, limit: 5, startKey: { k: 1 } });

      expect(page).toEqual({ items: [{ eventType: 'ERROR:500:t1' }], lastEvaluatedKey: { k: 1 } });
      const [first, second] = dynamoMock.commandCalls(QueryCommand).map(call => call.args[0].input);
      expect(first).toMatchObject({ Limit: 10, ExpressionAttributeValues: { ':pkValue': integrationTimestamp, ':skPrefix': 'ERROR:' } });
      expect(first.ExclusiveStartKey).toBeUndefined();
      expect(second).toMatchObject({ Limit: 5, ExclusiveStartKey: { k: 1 }, ExpressionAttributeValues: { ':skPrefix': 'ERROR:429:' } });
    });
  });

  describe('getChunkStatistics', () => {
    it('should retrieve chunk-specific statistics', async () => {
      const chunkId = 'chunk-0009';
      const mockChunkStats: StatisticsItem = {
        integrationTimestamp,
        eventType: `STATISTICS-${chunkId}`,
        errorType: 'STATISTICS',
        chunkId,
        startTimestamp: '2026-05-14T12:00:00.000Z',
        endTimestamp: '2026-05-14T12:01:00.000Z',
        chunkCount: 1,
        chunkSize: 1000,
        totalRecords: 1000,
        sourceDescription: chunkId,
        totalErrors: 1,
        throttleCount: 0,
        errorsByStatus: { '500': 1 }
      };

      dynamoMock.on(GetCommand).resolves({ Item: mockChunkStats });

      const result = await statisticsTable.getChunkStatistics(integrationTimestamp, chunkId);

      expect(result).toEqual(mockChunkStats);
      expect(dynamoMock.commandCalls(GetCommand)).toHaveLength(1);
      const call = dynamoMock.commandCalls(GetCommand)[0];
      expect(call.args[0].input.Key).toEqual({
        integrationTimestamp,
        eventType: `STATISTICS-${chunkId}`
      });
    });

    it('should return undefined when chunk statistics do not exist', async () => {
      dynamoMock.on(GetCommand).resolves({ Item: undefined });

      const result = await statisticsTable.getChunkStatistics(integrationTimestamp, 'chunk-9999');

      expect(result).toBeUndefined();
    });
  });

  describe('getAllChunkStatistics', () => {
    it('should retrieve all chunk statistics for an integration run', async () => {
      const mockChunks: StatisticsItem[] = [
        {
          integrationTimestamp,
          eventType: 'STATISTICS-chunk-0000',
          errorType: 'STATISTICS',
          chunkId: 'chunk-0000',
          startTimestamp: '2026-05-14T12:00:00.000Z',
          endTimestamp: '2026-05-14T12:01:00.000Z',
          chunkCount: 1,
          chunkSize: 1000,
          totalRecords: 1000,
          sourceDescription: 'chunk-0000',
          totalErrors: 0,
          throttleCount: 0,
          errorsByStatus: {}
        },
        {
          integrationTimestamp,
          eventType: 'STATISTICS-chunk-0001',
          errorType: 'STATISTICS',
          chunkId: 'chunk-0001',
          startTimestamp: '2026-05-14T12:01:00.000Z',
          endTimestamp: '2026-05-14T12:02:00.000Z',
          chunkCount: 1,
          chunkSize: 1000,
          totalRecords: 1000,
          sourceDescription: 'chunk-0001',
          totalErrors: 2,
          throttleCount: 1,
          errorsByStatus: { '500': 2 }
        },
        {
          integrationTimestamp,
          eventType: 'STATISTICS-chunk-0002',
          errorType: 'STATISTICS',
          chunkId: 'chunk-0002',
          startTimestamp: '2026-05-14T12:02:00.000Z',
          endTimestamp: '2026-05-14T12:03:00.000Z',
          chunkCount: 1,
          chunkSize: 1000,
          totalRecords: 1000,
          sourceDescription: 'chunk-0002',
          totalErrors: 1,
          throttleCount: 0,
          errorsByStatus: { '429': 1 }
        }
      ];

      dynamoMock.on(QueryCommand).resolves({ Items: mockChunks });

      const result = await statisticsTable.getAllChunkStatistics(integrationTimestamp);

      expect(result).toEqual(mockChunks);
      expect(result).toHaveLength(3);
      expect(dynamoMock.commandCalls(QueryCommand)).toHaveLength(1);
      
      const call = dynamoMock.commandCalls(QueryCommand)[0];
      expect(call.args[0].input.KeyConditionExpression).toContain('begins_with');
      expect(call.args[0].input.ExpressionAttributeValues).toEqual({
        ':pkValue': integrationTimestamp,
        ':skPrefix': 'STATISTICS-chunk-'
      });
    });

    it('should return empty array when no chunks exist', async () => {
      dynamoMock.on(QueryCommand).resolves({ Items: [] });

      const result = await statisticsTable.getAllChunkStatistics(integrationTimestamp);

      expect(result).toEqual([]);
      expect(result).toHaveLength(0);
    });

    it('should handle pagination correctly', async () => {
      const mockChunksPage1: StatisticsItem[] = [
        {
          integrationTimestamp,
          eventType: 'STATISTICS-chunk-0000',
          errorType: 'STATISTICS',
          chunkId: 'chunk-0000',
          startTimestamp: '2026-05-14T12:00:00.000Z',
          endTimestamp: '2026-05-14T12:01:00.000Z',
          chunkCount: 1,
          chunkSize: 1000,
          totalRecords: 1000,
          sourceDescription: 'chunk-0000',
          totalErrors: 0,
          throttleCount: 0,
          errorsByStatus: {}
        }
      ];

      const mockChunksPage2: StatisticsItem[] = [
        {
          integrationTimestamp,
          eventType: 'STATISTICS-chunk-0001',
          errorType: 'STATISTICS',
          chunkId: 'chunk-0001',
          startTimestamp: '2026-05-14T12:01:00.000Z',
          endTimestamp: '2026-05-14T12:02:00.000Z',
          chunkCount: 1,
          chunkSize: 1000,
          totalRecords: 1000,
          sourceDescription: 'chunk-0001',
          totalErrors: 1,
          throttleCount: 0,
          errorsByStatus: { '500': 1 }
        }
      ];

      dynamoMock.on(QueryCommand)
        .resolvesOnce({ Items: mockChunksPage1, LastEvaluatedKey: { pk: 'key1' } })
        .resolvesOnce({ Items: mockChunksPage2 });

      const result = await statisticsTable.getAllChunkStatistics(integrationTimestamp);

      expect(result).toHaveLength(2);
      expect(result).toEqual([...mockChunksPage1, ...mockChunksPage2]);
      expect(dynamoMock.commandCalls(QueryCommand)).toHaveLength(2);
    });
  });

  describe('the run-list-index reads', () => {
    const runs = ['2026-05-14T13:00:00.000Z', '2026-05-14T12:00:00.000Z', '2026-05-14T11:00:00.000Z'];
    const keys = (ids: string[]) => ids.map(id => ({ integrationTimestamp: id, eventType: 'RUN', distinctRunId: id, runList: 'RUNS' }));

    it('reads a page of the newest runs by key, one more than asked for to tell whether older ones remain', async () => {
      dynamoMock.on(QueryCommand).resolves({ Items: keys(runs) });

      expect(await statisticsTable.getRunIdsPage({ limit: 2 })).toEqual({ syncRunIds: runs.slice(0, 2), hasOlder: true });
      expect(dynamoMock.commandCalls(QueryCommand)[0].args[0].input).toMatchObject({
        IndexName: 'run-list-index',
        KeyConditionExpression: '#pk = :pkValue',
        ExpressionAttributeNames: { '#pk': 'runList' },
        ExpressionAttributeValues: { ':pkValue': 'RUNS' },
        ScanIndexForward: false,
        Limit: 3
      });
      expect(dynamoMock.commandCalls(ScanCommand)).toHaveLength(0);
    });

    it('reads the runs older than before, and says none older remain when the page is short', async () => {
      dynamoMock.on(QueryCommand).resolves({ Items: keys(runs.slice(1)) });

      expect(await statisticsTable.getRunIdsPage({ limit: 2, before: runs[0] })).toEqual({ syncRunIds: runs.slice(1), hasOlder: false });
      expect(dynamoMock.commandCalls(QueryCommand)[0].args[0].input).toMatchObject({
        KeyConditionExpression: '#pk = :pkValue AND #sk < :skValue',
        ExpressionAttributeNames: { '#pk': 'runList', '#sk': 'distinctRunId' },
        ExpressionAttributeValues: { ':pkValue': 'RUNS', ':skValue': runs[0] }
      });
    });

    it('lists every run oldest first, following the pages', async () => {
      dynamoMock.on(QueryCommand)
        .resolvesOnce({ Items: keys([runs[2]]), LastEvaluatedKey: { k: 1 } })
        .resolvesOnce({ Items: keys([runs[1], runs[0]]) });

      expect(await statisticsTable.getAllRunIds()).toEqual([runs[2], runs[1], runs[0]]);
      const [first, second] = dynamoMock.commandCalls(QueryCommand).map(call => call.args[0].input);
      expect(first.ScanIndexForward).toBeUndefined();
      expect(second.ExclusiveStartKey).toEqual({ k: 1 });
    });
  });

  describe('run marker', () => {
    const runMarker = { integrationTimestamp, eventType: 'RUN', distinctRunId: integrationTimestamp, runList: 'RUNS' };
    const putItems = () => dynamoMock.commandCalls(BatchWriteCommand)
      .flatMap(call => Object.values(call.args[0].input.RequestItems!)[0] as any[])
      .map(request => request.PutRequest?.Item);

    beforeEach(() => {
      dynamoMock.on(BatchWriteCommand).resolves({});
    });

    it('is written by writeFlags', async () => {
      await statisticsTable.writeFlags(integrationTimestamp, { previousStateSource: 'storage' });
      expect(putItems()).toContainEqual(runMarker);
    });

    it('is written by writeTerminalError', async () => {
      await statisticsTable.writeTerminalError(integrationTimestamp, { errorMessage: 'boom' });
      expect(putItems()).toContainEqual(runMarker);
    });

    it('is written by addToMetadataTotals', async () => {
      dynamoMock.on(UpdateCommand).resolves({});
      await statisticsTable.addToMetadataTotals(integrationTimestamp, {
        source: 's', chunkDirectory: 'c', itemsPerChunk: 1, previousStateSource: 'target' as const,
        syncPopulation: 'p', deltaStoragePath: 'd', chunkCountDelta: 1, totalRecordsDelta: 1
      });
      expect(putItems()).toContainEqual(runMarker);
    });

    it('is written by mergeRunFailure', async () => {
      dynamoMock.on(UpdateCommand).resolves({});
      await statisticsTable.mergeRunFailure(integrationTimestamp, {
        source: 's', chunkDirectory: 'c', itemsPerChunk: 1, previousStateSource: 'target' as const,
        syncPopulation: 'p', deltaStoragePath: 'd', runFailureMessage: 'm', runFailureTimestamp: 't'
      });
      expect(putItems()).toContainEqual(runMarker);
    });

    it('is backfilled once per distinct run', async () => {
      const other = '2026-05-15T12:00:00.000Z';
      dynamoMock.on(ScanCommand).resolves({ Items: [
        { integrationTimestamp, eventType: 'FLAGS' },
        { integrationTimestamp, eventType: 'STATISTICS-chunk-0000' },
        { integrationTimestamp: other, eventType: 'METADATA' }
      ] });

      const count = await statisticsTable.backfillRunMarkers();

      expect(count).toBe(2);
      expect(putItems()).toEqual([
        runMarker,
        { integrationTimestamp: other, eventType: 'RUN', distinctRunId: other, runList: 'RUNS' }
      ]);
    });
  });

  describe('claimProcessorBoost', () => {
    it('returns true and writes a PROCESSOR_BOOST_CLAIM record when none exists', async () => {
      dynamoMock.on(UpdateCommand).resolves({});
      dynamoMock.on(BatchWriteCommand).resolves({});

      const won = await statisticsTable.claimProcessorBoost(integrationTimestamp, '840');

      expect(won).toBe(true);
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(1);
      const updateCall = dynamoMock.commandCalls(UpdateCommand)[0];
      expect(updateCall.args[0].input.Key).toEqual({
        integrationTimestamp,
        eventType: 'PROCESSOR_BOOST_CLAIM'
      });
      expect(dynamoMock.commandCalls(BatchWriteCommand)).toHaveLength(1);
      const batchCall = dynamoMock.commandCalls(BatchWriteCommand)[0];
      const requestItems = Object.values(batchCall.args[0].input.RequestItems!)[0] as any[];
      expect(requestItems[0].PutRequest.Item).toMatchObject({
        integrationTimestamp,
        eventType: 'PROCESSOR_BOOST_CLAIM',
        claimedByChunk: '840'
      });
    });

    it('returns false and does not write when a recent claim already exists', async () => {
      const recentClaimedAt = new Date().toISOString();
      dynamoMock.on(UpdateCommand).rejects({ name: 'ConditionalCheckFailedException' });
      dynamoMock.on(GetCommand).resolves({ Item: { integrationTimestamp, eventType: 'PROCESSOR_BOOST_CLAIM', claimedAt: recentClaimedAt } });

      const won = await statisticsTable.claimProcessorBoost(integrationTimestamp);

      expect(won).toBe(false);
      expect(dynamoMock.commandCalls(BatchWriteCommand)).toHaveLength(0);
    });

    it('clears and retries when the existing claim is stale', async () => {
      const staleClaimedAt = new Date(Date.now() - 11 * 60 * 1000).toISOString();
      dynamoMock.on(UpdateCommand)
        .rejectsOnce({ name: 'ConditionalCheckFailedException' }) // initial attempt loses
        .resolvesOnce({}) // unset() clears the stale attribute
        .resolves({}); // retry succeeds
      dynamoMock.on(GetCommand).resolves({ Item: { integrationTimestamp, eventType: 'PROCESSOR_BOOST_CLAIM', claimedAt: staleClaimedAt } });
      dynamoMock.on(BatchWriteCommand).resolves({});

      const won = await statisticsTable.claimProcessorBoost(integrationTimestamp, '840');

      expect(won).toBe(true);
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(3);
    });
  });

  describe('current terms of a run', () => {
    it('claims the fetch on a CURRENT_TERMS_FETCH_CLAIM record, naming the claiming task', async () => {
      dynamoMock.on(UpdateCommand).resolves({});
      dynamoMock.on(BatchWriteCommand).resolves({});

      expect(await statisticsTable.claimCurrentTermsFetch(integrationTimestamp, 'msg-1')).toBe(true);

      expect(dynamoMock.commandCalls(UpdateCommand)[0].args[0].input.Key).toEqual({ integrationTimestamp, eventType: 'CURRENT_TERMS_FETCH_CLAIM' });
      const requestItems = Object.values(dynamoMock.commandCalls(BatchWriteCommand)[0].args[0].input.RequestItems!)[0] as any[];
      expect(requestItems[0].PutRequest.Item).toMatchObject({ eventType: 'CURRENT_TERMS_FETCH_CLAIM', claimedByChunk: 'msg-1' });
    });

    it('leaves a claim held for less than 70 minutes to its winner, which may still be retrying', async () => {
      dynamoMock.on(UpdateCommand).rejects({ name: 'ConditionalCheckFailedException' });
      dynamoMock.on(GetCommand).resolves({ Item: { claimedAt: new Date(Date.now() - 65 * 60 * 1000).toISOString() } });

      expect(await statisticsTable.claimCurrentTermsFetch(integrationTimestamp, 'msg-2')).toBe(false);
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(1);
    });

    it('takes over a claim held for longer than 70 minutes: its winner died', async () => {
      dynamoMock.on(UpdateCommand)
        .rejectsOnce({ name: 'ConditionalCheckFailedException' })
        .resolvesOnce({})
        .resolves({});
      dynamoMock.on(GetCommand).resolves({ Item: { claimedAt: new Date(Date.now() - 71 * 60 * 1000).toISOString() } });
      dynamoMock.on(BatchWriteCommand).resolves({});

      expect(await statisticsTable.claimCurrentTermsFetch(integrationTimestamp, 'msg-2')).toBe(true);
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(3);
    });

    it('writes and reads the terms under CURRENT_TERMS', async () => {
      const currentTerms = { terms: [{ term: '2268' }], fetchedAt: '2026-11-30T06:00:30.000Z', attempts: 2, fetchedBy: 'msg-1' };
      dynamoMock.on(BatchWriteCommand).resolves({});

      await statisticsTable.writeCurrentTerms(integrationTimestamp, currentTerms);

      const requestItems = Object.values(dynamoMock.commandCalls(BatchWriteCommand)[0].args[0].input.RequestItems!)[0] as any[];
      expect(requestItems[0].PutRequest.Item).toEqual({ integrationTimestamp, eventType: 'CURRENT_TERMS', ...currentTerms });

      dynamoMock.on(GetCommand).resolves({ Item: { integrationTimestamp, eventType: 'CURRENT_TERMS', ...currentTerms } });
      expect(await statisticsTable.readCurrentTerms(integrationTimestamp)).toEqual(currentTerms);
      dynamoMock.on(GetCommand).resolves({});
      expect(await statisticsTable.readCurrentTerms(integrationTimestamp)).toBeUndefined();
    });
  });

  describe('releaseProcessorBoostClaim', () => {
    it('deletes the PROCESSOR_BOOST_CLAIM record', async () => {
      dynamoMock.on(BatchWriteCommand).resolves({});

      await statisticsTable.releaseProcessorBoostClaim(integrationTimestamp);

      expect(dynamoMock.commandCalls(BatchWriteCommand)).toHaveLength(1);
      const call = dynamoMock.commandCalls(BatchWriteCommand)[0];
      const requestItems = Object.values(call.args[0].input.RequestItems!)[0] as any[];
      expect(requestItems[0].DeleteRequest.Key).toEqual({
        integrationTimestamp,
        eventType: 'PROCESSOR_BOOST_CLAIM'
      });
    });
  });

  describe('chunk status reads', () => {
    const statuses = [
      { integrationTimestamp, eventType: 'CHUNK_STATUS_0000', chunkId: '0000', status: 'COMPLETED', endTime: '2026-05-14T12:01:00.000Z' },
      { integrationTimestamp, eventType: 'CHUNK_STATUS_0002', chunkId: '0002', status: 'FAILED', endTime: '2026-05-14T12:03:00.000Z', error: 'terms timeout' },
      { integrationTimestamp, eventType: 'CHUNK_STATUS_0001', status: 'FAILED' },
      { integrationTimestamp, eventType: 'CHUNK_STATUS_0003', chunkId: '0003', status: 'COMPLETED' },
      { integrationTimestamp, eventType: 'CHUNK_STATUS_0004', chunkId: '0004', status: 'PROCESSING' }
    ];

    it('getChunkStatusCounts counts completed and failed chunks from one query', async () => {
      dynamoMock.on(QueryCommand).resolves({ Items: statuses });
      expect(await statisticsTable.getChunkStatusCounts(integrationTimestamp)).toEqual({ completed: 2, failed: 2 });
      expect(dynamoMock.commandCalls(QueryCommand)).toHaveLength(1);
    });

    it('getFailedChunks lists the failed chunks by chunk, taking the id from the sort key when chunkId is missing', async () => {
      dynamoMock.on(QueryCommand).resolves({ Items: statuses });
      expect(await statisticsTable.getFailedChunks(integrationTimestamp)).toEqual([
        { chunkId: '0001' },
        { chunkId: '0002', error: 'terms timeout', failedAt: '2026-05-14T12:03:00.000Z' }
      ]);
    });
  });

  describe('claimPostProcessorTrigger', () => {
    it('returns true and writes a POST_PROCESSOR_TRIGGER_CLAIM record when none exists', async () => {
      dynamoMock.on(UpdateCommand).resolves({});
      dynamoMock.on(BatchWriteCommand).resolves({});

      const won = await statisticsTable.claimPostProcessorTrigger(integrationTimestamp, '0029');

      expect(won).toBe(true);
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(1);
      const updateCall = dynamoMock.commandCalls(UpdateCommand)[0];
      expect(updateCall.args[0].input.Key).toEqual({
        integrationTimestamp,
        eventType: 'POST_PROCESSOR_TRIGGER_CLAIM'
      });
      expect(dynamoMock.commandCalls(BatchWriteCommand)).toHaveLength(1);
      const batchCall = dynamoMock.commandCalls(BatchWriteCommand)[0];
      const requestItems = Object.values(batchCall.args[0].input.RequestItems!)[0] as any[];
      expect(requestItems[0].PutRequest.Item).toMatchObject({
        integrationTimestamp,
        eventType: 'POST_PROCESSOR_TRIGGER_CLAIM',
        claimedByChunk: '0029'
      });
    });

    it('returns false and does not write when the post-processor has already been triggered - no retry', async () => {
      dynamoMock.on(UpdateCommand).rejects({ name: 'ConditionalCheckFailedException' });

      const won = await statisticsTable.claimPostProcessorTrigger(integrationTimestamp, '0030');

      expect(won).toBe(false);
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(1);
      expect(dynamoMock.commandCalls(BatchWriteCommand)).toHaveLength(0);
    });

    it('does not write claimedByChunk when not provided', async () => {
      dynamoMock.on(UpdateCommand).resolves({});

      const won = await statisticsTable.claimPostProcessorTrigger(integrationTimestamp);

      expect(won).toBe(true);
      expect(dynamoMock.commandCalls(BatchWriteCommand)).toHaveLength(0);
    });
  });

  describe('claimSingleRequestFetch', () => {
    it('returns true and writes a SINGLE_REQUEST_FETCH_CLAIM record for the first fetch of the run', async () => {
      dynamoMock.on(UpdateCommand).resolves({});
      dynamoMock.on(BatchWriteCommand).resolves({});

      const won = await statisticsTable.claimSingleRequestFetch(integrationTimestamp, '10');

      expect(won).toBe(true);
      const updateCall = dynamoMock.commandCalls(UpdateCommand)[0];
      expect(updateCall.args[0].input.Key).toEqual({ integrationTimestamp, eventType: 'SINGLE_REQUEST_FETCH_CLAIM' });
      expect(updateCall.args[0].input.ConditionExpression).toBe('attribute_not_exists(#attr)');
      const requestItems = Object.values(dynamoMock.commandCalls(BatchWriteCommand)[0].args[0].input.RequestItems!)[0] as any[];
      expect(requestItems[0].PutRequest.Item).toMatchObject({
        integrationTimestamp, eventType: 'SINGLE_REQUEST_FETCH_CLAIM', claimedByChunk: '10'
      });
    });

    it('returns false once the run has made its one fetch, however old the claim (no staleness recovery)', async () => {
      dynamoMock.on(UpdateCommand).rejects({ name: 'ConditionalCheckFailedException' });
      dynamoMock.on(GetCommand).resolves({ Item: { integrationTimestamp, eventType: 'SINGLE_REQUEST_FETCH_CLAIM', claimedAt: '2020-01-01T00:00:00.000Z' } });

      const won = await statisticsTable.claimSingleRequestFetch(integrationTimestamp, '0');

      expect(won).toBe(false);
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(1);
      expect(dynamoMock.commandCalls(BatchWriteCommand)).toHaveLength(0);
    });
  });

  describe('addToMetadataTotals', () => {
    const baseParams = {
      source: 'https://api.example.com/people',
      chunkDirectory: 'chunks/person-full/2026-05-14T12:00:00.000Z',
      itemsPerChunk: 200,
      previousStateSource: 'storage' as const,
      syncPopulation: 'person-full',
      deltaStoragePath: 'deltas/person-full/2026-05-14T12:00:00.000Z',
      chunkCountDelta: 3,
      totalRecordsDelta: 600
    };

    beforeEach(() => {
      dynamoMock.on(BatchWriteCommand).resolves({});
    });

    it('sends an UpdateCommand with SET if_not_exists + ADD and returns the new totals', async () => {
      dynamoMock.on(UpdateCommand).resolves({ Attributes: { chunkCount: 9, totalRecords: 1800 } });

      const result = await statisticsTable.addToMetadataTotals(integrationTimestamp, baseParams);

      expect(result).toEqual({ chunkCount: 9, totalRecords: 1800 });
      expect(dynamoMock.commandCalls(UpdateCommand)).toHaveLength(1);
      const call = dynamoMock.commandCalls(UpdateCommand)[0];
      expect(call.args[0].input.Key).toEqual({ integrationTimestamp, eventType: 'METADATA' });
      expect(call.args[0].input.UpdateExpression).toContain('if_not_exists(#source, :source)');
      expect(call.args[0].input.UpdateExpression).toContain('ADD #chunkCount :chunkCountDelta, #totalRecords :totalRecordsDelta');
      expect(call.args[0].input.ExpressionAttributeValues).toMatchObject({
        ':chunkCountDelta': 3,
        ':totalRecordsDelta': 600
      });
    });

    it('includes target in the SET clause only when provided', async () => {
      dynamoMock.on(UpdateCommand).resolves({ Attributes: { chunkCount: 3, totalRecords: 600 } });

      await statisticsTable.addToMetadataTotals(integrationTimestamp, { ...baseParams, target: 'https://target.example.com/persons' });

      const call = dynamoMock.commandCalls(UpdateCommand)[0];
      expect(call.args[0].input.UpdateExpression).toContain('if_not_exists(#target, :target)');
      expect(call.args[0].input.ExpressionAttributeValues).toMatchObject({ ':target': 'https://target.example.com/persons' });
    });

    it('omits the partialOrEmptyChunkEncountered SET clause when not provided', async () => {
      dynamoMock.on(UpdateCommand).resolves({ Attributes: { chunkCount: 3, totalRecords: 600 } });

      await statisticsTable.addToMetadataTotals(integrationTimestamp, baseParams);

      const call = dynamoMock.commandCalls(UpdateCommand)[0];
      expect(call.args[0].input.UpdateExpression).not.toContain('partialOrEmptyChunkEncountered');
    });

    it('includes the partialOrEmptyChunkEncountered SET clause only when true', async () => {
      dynamoMock.on(UpdateCommand).resolves({ Attributes: { chunkCount: 3, totalRecords: 600 } });

      await statisticsTable.addToMetadataTotals(integrationTimestamp, { ...baseParams, partialOrEmptyChunkEncountered: true });

      const call = dynamoMock.commandCalls(UpdateCommand)[0];
      expect(call.args[0].input.UpdateExpression).toContain('#partialOrEmptyChunkEncountered = :true');
      expect(call.args[0].input.ExpressionAttributeValues).toMatchObject({ ':true': true });
    });

    it('defaults to zero totals if Attributes is missing from the response', async () => {
      dynamoMock.on(UpdateCommand).resolves({});

      const result = await statisticsTable.addToMetadataTotals(integrationTimestamp, baseParams);

      expect(result).toEqual({ chunkCount: 0, totalRecords: 0 });
    });
  });

  describe('mergeRunFailure', () => {
    const params = {
      source: 'https://api.example.com/people',
      chunkDirectory: 'chunks/person-full/2026-05-14T12:00:00.000Z',
      itemsPerChunk: 200,
      previousStateSource: 'storage' as const,
      syncPopulation: 'person-full',
      deltaStoragePath: 'deltas/person-full/2026-05-14T12:00:00.000Z',
      runFailureMessage: 'retries exhausted',
      runFailureTimestamp: '2026-05-14T12:30:00.000Z'
    };

    it('SETs the failure fields on METADATA without touching the totals', async () => {
      dynamoMock.on(UpdateCommand).resolves({});
      dynamoMock.on(BatchWriteCommand).resolves({});

      await statisticsTable.mergeRunFailure(integrationTimestamp, params);

      const updates = dynamoMock.commandCalls(UpdateCommand);
      expect(updates).toHaveLength(1);
      const { Key, UpdateExpression, ExpressionAttributeNames, ExpressionAttributeValues } = updates[0].args[0].input;
      expect(Key).toEqual({ integrationTimestamp, eventType: 'METADATA' });
      expect(UpdateExpression).toContain('#runFailed = :runFailed');
      expect(UpdateExpression).toContain('#runFailureMessage = :runFailureMessage');
      expect(UpdateExpression).toContain('if_not_exists(#source, :source)');
      expect(UpdateExpression).not.toContain('ADD');
      expect(UpdateExpression).not.toContain('chunkCount');
      expect(ExpressionAttributeNames).not.toHaveProperty('#chunkCount');
      expect(ExpressionAttributeValues).toMatchObject({
        ':runFailed': true, ':runFailureMessage': 'retries exhausted', ':runFailureTimestamp': '2026-05-14T12:30:00.000Z'
      });
    });
  });

  describe('TERMINAL_ERROR record', () => {
    it('writes the marker under the TERMINAL_ERROR sort key, not METADATA', async () => {
      dynamoMock.on(BatchWriteCommand).resolves({});

      await statisticsTable.writeTerminalError(integrationTimestamp, {
        eventType: 'METADATA', errorMessage: 'boom', stage: 'chunking'
      });

      const requestItems = dynamoMock.commandCalls(BatchWriteCommand)[0].args[0].input.RequestItems!;
      const item = Object.values(requestItems)[0][0].PutRequest!.Item;
      expect(item).toEqual(expect.objectContaining({
        integrationTimestamp, eventType: 'TERMINAL_ERROR', errorMessage: 'boom', stage: 'chunking'
      }));
    });

    it('reads the marker from the TERMINAL_ERROR sort key', async () => {
      dynamoMock.on(GetCommand).resolves({
        Item: { integrationTimestamp, eventType: 'TERMINAL_ERROR', errorMessage: 'boom' }
      });

      const result = await statisticsTable.readTerminalError(integrationTimestamp);

      expect(result).toEqual({ errorMessage: 'boom' });
      expect(dynamoMock.commandCalls(GetCommand)[0].args[0].input.Key).toEqual({
        integrationTimestamp, eventType: 'TERMINAL_ERROR'
      });
    });

    it('returns undefined when the run was not marked failed', async () => {
      dynamoMock.on(GetCommand).resolves({ Item: undefined });

      expect(await statisticsTable.readTerminalError(integrationTimestamp)).toBeUndefined();
    });
  });
});
