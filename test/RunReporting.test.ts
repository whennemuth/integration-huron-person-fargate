import { MetadataForS3 } from '../src/chunking/metadata/MetadataForS3';
import { sumChunkStatistics } from '../src/dynamodb/StatisticsTable';
import { decodeCursor, encodeCursor, isMissingIndexError, pageOfRunIds, ReportingError, RunReporting } from '../src/reporting/RunReporting';

jest.mock('../src/chunking/metadata/MetadataForS3');

describe('RunReporting', () => {
  const syncRunId = '2026-10-01T00:00:00.000Z';
  const chunkDirectory = `chunks/person-full/${syncRunId}`;

  const statisticsTable = () => ({
    getAllRunIds: jest.fn().mockResolvedValue(['a', 'b']),
    getRunIdsPage: jest.fn().mockResolvedValue({ syncRunIds: [], hasOlder: false }),
    readRunSummary: jest.fn().mockResolvedValue(undefined),
    readMetadata: jest.fn().mockResolvedValue(undefined),
    readFlags: jest.fn().mockResolvedValue(undefined),
    readTerminalError: jest.fn().mockResolvedValue(undefined),
    getAllChunkStatistics: jest.fn().mockResolvedValue([]),
    getAllChunkStatuses: jest.fn().mockResolvedValue([]),
    getFailedChunks: jest.fn(async (_syncRunId: string, statuses: any[] = []) => statuses
      .filter(item => item.status === 'FAILED').map(item => ({ chunkId: item.chunkId, error: item.error }))),
    readPostProcessorTriggerClaim: jest.fn().mockResolvedValue(undefined),
    readCurrentTerms: jest.fn().mockResolvedValue(undefined),
    getRunErrorsPage: jest.fn().mockResolvedValue({ items: [] })
  });
  const historyTable = () => ({
    getChangesInSyncRunPage: jest.fn().mockResolvedValue({ items: [] }),
    countChangesInSyncRun: jest.fn().mockResolvedValue(0)
  });

  const reporting = (storageMode: string, stats = statisticsTable(), history: any = historyTable()) => ({
    stats, history,
    reporting: new RunReporting(
      { landscape: 'mock', storageMode, statisticsTableName: 'stats', chunksBucket: 'bucket', region: 'us-east-2' },
      { statisticsTable: stats as any, personHistoryTable: history }
    )
  });

  afterEach(() => jest.clearAllMocks());

  it('reports capabilities per storage mode', () => {
    expect(reporting('dynamodb').reporting.getCapabilities()).toEqual({ landscape: 'mock', storageMode: 'dynamodb', changesSupported: true });
    expect(reporting('s3').reporting.getCapabilities().changesSupported).toBe(false);
  });

  describe('the run list', () => {
    const missingIndex = () => Object.assign(
      new Error('The table does not have the specified index: run-list-index'), { name: 'ValidationException' }
    );

    it('lists runs and pages them by key from the run-list-index', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.getAllRunIds.mockResolvedValue(['a', 'b', 'c']);
      stats.getRunIdsPage.mockResolvedValue({ syncRunIds: ['b'], hasOlder: true });

      expect(await r.listRuns()).toEqual(['a', 'b', 'c']);
      expect(await r.listRunPage({ limit: 1, before: 'c' })).toEqual({ syncRunIds: ['b'], hasOlder: true });
      expect(stats.getRunIdsPage).toHaveBeenCalledWith({ limit: 1, before: 'c' });
    });

    it("says the landscape's pipeline stack needs deploying when its table hasn't got the run-list-index", async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.getAllRunIds.mockRejectedValue(missingIndex());
      stats.getRunIdsPage.mockRejectedValue(missingIndex());

      for (const read of [() => r.listRuns(), () => r.listRunPage({ limit: 2 })]) {
        const failure = read();
        await expect(failure).rejects.toBeInstanceOf(ReportingError);
        await expect(failure).rejects.toMatchObject({
          code: 'RUN_LIST_UNAVAILABLE',
          message: expect.stringContaining("stats has no run-list-index yet: deploy this landscape's pipeline stack, then run the backfill-runs task")
        });
      }
    });

    it('says to try again shortly while the run-list-index is still being built', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.getRunIdsPage.mockRejectedValue(Object.assign(
        new Error('Cannot read from backfilling global secondary index: run-list-index'), { name: 'ValidationException' }
      ));
      await expect(r.listRunPage({ limit: 1 })).rejects.toMatchObject({
        code: 'RUN_LIST_UNAVAILABLE', message: expect.stringContaining('is still being built')
      });
    });

    it('passes any other failure on as it is', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      const throttled = Object.assign(new Error('Rate exceeded'), { name: 'ProvisionedThroughputExceededException' });
      stats.getRunIdsPage.mockRejectedValue(throttled);
      await expect(r.listRunPage({ limit: 1 })).rejects.toBe(throttled);
    });

    it('cuts a page from a full list as a keyed read would', () => {
      const ids = ['a', 'b', 'c', 'd'];
      expect(pageOfRunIds(ids, { limit: 2 })).toEqual({ syncRunIds: ['d', 'c'], hasOlder: true });
      expect(pageOfRunIds(ids, { limit: 2, before: 'c' })).toEqual({ syncRunIds: ['b', 'a'], hasOlder: false });
      expect(pageOfRunIds(ids, { limit: 10 })).toEqual({ syncRunIds: ['d', 'c', 'b', 'a'], hasOlder: false });
      expect(pageOfRunIds(ids, { limit: 1, before: 'a' })).toEqual({ syncRunIds: [], hasOlder: false });
    });

    it('recognizes only the refusals of an index that is missing or still being built', () => {
      expect(isMissingIndexError(missingIndex())).toBe(true);
      // As preview's table answered while the index was being built after the stack update
      expect(isMissingIndexError(Object.assign(
        new Error('Cannot read from backfilling global secondary index: run-list-index'), { name: 'ValidationException' }
      ))).toBe(true);
      expect(isMissingIndexError(Object.assign(new Error('One or more parameter values were invalid'), { name: 'ValidationException' }))).toBe(false);
      expect(isMissingIndexError(new Error('The table does not have the specified index: x'))).toBe(false);
      expect(isMissingIndexError('not an error')).toBe(false);
    });
  });

  describe('getRunReport', () => {
    it('returns the RUN_SUMMARY when the post-processor wrote one', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      const summary = { syncRunId, status: 'SUCCEEDED' };
      stats.readRunSummary.mockResolvedValue(summary);

      expect(await r.getRunReport(syncRunId)).toEqual({ syncRunId, status: 'SUCCEEDED', summary, reactivated: 0 });
      expect(stats.readMetadata).not.toHaveBeenCalled();
    });

    it("counts the run's reactivations from person history, for a summarized run and one without a summary", async () => {
      const { reporting: r, stats, history } = reporting('dynamodb');
      history.countChangesInSyncRun.mockResolvedValue(3);
      stats.readRunSummary.mockResolvedValueOnce({ syncRunId, status: 'SUCCEEDED' });
      expect(await r.getRunReport(syncRunId)).toMatchObject({ status: 'SUCCEEDED', reactivated: 3 });

      stats.readMetadata.mockResolvedValue({ chunkDirectory });
      expect(await r.getRunReport(syncRunId)).toMatchObject({ status: 'INCOMPLETE', reactivated: 3 });
      expect(history.countChangesInSyncRun).toHaveBeenCalledWith(syncRunId, 'REACTIVATED');
    });

    it("still reports the run, without a reactivation count, when person history can't be counted", async () => {
      const { reporting: r, stats, history } = reporting('dynamodb');
      const warn = jest.spyOn(console, 'warn').mockImplementation();
      history.countChangesInSyncRun.mockRejectedValue(new Error('throttled'));
      stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });

      const report = await r.getRunReport(syncRunId);
      expect(report).toMatchObject({ status: 'SUCCEEDED' });
      expect(report).not.toHaveProperty('reactivated');
      warn.mockRestore();
    });

    it('counts no reactivations in S3 mode, which keeps no person history', async () => {
      const { reporting: r, stats, history } = reporting('s3');
      stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });

      expect(await r.getRunReport(syncRunId)).not.toHaveProperty('reactivated');
      expect(history.countChangesInSyncRun).not.toHaveBeenCalled();
    });

    it('is FAILED in DynamoDB mode when the table holds a TERMINAL_ERROR', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.readMetadata.mockResolvedValue({ chunkDirectory });
      stats.readFlags.mockResolvedValue({ bulkReset: false });
      stats.readTerminalError.mockResolvedValue({ errorMessage: 'boom' });

      expect(await r.getRunReport(syncRunId)).toEqual({
        syncRunId, status: 'FAILED', metadata: { chunkDirectory }, flags: { bulkReset: false }, terminalError: { errorMessage: 'boom' },
        progress: sumChunkStatistics([]), chunkOutcomes: { completed: 0, failed: 0, failures: [] }, reactivated: 0
      });
    });

    describe("how the run's current terms were fetched", () => {
      const failedAttempts = [
        { attempt: 1, at: '2026-12-02T10:04:43.000Z', error: 'timeout of 300000ms exceeded' },
        { attempt: 2, at: '2026-12-02T10:10:01.000Z', error: 'The terms response is a gateway error document: status code = 502' }
      ];
      const currentTerms = { terms: [{ term: '2268' }], fetchedAt: '2026-12-02T10:15:30.000Z', attempts: 3, fetchedBy: 'msg-1', failedAttempts };

      it("reports a summarized run's attempts and failures, without the terms (DynamoDB mode)", async () => {
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });
        stats.readCurrentTerms.mockResolvedValue(currentTerms);

        const report = await r.getRunReport(syncRunId);

        expect(stats.readCurrentTerms).toHaveBeenCalledWith(syncRunId);
        expect(report?.termsFetch).toEqual({ fetchedAt: '2026-12-02T10:15:30.000Z', attempts: 3, failedAttempts });
      });

      it("reports an unsummarized run's too", async () => {
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readMetadata.mockResolvedValue({ chunkDirectory });
        stats.readCurrentTerms.mockResolvedValue({ ...currentTerms, attempts: 1, failedAttempts: undefined });

        expect((await r.getRunReport(syncRunId))?.termsFetch).toEqual({ fetchedAt: '2026-12-02T10:15:30.000Z', attempts: 1 });
      });

      it("reports an earlier run's terms taken when every attempt failed", async () => {
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });
        const fromPriorRun = { syncRunId: '2026-12-01T10:00:00.000Z', takenAt: '2026-12-02T11:01:00.000Z' };
        stats.readCurrentTerms.mockResolvedValue({ ...currentTerms, attempts: 14, fetchedAt: '2026-12-01T10:04:00.000Z', fromPriorRun });

        expect((await r.getRunReport(syncRunId))?.termsFetch).toEqual({
          fetchedAt: '2026-12-01T10:04:00.000Z', attempts: 14, failedAttempts, fromPriorRun
        });
      });

      it('reads them from the chunk directory in S3 mode', async () => {
        const readCurrentTerms = jest.fn().mockResolvedValue(currentTerms);
        (MetadataForS3 as unknown as jest.Mock).mockImplementation(() => ({ readCurrentTerms }));
        const { reporting: r, stats } = reporting('s3');
        stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });
        stats.readMetadata.mockResolvedValue({ chunkDirectory });

        expect((await r.getRunReport(syncRunId))?.termsFetch).toMatchObject({ attempts: 3, failedAttempts });
        expect(readCurrentTerms).toHaveBeenCalledWith({ bucketName: 'bucket', chunkDirectory, region: 'us-east-2' });
      });

      it('leaves them out for a run without them, or when they cannot be read', async () => {
        const warn = jest.spyOn(console, 'warn').mockImplementation();
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });
        expect(await r.getRunReport(syncRunId)).not.toHaveProperty('termsFetch');

        stats.readCurrentTerms.mockRejectedValue(new Error('throttled'));
        expect(await r.getRunReport(syncRunId)).toMatchObject({ status: 'SUCCEEDED' });
        expect(warn).toHaveBeenCalled();
        warn.mockRestore();
      });
    });

    describe('chunk outcomes and the post-processor trigger (DynamoDB mode, runs without a summary)', () => {
      const statuses = [
        { chunkId: '0000', status: 'COMPLETED' },
        { chunkId: '0001', status: 'FAILED', error: 'terms timeout' },
        { chunkId: '0002', status: 'COMPLETED' }
      ];

      it('counts completed and failed chunks and lists the failures, from one query', async () => {
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readMetadata.mockResolvedValue({ chunkDirectory, chunkCount: 3, partialOrEmptyChunkEncountered: true });
        stats.getAllChunkStatuses.mockResolvedValue(statuses);

        const report = await r.getRunReport(syncRunId);

        expect(report?.chunkOutcomes).toEqual({ completed: 2, failed: 1, failures: [{ chunkId: '0001', error: 'terms timeout' }] });
        expect(report).not.toHaveProperty('postProcessorTrigger');
        expect(stats.getAllChunkStatuses).toHaveBeenCalledTimes(1);
        expect(stats.getFailedChunks).toHaveBeenCalledWith(syncRunId, statuses);
      });

      it('reports the trigger claim, and when the message was sent', async () => {
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readMetadata.mockResolvedValue({
          chunkDirectory, postProcessorTriggered: true, postProcessorTriggeredAt: '2026-10-01T01:00:01.000Z'
        });
        stats.readPostProcessorTriggerClaim.mockResolvedValue({ claimedAt: '2026-10-01T01:00:00.000Z', claimedByChunk: '0002' });

        expect((await r.getRunReport(syncRunId))?.postProcessorTrigger).toEqual({
          claimedAt: '2026-10-01T01:00:00.000Z', claimedByChunk: '0002', sentAt: '2026-10-01T01:00:01.000Z'
        });
      });

      it('reports a claim whose message was never sent without sentAt', async () => {
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readMetadata.mockResolvedValue({ chunkDirectory });
        stats.readPostProcessorTriggerClaim.mockResolvedValue({ claimedAt: '2026-10-01T01:00:00.000Z', claimedByChunk: '0002' });

        expect((await r.getRunReport(syncRunId))?.postProcessorTrigger).toEqual({
          claimedAt: '2026-10-01T01:00:00.000Z', claimedByChunk: '0002'
        });
      });

      it('leaves both out when they cannot be read, still reporting the run', async () => {
        const { reporting: r, stats } = reporting('dynamodb');
        stats.readMetadata.mockResolvedValue({ chunkDirectory });
        stats.getAllChunkStatuses.mockRejectedValue(new Error('throttled'));
        const warn = jest.spyOn(console, 'warn').mockImplementation(() => undefined);

        const report = await r.getRunReport(syncRunId);

        expect(report?.status).toBe('INCOMPLETE');
        expect(report).not.toHaveProperty('chunkOutcomes');
        expect(warn).toHaveBeenCalled();
        warn.mockRestore();
      });

      it('reads neither for a summarized run, or in S3 mode', async () => {
        const summarized = reporting('dynamodb');
        summarized.stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });
        await summarized.reporting.getRunReport(syncRunId);
        (MetadataForS3 as unknown as jest.Mock).mockImplementation(() => ({ readFlags: jest.fn().mockResolvedValue({}), readTerminalError: jest.fn() }));
        const s3 = reporting('s3');
        s3.stats.readMetadata.mockResolvedValue({ chunkDirectory });

        const s3Report = await s3.reporting.getRunReport(syncRunId);

        expect(summarized.stats.getAllChunkStatuses).not.toHaveBeenCalled();
        expect(s3.stats.getAllChunkStatuses).not.toHaveBeenCalled();
        expect(s3Report).not.toHaveProperty('chunkOutcomes');
      });
    });

    it('is INCOMPLETE when the run has records but neither a summary nor a terminal error', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.readMetadata.mockResolvedValue({ chunkDirectory });

      expect((await r.getRunReport(syncRunId))?.status).toBe('INCOMPLETE');
    });

    it('gives a run without a summary its progress, summed from the chunks reported so far', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.readMetadata.mockResolvedValue({ chunkDirectory, chunkCount: 3 });
      stats.getAllChunkStatistics.mockResolvedValue([
        { totalRecords: 200, successCount: 199, failureCount: 1, addedCount: 50, updatedCount: 149, totalErrors: 1, throttleCount: 0,
          errorsByStatus: { 500: 1 }, endTimestamp: '2026-10-01T00:05:00.000Z' },
        { totalRecords: 200, successCount: 200, addedCount: 10, updatedCount: 190, totalErrors: 0, throttleCount: 0,
          errorsByStatus: {}, endTimestamp: '2026-10-01T00:07:00.000Z' }
      ]);

      const report = await r.getRunReport(syncRunId);

      expect(stats.getAllChunkStatistics).toHaveBeenCalledWith(syncRunId);
      expect(report?.progress).toEqual({
        chunksReported: 2,
        results: { processed: 400, succeeded: 399, failed: 1, skipped: 0, added: 60, updated: 339, removed: 0 },
        totalErrors: 1,
        throttleCount: 0,
        errorsByStatus: { '500': 1 },
        lastChunkAt: '2026-10-01T00:07:00.000Z'
      });
    });

    it('reports a run whose only records are chunk statistics', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.getAllChunkStatistics.mockResolvedValue([{ totalRecords: 200, endTimestamp: '2026-10-01T00:05:00.000Z' }]);

      expect(await r.getRunReport(syncRunId)).toMatchObject({ status: 'INCOMPLETE', progress: { chunksReported: 1 } });
    });

    it('makes no chunk query for a summarized run', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      stats.readRunSummary.mockResolvedValue({ syncRunId, status: 'SUCCEEDED' });

      expect(await r.getRunReport(syncRunId)).not.toHaveProperty('progress');
      expect(stats.getAllChunkStatistics).not.toHaveBeenCalled();
    });

    it('reads flags and the terminal error from S3 files in S3 mode', async () => {
      const readFlags = jest.fn().mockResolvedValue({ bulkReset: true });
      const readTerminalError = jest.fn().mockResolvedValue({ errorMessage: 'boom' });
      (MetadataForS3 as unknown as jest.Mock).mockImplementation(() => ({ readFlags, readTerminalError }));
      const { reporting: r, stats } = reporting('s3');
      stats.readMetadata.mockResolvedValue({ chunkDirectory });

      const report = await r.getRunReport(syncRunId);

      expect(readFlags).toHaveBeenCalledWith({ bucketName: 'bucket', chunkDirectory, region: 'us-east-2' });
      expect(stats.readFlags).not.toHaveBeenCalled();
      expect(report).toMatchObject({ status: 'FAILED', flags: { bulkReset: true } });
    });

    it('returns undefined for a run with no records', async () => {
      expect(await reporting('dynamodb').reporting.getRunReport(syncRunId)).toBeUndefined();
    });
  });

  describe('getRunErrors', () => {
    it('returns a page with an opaque cursor that continues the same listing', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      const lastEvaluatedKey = { integrationTimestamp: syncRunId, eventType: 'ERROR:500:t' };
      stats.getRunErrorsPage.mockResolvedValueOnce({ items: [{ e: 1 }], lastEvaluatedKey });

      const first = await r.getRunErrors(syncRunId, { statusCode: 500, limit: 1 });
      await r.getRunErrors(syncRunId, { statusCode: 500, limit: 1, cursor: first.cursor });

      expect(first.items).toEqual([{ e: 1 }]);
      expect(stats.getRunErrorsPage).toHaveBeenNthCalledWith(1, syncRunId, { statusCode: 500, limit: 1, startKey: undefined });
      expect(stats.getRunErrorsPage).toHaveBeenNthCalledWith(2, syncRunId, { statusCode: 500, limit: 1, startKey: lastEvaluatedKey });
    });

    it('rejects a cursor from another run', async () => {
      const cursor = encodeCursor({ integrationTimestamp: 'other-run', eventType: 'ERROR:500:t' });
      await expect(reporting('dynamodb').reporting.getRunErrors(syncRunId, { cursor }))
        .rejects.toMatchObject({ code: 'INVALID_CURSOR' });
    });

    it.each([0, 501, 2.5])('rejects limit %p', async (limit) => {
      await expect(reporting('dynamodb').reporting.getRunErrors(syncRunId, { limit }))
        .rejects.toMatchObject({ code: 'INVALID_LIMIT' });
    });

    it('defaults the page size', async () => {
      const { reporting: r, stats } = reporting('dynamodb');
      await r.getRunErrors(syncRunId);
      expect(stats.getRunErrorsPage).toHaveBeenCalledWith(syncRunId, expect.objectContaining({ limit: 100 }));
    });
  });

  describe('getRunChanges', () => {
    it('pages through a run\'s changes of one type in DynamoDB mode', async () => {
      const { reporting: r, history } = reporting('dynamodb');
      const lastEvaluatedKey = { personId: 'U1', syncRunId, changeType: 'DELETED' };
      history.getChangesInSyncRunPage.mockResolvedValueOnce({ items: [{ personId: 'U1' }], lastEvaluatedKey });

      const page = await r.getRunChanges(syncRunId, 'DELETED', { limit: 1 });

      expect(page.items).toEqual([{ personId: 'U1' }]);
      expect(decodeCursor(page.cursor!, { syncRunId, changeType: 'DELETED' })).toEqual(lastEvaluatedKey);
    });

    it('rejects a cursor for another change type', async () => {
      const cursor = encodeCursor({ personId: 'U1', syncRunId, changeType: 'NEW' });
      await expect(reporting('dynamodb').reporting.getRunChanges(syncRunId, 'DELETED', { cursor }))
        .rejects.toMatchObject({ code: 'INVALID_CURSOR' });
    });

    it('is unsupported in S3 mode', async () => {
      await expect(reporting('s3').reporting.getRunChanges(syncRunId, 'NEW'))
        .rejects.toEqual(expect.any(ReportingError));
      await expect(reporting('s3').reporting.getRunChanges(syncRunId, 'NEW'))
        .rejects.toMatchObject({ code: 'UNSUPPORTED_IN_STORAGE_MODE' });
    });
  });

  it('rejects a cursor that is not base64url JSON', () => {
    expect(() => decodeCursor('not-a-cursor!!', {})).toThrow(ReportingError);
  });
});
