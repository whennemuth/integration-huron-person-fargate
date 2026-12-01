/**
 * Tests for the end of a run's processing in DynamoDB mode (src/processing/RunCompletion.ts): the post-processor is
 * triggered once every chunk has reported, whatever its outcome, exactly once, and never for a run marked failed.
 */
import { RunCompletionTable, SendPostProcessorTrigger, triggerPostProcessorIfRunComplete } from '../src/processing/RunCompletion';

const syncRunId = '2026-11-30T06:00:23.881Z';
const chunkDirectory = `chunks/person-full/${syncRunId}`;
const bucketName = 'chunks-bucket';

const table = (state: {
  completed: number;
  failed: number;
  metadata?: Record<string, any>;
  terminalError?: Record<string, any>;
  claimWon?: boolean;
}): jest.Mocked<RunCompletionTable> => ({
  getChunkStatusCounts: jest.fn(async (_syncRunId: string) => ({ completed: state.completed, failed: state.failed })),
  readMetadata: jest.fn(async (_syncRunId: string) => state.metadata),
  readTerminalError: jest.fn(async (_syncRunId: string) => state.terminalError),
  claimPostProcessorTrigger: jest.fn(async (_syncRunId: string, _claimedByChunk?: string) => state.claimWon ?? true),
  updateMetadata: jest.fn(async (_syncRunId: string, _fields: Record<string, any>) => undefined)
});

const finishedMetadata = { chunkCount: 738, partialOrEmptyChunkEncountered: true, createdAt: '2026-11-30T06:04:41.848Z' };

describe('triggerPostProcessorIfRunComplete', () => {
  let send: jest.MockedFunction<SendPostProcessorTrigger>;

  beforeEach(() => {
    send = jest.fn(async (_trigger) => true);
    jest.spyOn(console, 'log').mockImplementation(() => undefined);
    jest.spyOn(console, 'error').mockImplementation(() => undefined);
  });

  afterEach(() => jest.restoreAllMocks());

  const check = (t: RunCompletionTable, chunkId = '0100') =>
    triggerPostProcessorIfRunComplete({ table: t, syncRunId, chunkId, chunkDirectory, bucketName, send });

  it('triggers when the last chunk to report failed (the 2026-11-30 staging run: 733 completed, 5 failed)', async () => {
    const t = table({ completed: 733, failed: 5, metadata: finishedMetadata });

    const outcome = await check(t);

    expect(outcome).toEqual({ kind: 'triggered', reported: 738, chunkCount: 738, failed: 5, sent: true });
    expect(t.claimPostProcessorTrigger).toHaveBeenCalledWith(syncRunId, '0100');
    expect(send).toHaveBeenCalledWith({ chunkDirectory, createdAt: finishedMetadata.createdAt, bucketName });
    expect(t.updateMetadata).toHaveBeenCalledWith(syncRunId, expect.objectContaining({
      postProcessorTriggered: true, postProcessorTriggeredBy: '0100'
    }));
  });

  it('triggers when every chunk completed', async () => {
    const outcome = await check(table({ completed: 738, failed: 0, metadata: finishedMetadata }));
    expect(outcome).toMatchObject({ kind: 'triggered', failed: 0, sent: true });
  });

  it('triggers when more chunks have reported than METADATA counted (it is written late)', async () => {
    const outcome = await check(table({ completed: 740, failed: 0, metadata: finishedMetadata }));
    expect(outcome.kind).toBe('triggered');
  });

  it('waits while chunks have yet to report', async () => {
    const t = table({ completed: 730, failed: 5, metadata: finishedMetadata });
    expect(await check(t)).toEqual({ kind: 'waiting', reported: 735, chunkCount: 738 });
    expect(t.claimPostProcessorTrigger).not.toHaveBeenCalled();
    expect(send).not.toHaveBeenCalled();
  });

  it('waits while the chunker has not found the end of the records, or METADATA is not written', async () => {
    const unfinished = await check(table({ completed: 738, failed: 0, metadata: { chunkCount: 738 } }));
    const noMetadata = await check(table({ completed: 738, failed: 0 }));
    expect(unfinished.kind).toBe('waiting');
    expect(noMetadata).toEqual({ kind: 'waiting', reported: 738, chunkCount: undefined });
    expect(send).not.toHaveBeenCalled();
  });

  it('never triggers a run marked failed, and does not claim the trigger', async () => {
    const t = table({ completed: 733, failed: 5, metadata: finishedMetadata, terminalError: { errorMessage: 'cutoff' } });
    expect((await check(t)).kind).toBe('terminal-error');
    expect(t.claimPostProcessorTrigger).not.toHaveBeenCalled();
    expect(send).not.toHaveBeenCalled();
  });

  it('leaves the trigger to the processor that won the claim', async () => {
    const t = table({ completed: 738, failed: 0, metadata: finishedMetadata, claimWon: false });
    expect((await check(t)).kind).toBe('claimed-elsewhere');
    expect(send).not.toHaveBeenCalled();
    expect(t.updateMetadata).not.toHaveBeenCalled();
  });

  it('does not record the trigger when the message was not sent', async () => {
    send.mockResolvedValue(false);
    const t = table({ completed: 738, failed: 0, metadata: finishedMetadata });
    expect(await check(t)).toMatchObject({ kind: 'triggered', sent: false });
    expect(t.updateMetadata).not.toHaveBeenCalled();
  });

  it('falls back to the syncRunId for createdAt', async () => {
    await check(table({ completed: 2, failed: 0, metadata: { chunkCount: 2, partialOrEmptyChunkEncountered: true } }));
    expect(send).toHaveBeenCalledWith(expect.objectContaining({ createdAt: syncRunId }));
  });
});
