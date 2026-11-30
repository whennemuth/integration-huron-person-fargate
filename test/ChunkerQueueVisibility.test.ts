/**
 * Tests ChunkerQueue.keepMessageVisible(): a chunker task waiting up to an hour for its run's current terms keeps its
 * message hidden from other tasks past the queue's 15-minute visibility timeout.
 */
import { ChangeMessageVisibilityCommand, SQSClient } from '@aws-sdk/client-sqs';
import { mockClient } from 'aws-sdk-client-mock';
import { ChunkerQueue } from '../src/chunking/ChunkerQueue';

const sqsMock = mockClient(SQSClient);
const QueueUrl = 'https://sqs.example.com/queue';
const message = { MessageId: 'msg-1', ReceiptHandle: 'receipt-1' };

describe('ChunkerQueue.keepMessageVisible', () => {
  beforeEach(() => {
    sqsMock.reset();
    jest.useFakeTimers();
    jest.spyOn(console, 'log').mockImplementation(() => undefined);
    jest.spyOn(console, 'warn').mockImplementation(() => undefined);
  });

  afterEach(() => {
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  const queue = () => new ChunkerQueue({ isEcsTask: false, QueueUrl, region: 'us-east-2', landscape: 'dev' } as any);

  it('extends the visibility every 5 minutes, to 15 minutes from then, until stopped', async () => {
    sqsMock.on(ChangeMessageVisibilityCommand).resolves({});
    const stop = queue().keepMessageVisible(message);

    await jest.advanceTimersByTimeAsync(ChunkerQueue.VISIBILITY_HEARTBEAT_MS * 3);
    stop();
    await jest.advanceTimersByTimeAsync(ChunkerQueue.VISIBILITY_HEARTBEAT_MS * 3);

    const calls = sqsMock.commandCalls(ChangeMessageVisibilityCommand);
    expect(calls).toHaveLength(3);
    expect(calls[0].args[0].input).toEqual({ QueueUrl, ReceiptHandle: 'receipt-1', VisibilityTimeout: 900 });
  });

  it('keeps going when an extension fails', async () => {
    sqsMock.on(ChangeMessageVisibilityCommand).rejectsOnce(new Error('throttled')).resolves({});
    const stop = queue().keepMessageVisible(message);

    await jest.advanceTimersByTimeAsync(ChunkerQueue.VISIBILITY_HEARTBEAT_MS * 2);
    stop();

    expect(sqsMock.commandCalls(ChangeMessageVisibilityCommand)).toHaveLength(2);
    expect(console.warn).toHaveBeenCalled();
  });

  it('does nothing without a message to keep (a local run)', async () => {
    const noMessage = queue().keepMessageVisible(undefined);

    await jest.advanceTimersByTimeAsync(ChunkerQueue.VISIBILITY_HEARTBEAT_MS * 2);
    noMessage();

    expect(sqsMock.commandCalls(ChangeMessageVisibilityCommand)).toHaveLength(0);
  });
});
