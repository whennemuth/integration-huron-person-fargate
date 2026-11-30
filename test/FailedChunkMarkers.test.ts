/**
 * Tests for S3 mode's failed chunks (src/post-processing/FailedChunkMarkers.ts): read from the run's
 * _processing_complete markers, which every processor writes, success or failure.
 */
import { GetObjectCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3';
import { mockClient } from 'aws-sdk-client-mock';
import { deltaStoragePathOf, readFailedChunkMarkers } from '../src/post-processing/FailedChunkMarkers';

const s3Mock = mockClient(S3Client);

describe('readFailedChunkMarkers', () => {
  const bucketName = 'chunks-bucket';
  const chunkDirectory = 'chunks/person-full/2026-11-30T06:00:23.881Z';
  const deltaDir = 'deltas/person-full/2026-11-30T06:00:23.881Z';

  const body = (marker: object) => ({ Body: { transformToString: async () => JSON.stringify(marker) } as any });

  beforeEach(() => s3Mock.reset());

  it('maps a chunk directory to its delta directory', () => {
    expect(deltaStoragePathOf(chunkDirectory)).toBe(deltaDir);
  });

  it('returns the failed markers sorted by chunk, ignoring successes and the delta files', async () => {
    s3Mock.on(ListObjectsV2Command).resolves({
      Contents: [
        { Key: `${deltaDir}/chunk-0100_processing_complete.json` },
        { Key: `${deltaDir}/chunk-0000.ndjson` },
        { Key: `${deltaDir}/chunk-0000_processing_complete.json` },
        { Key: `${deltaDir}/chunk-0049_processing_complete.json` }
      ],
      IsTruncated: false
    });
    s3Mock.on(GetObjectCommand, { Key: `${deltaDir}/chunk-0100_processing_complete.json` })
      .resolves(body({ chunkId: '0100', status: 'failed', errorMessage: 'terms timeout', processedAt: '2026-11-30T06:22:20.057Z' }));
    s3Mock.on(GetObjectCommand, { Key: `${deltaDir}/chunk-0000_processing_complete.json` })
      .resolves(body({ chunkId: '0000', status: 'success' }));
    s3Mock.on(GetObjectCommand, { Key: `${deltaDir}/chunk-0049_processing_complete.json` })
      .resolves(body({ status: 'failed' }));

    const failed = await readFailedChunkMarkers({ bucketName, chunkDirectory, s3Client: new S3Client({}) });

    expect(failed).toEqual([
      { chunkId: '0049' },
      { chunkId: '0100', error: 'terms timeout', failedAt: '2026-11-30T06:22:20.057Z' }
    ]);
    expect(s3Mock.commandCalls(ListObjectsV2Command)[0].args[0].input).toMatchObject({ Bucket: bucketName, Prefix: `${deltaDir}/` });
    expect(s3Mock.commandCalls(GetObjectCommand)).toHaveLength(3);
  });

  it('follows the listing across pages', async () => {
    s3Mock.on(ListObjectsV2Command)
      .resolvesOnce({ Contents: [{ Key: `${deltaDir}/chunk-0000_processing_complete.json` }], IsTruncated: true, NextContinuationToken: 'next' })
      .resolvesOnce({ Contents: [{ Key: `${deltaDir}/chunk-0001_processing_complete.json` }], IsTruncated: false });
    s3Mock.on(GetObjectCommand).resolves(body({ status: 'failed' }));

    const failed = await readFailedChunkMarkers({ bucketName, chunkDirectory, s3Client: new S3Client({}) });

    expect(failed.map(({ chunkId }) => chunkId)).toEqual(['0000', '0001']);
    expect(s3Mock.commandCalls(ListObjectsV2Command)[1].args[0].input.ContinuationToken).toBe('next');
  });

  it('returns none when no chunk failed or none has reported', async () => {
    s3Mock.on(ListObjectsV2Command).resolves({ IsTruncated: false });
    expect(await readFailedChunkMarkers({ bucketName, chunkDirectory, s3Client: new S3Client({}) })).toEqual([]);
  });

  it('throws when a marker cannot be read', async () => {
    s3Mock.on(ListObjectsV2Command).resolves({ Contents: [{ Key: `${deltaDir}/chunk-0000_processing_complete.json` }], IsTruncated: false });
    s3Mock.on(GetObjectCommand).rejects(new Error('Access Denied'));
    await expect(readFailedChunkMarkers({ bucketName, chunkDirectory, s3Client: new S3Client({}) })).rejects.toThrow('Access Denied');
  });
});
