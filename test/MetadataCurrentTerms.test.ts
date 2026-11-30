/**
 * Tests where S3 mode keeps a run's current terms (MetadataForS3): _current_terms.json in the run's chunk directory.
 * DynamoDB mode keeps them in the statistics table (StatisticsTable tests).
 */
import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { mockClient } from 'aws-sdk-client-mock';
import { Config } from 'integration-huron-person';
import { MetadataForS3 } from '../src/chunking/metadata/MetadataForS3';

const s3Mock = mockClient(S3Client);

describe("MetadataForS3: a run's current terms", () => {
  const params = { bucketName: 'chunks', chunkDirectory: 'chunks/person-full/2026-11-30T06:00:23.881Z', region: 'us-east-2' };
  const currentTerms = { terms: [{ term: '2268' }], fetchedAt: '2026-11-30T06:00:30.000Z', attempts: 1, fetchedBy: 'msg-1' };
  const metadata = () => new MetadataForS3({ config: {} as Config, statisticsTableName: 'stats' });

  beforeEach(() => s3Mock.reset());

  it('writes them to _current_terms.json in the chunk directory', async () => {
    s3Mock.on(PutObjectCommand).resolves({});

    await metadata().writeCurrentTerms({ ...params, currentTerms });

    expect(s3Mock.commandCalls(PutObjectCommand)[0].args[0].input).toMatchObject({
      Bucket: 'chunks', Key: `${params.chunkDirectory}/_current_terms.json`, Body: JSON.stringify(currentTerms)
    });
  });

  it('reads them back, or undefined when the run has none', async () => {
    s3Mock.on(GetObjectCommand).resolvesOnce({ Body: { transformToString: async () => JSON.stringify(currentTerms) } as any });
    expect(await metadata().readCurrentTerms(params)).toEqual(currentTerms);

    s3Mock.on(GetObjectCommand).rejects(Object.assign(new Error('missing'), { name: 'NoSuchKey' }));
    expect(await metadata().readCurrentTerms(params)).toBeUndefined();
  });

  it('throws any other read failure', async () => {
    s3Mock.on(GetObjectCommand).rejects(Object.assign(new Error('Access Denied'), { name: 'AccessDenied' }));
    await expect(metadata().readCurrentTerms(params)).rejects.toThrow('Access Denied');
  });
});
