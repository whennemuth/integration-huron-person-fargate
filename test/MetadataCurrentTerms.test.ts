/**
 * Tests where S3 mode keeps a run's current terms (MetadataForS3): _current_terms.json in the run's chunk directory.
 * DynamoDB mode keeps them in the statistics table (StatisticsTable tests). And where each mode finds an earlier run's,
 * a failed fetch's fallback (readPriorCurrentTerms(); the search itself: PriorCurrentTerms tests).
 */
import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { mockClient } from 'aws-sdk-client-mock';
import { Config } from 'integration-huron-person';
import { MetadataForS3 } from '../src/chunking/metadata/MetadataForS3';
import { MetadataForDynamoDb } from '../src/chunking/metadata/MetadataForDynamoDb';
import { StatisticsTable } from '../src/dynamodb/StatisticsTable';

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

describe("readPriorCurrentTerms: an earlier run's terms, in each storage mode", () => {
  // Relative to now: an earlier run is taken only if it started within maxAgeMs (plus a margin) of the wall clock
  const thisRun = new Date(Date.now() - 60 * 60_000).toISOString();
  const yesterday = new Date(Date.now() - 25 * 60 * 60_000).toISOString();
  const chunkDirectory = `chunks/person-full/${thisRun}`;
  const priorTerms = {
    terms: [{ term: '2268', academicCareer: 'UGRD', currentInd: 'Y' }],
    fetchedAt: new Date(Date.now() - 60 * 60_000).toISOString(), attempts: 1
  };
  const table = {
    getRunIdsPage: jest.fn().mockResolvedValue({ syncRunIds: [yesterday], hasOlder: false }),
    readCurrentTerms: jest.fn().mockResolvedValue(priorTerms),
    readMetadata: jest.fn().mockResolvedValue({ chunkDirectory: `chunks/person-full/${yesterday}` })
  };

  beforeEach(() => {
    s3Mock.reset();
    jest.spyOn(StatisticsTable, 'fromTableName').mockReturnValue(table as any);
  });

  afterEach(() => jest.restoreAllMocks());

  it("DynamoDB mode: lists runs before this one and reads each one's CURRENT_TERMS", async () => {
    const metadata = new MetadataForDynamoDb({ config: {} as Config, statisticsTableName: 'stats' });

    const prior = await metadata.readPriorCurrentTerms({ chunkDirectory, maxAgeMs: 7 * 86_400_000 });

    expect(prior).toEqual({ syncRunId: yesterday, currentTerms: priorTerms });
    expect(table.getRunIdsPage).toHaveBeenCalledWith(expect.objectContaining({ before: thisRun }));
    expect(table.readCurrentTerms).toHaveBeenCalledWith(yesterday);
  });

  it("S3 mode: reads each earlier run's _current_terms.json from its chunk directory", async () => {
    s3Mock.on(GetObjectCommand).resolves({ Body: { transformToString: async () => JSON.stringify(priorTerms) } as any });
    const metadata = new MetadataForS3({ config: {} as Config, statisticsTableName: 'stats' });

    const prior = await metadata.readPriorCurrentTerms({ bucketName: 'chunks', chunkDirectory, maxAgeMs: 7 * 86_400_000 });

    expect(prior).toEqual({ syncRunId: yesterday, currentTerms: priorTerms });
    expect(table.readMetadata).toHaveBeenCalledWith(yesterday);
    expect(s3Mock.commandCalls(GetObjectCommand)[0].args[0].input).toMatchObject({
      Bucket: 'chunks', Key: `chunks/person-full/${yesterday}/_current_terms.json`
    });
  });
});
