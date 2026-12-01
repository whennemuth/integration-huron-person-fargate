import { GetObjectCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3';
import { FailedChunk } from '../dynamodb/StatisticsTable';

/** A processor's _processing_complete marker (S3 mode), as ProcessorForS3 writes it */
type ProcessingCompleteMarker = {
  chunkId?: string;
  status?: 'success' | 'failed';
  errorMessage?: string;
  processedAt?: string;
};

const MARKER_KEY = /chunk-(\d+)_processing_complete\.json$/;

/** How many markers to read at once */
const READ_CONCURRENCY = 25;

/**
 * The delta directory holding a run's markers: deltas/<population>/<syncRunId> for chunks/<population>/<syncRunId>
 */
export const deltaStoragePathOf = (chunkDirectory: string): string => chunkDirectory.replace(/^chunks\//, 'deltas/');

/**
 * S3 mode's failed chunks: the run's _processing_complete markers whose status is `failed`, sorted by chunk. Every
 * processor writes a marker, success or failure, so a run's markers say which chunks failed. Throws if the markers
 * can't be listed or read.
 */
export const readFailedChunkMarkers = async (params: {
  bucketName: string;
  chunkDirectory: string;
  region?: string;
  s3Client?: S3Client;
}): Promise<FailedChunk[]> => {
  const { bucketName, chunkDirectory, region } = params;
  const s3 = params.s3Client ?? new S3Client({ region });
  const prefix = `${deltaStoragePathOf(chunkDirectory)}/`;

  const markerKeys: string[] = [];
  let continuationToken: string | undefined;
  do {
    const page = await s3.send(new ListObjectsV2Command({ Bucket: bucketName, Prefix: prefix, ContinuationToken: continuationToken }));
    for (const { Key } of page.Contents ?? []) {
      if (Key && MARKER_KEY.test(Key)) {
        markerKeys.push(Key);
      }
    }
    continuationToken = page.IsTruncated ? page.NextContinuationToken : undefined;
  } while (continuationToken);

  const failed: FailedChunk[] = [];
  for (let i = 0; i < markerKeys.length; i += READ_CONCURRENCY) {
    const markers = await Promise.all(markerKeys.slice(i, i + READ_CONCURRENCY).map(async key => {
      const response = await s3.send(new GetObjectCommand({ Bucket: bucketName, Key: key }));
      const marker: ProcessingCompleteMarker = JSON.parse(await response.Body!.transformToString());
      return { key, marker };
    }));
    for (const { key, marker } of markers) {
      if (marker.status === 'failed') {
        failed.push({
          chunkId: marker.chunkId ?? key.match(MARKER_KEY)![1],
          ...(marker.errorMessage ? { error: marker.errorMessage } : {}),
          ...(marker.processedAt ? { failedAt: marker.processedAt } : {})
        });
      }
    }
  }
  return failed.sort((a, b) => a.chunkId.localeCompare(b.chunkId));
};
