// Get the event from raw_S3
// Do validations and get the object key, fileId, albumId, fileName
// Get the file data from dynamoDB
// If file data is found then file is not new it was processed before
// Use headObject to check content type
// If starts with image:
//    i> If file exist in DB return. This will delete the message from the queue
//    ii> Else: Run ffprobe to get the metadata
//    iii> Send message to SQS2
//    iv> Update DB
//    v> Delete message from SQS
// If starts with video:
//    i> Run ffprobe to get the metadata and get (calculate) data from metadata like primary video stream, total duration, segment duration, height, width, target resolutions
//    ii> If file exist get segments status array from the file data earlier got from DB
//    iii> Else: Initialise segments status array for target resolutions with all value 0
//    iv> For each segment and each target resolution (which are not already pushed to SQS2) push message to SQS2
//    v> Delete message from SQS1
//    vi> Update DB (mark it so that if processing fails then we can resume and send segments which are not already pushed)

import { execFileSync } from "child_process";
import type { SQSEvent, S3Event } from "aws-lambda";
import {
  GetObjectCommand,
  S3Client,
  HeadObjectCommand,
} from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs";
import type { FFProbeStream } from "ffprobe";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  UpdateCommand,
} from "@aws-sdk/lib-dynamodb";

const S3_RAW_BUCKET_NAME = process.env.S3_RAW_BUCKET_NAME!;
const SQS2_PROCESSING_QUEUE_URL = process.env.SQS2_PROCESSING_QUEUE_URL!;
const DB_FILES_TABLE_NAME = process.env.DB_FILES_TABLE_NAME!;

const s3 = new S3Client({});
const sqs = new SQSClient({});
const client = new DynamoDBClient({});
const docClient = DynamoDBDocumentClient.from(client);

interface ISQSImageMessageBody {
  type: "image";
  albumId: string;
  fileId: string;
  objectKey: string;
}

interface ISQSVideoMessageBody {
  type: "video";
  albumId: string;
  fileId: string;
  objectKey: string;
  segmentIndex: number;
  segmentStart: number;
  segmentDuration: number;
  totalSegments: number;
  height: number;
  width: number;
  requestedHeight: number;
}

type TResolution = {
  label: string;
  height: number;
};

// 1 - message_generated
// 2 - completely_processed
interface IFileTableItemCommon {
  fileId: string;
  fileName: string;
  albumId: string;
  contentType: string;
  thumbnailKey?: string;
  ownerUserId: string;
  ownerUserName?: string;
  rawFileKey: string;
  rawFileSize: number;
  rawFileHeight: number;
  rawFileWidth: number;
  processingStatus: 1 | 2;
}

// 0 - initialized
// 1 - message_generated
// 2 - ffmpeg_processed
// 3 - __

interface IFileTableItemVideo extends IFileTableItemCommon {
  segmentDuration: number;
  totalSegments: number;
  totalResolutions: number;
  vid1080pKey?: string;
  vid1080pSize?: number;
  total1080pSegmentsStatus?: (0 | 1 | 2)[];
  vid720pKey?: string;
  vid720pSize?: number;
  total720pSegmentsStatus?: (0 | 1 | 2)[];
  vid480pKey?: string;
  vid480pSize?: number;
  total480pSegmentsStatus?: (0 | 1 | 2)[];
}

interface IFileTableItemImage extends IFileTableItemCommon {
  imgJpegKey?: string;
  imgJpegSize?: number;
  imgWebpKey?: string;
  imgWebpSize?: number;
}

export const main = async (event: SQSEvent): Promise<void> => {
  try {
    if (
      !S3_RAW_BUCKET_NAME ||
      !SQS2_PROCESSING_QUEUE_URL ||
      !DB_FILES_TABLE_NAME
    ) {
      throw new Error("Missing environment variables");
    }

    //TODO: Set max batch size to 1 for SQS trigger to ensure only one message is processed at a time
    console.log("Processing event:", event);
    const record = event.Records[0];

    if (!record) {
      throw new Error(
        JSON.stringify({ message: "No records found in event", event }),
      );
    }
    const parsedBody = JSON.parse(record.body);

    if (parsedBody?.Event === "s3:TestEvent") {
      console.log("S3 TestEvent received. Skipping processing.");
      return;
    }

    if (
      !parsedBody?.Records ||
      !Array.isArray(parsedBody.Records) ||
      parsedBody.Records.length === 0
    ) {
      console.warn("Unknown or malformed SQS message, skipping:", parsedBody);
      return;
    }

    const s3Records = (parsedBody as S3Event).Records[0];

    if (!parsedBody || !s3Records) {
      throw new Error(
        JSON.stringify({
          message: "No S3 records found in SQS message",
          event,
        }),
      );
    }

    const allowedEvents = new Set([
      "ObjectCreated:Put",
      "ObjectCreated:Post",
      "ObjectCreated:CompleteMultipartUpload",
    ]);

    if (!allowedEvents.has(s3Records.eventName)) {
      console.log(`Ignoring event: ${s3Records.eventName}`);
      return; //delete the message from the queue by returning without processing
    }

    const objectKey = s3Records.s3.object.key;
    const parts = objectKey.split("/").filter(Boolean);
    const albumId = parts[0];
    const ownerUserId = parts[1];
    const fileId = parts[2];
    const fileName = parts.slice(2).filter(Boolean).join("/");

    if (
      !objectKey ||
      !parts ||
      parts.length < 3 ||
      !albumId ||
      !ownerUserId ||
      !fileId ||
      !fileName
    ) {
      console.warn("Invalid S3 object key format:", objectKey);
      return;
    }

    const getCommand = new GetCommand({
      TableName: DB_FILES_TABLE_NAME,
      Key: {
        fileId: fileId,
      },
    });

    const { Item } = await docClient.send(getCommand);

    const { ContentType } = await s3.send(
      new HeadObjectCommand({
        Bucket: S3_RAW_BUCKET_NAME,
        Key: objectKey,
      }),
    );

    if (!ContentType) {
      throw new Error(
        JSON.stringify({ message: "ContentType not found", event }),
      );
    }

    if (ContentType.startsWith("image/")) {
      // IMAGE PROCESSING
      if (Item) {
        console.log(
          `File with fileId ${fileId} already exists. Skipping image processing.`,
        );
        return;
      }

      const signedUrl = await getSignedUrlHandler(objectKey);
      const metadata = runFFprobe(signedUrl);

      const imageMessageBody: ISQSImageMessageBody = {
        type: "image",
        albumId,
        fileId,
        objectKey,
      };
      const sendMessageCommand = new SendMessageCommand({
        QueueUrl: SQS2_PROCESSING_QUEUE_URL,
        MessageBody: JSON.stringify(imageMessageBody),
      });
      const response = await sqs.send(sendMessageCommand);
      //UPDATE DB
      const imageItem: IFileTableItemImage = {
        fileId,
        fileName,
        albumId,
        contentType: ContentType,
        ownerUserId,
        rawFileKey: objectKey,
        rawFileSize: Number(metadata.format.size),
        rawFileHeight: Number(metadata.streams[0].height),
        rawFileWidth: Number(metadata.streams[0].width),
        processingStatus: 1,
      };
      const putCommand = new PutCommand({
        TableName: DB_FILES_TABLE_NAME,
        Item: imageItem,
      });
      await docClient.send(putCommand);
      console.log("Success, message sent. MessageID:", response.MessageId);
      return;
    } else if (ContentType.startsWith("video/")) {
      // VIDEO PROCESSING
      const signedUrl = await getSignedUrlHandler(objectKey);
      const metadata = runFFprobe(signedUrl);

      const durationRaw = metadata?.format?.duration;
      const duration = durationRaw ? Number(durationRaw) : null;

      if (!duration || duration <= 0) {
        throw new Error(
          JSON.stringify({ message: "Invalid video duration", event }),
        );
      }

      const primaryVideoStream: FFProbeStream | undefined =
        metadata.streams.find(
          (s: FFProbeStream) =>
            s.codec_type === "video" &&
            s.width &&
            s.height &&
            s.avg_frame_rate !== "0/0",
        );

      if (
        !primaryVideoStream ||
        !primaryVideoStream.width ||
        !primaryVideoStream.height
      ) {
        throw new Error(
          JSON.stringify({ message: "No valid video stream found", event }),
        );
      }

      const segmentDuration = calculateSegmentDuration(primaryVideoStream);
      const totalSegments = Math.ceil(duration / segmentDuration);

      const targetResolutions = getTargetResolutions(
        primaryVideoStream.width,
        primaryVideoStream.height,
      );

      // UPDATE DB
      let videoItem: IFileTableItemVideo;

      if (Item) {
        videoItem = Item as IFileTableItemVideo;
        if (!videoItem) {
          throw new Error(
            JSON.stringify({ message: "Invalid video item", event }),
          );
        }
      } else {
        const segmentStatusInitialArray: (0 | 1 | 2)[] = new Array(
          totalSegments,
        ).fill(0);
        videoItem = {
          fileId,
          fileName,
          albumId,
          contentType: ContentType,
          ownerUserId,
          rawFileKey: objectKey,
          rawFileSize: Number(metadata.format.size),
          rawFileHeight: Number(primaryVideoStream.height),
          rawFileWidth: Number(primaryVideoStream.width),
          processingStatus: 1,
          segmentDuration,
          totalSegments,
          totalResolutions: targetResolutions.length,
        };
        if (targetResolutions.length === 3) {
          videoItem.total1080pSegmentsStatus = segmentStatusInitialArray;
          videoItem.total720pSegmentsStatus = segmentStatusInitialArray;
          videoItem.total480pSegmentsStatus = segmentStatusInitialArray;
        } else if (targetResolutions.length === 2) {
          videoItem.total720pSegmentsStatus = segmentStatusInitialArray;
          videoItem.total480pSegmentsStatus = segmentStatusInitialArray;
        } else if (targetResolutions.length === 1) {
          videoItem.total480pSegmentsStatus = segmentStatusInitialArray;
        }
        const putCommand = new PutCommand({
          TableName: DB_FILES_TABLE_NAME,
          Item: videoItem,
        });
        await docClient.send(putCommand);
        console.log("Video item added to DB");
      }

      for (let i = 0; i < totalSegments; i++) {
        const start = i * segmentDuration;
        const remaining = duration - start;

        for (const resolution of targetResolutions) {
          const segmentStatus =
            resolution.height === 1080
              ? videoItem.total1080pSegmentsStatus?.[i]
              : resolution.height === 720
                ? videoItem.total720pSegmentsStatus?.[i]
                : videoItem.total480pSegmentsStatus?.[i];
          if (segmentStatus === undefined) {
            console.log(
              `Segment array missing for height ${resolution.height}, skipping`,
            );
            continue;
          }
          if (segmentStatus > 0) {
            console.log(
              `Segment ${i} with height ${resolution.height} already generated and put in SQS. Skipping.`,
            );
            continue;
          }
          const videoMessageBody: ISQSVideoMessageBody = {
            type: "video",
            albumId,
            fileId,
            objectKey,
            segmentIndex: i,
            segmentStart: start,
            segmentDuration: Math.min(segmentDuration, remaining),
            totalSegments: totalSegments,
            height: primaryVideoStream.height,
            width: primaryVideoStream.width,
            requestedHeight: resolution.height,
          };

          await sqs.send(
            new SendMessageCommand({
              QueueUrl: SQS2_PROCESSING_QUEUE_URL,
              MessageBody: JSON.stringify(videoMessageBody),
            }),
          );

          console.log(
            `Segment ${i} with height ${resolution.height} added to SQS`,
          );

          //Also put in DB
          const updateCommand = new UpdateCommand({
            TableName: DB_FILES_TABLE_NAME,
            Key: { fileId },
            UpdateExpression: `SET #statusArray[${i}] = :value`,
            ExpressionAttributeValues: {
              ":value": 1,
            },
            ExpressionAttributeNames: {
              "#statusArray":
                resolution.height === 1080
                  ? "total1080pSegmentsStatus"
                  : resolution.height === 720
                    ? "total720pSegmentsStatus"
                    : "total480pSegmentsStatus",
            },
          });
          await docClient.send(updateCommand);
          console.log("Segment item added to DB");
        }
      }
      return;
    } else {
      throw new Error(
        JSON.stringify({ message: "Unsupported ContentType", event }),
      );
    }
  } catch (error) {
    console.error("Error processing event:", error, event);
    throw error;
  }
};

const runFFprobe = (signedUrl: string) => {
  const output = execFileSync(
    "/usr/local/bin/ffprobe",
    [
      "-v",
      "error",
      "-show_entries",
      "format=duration,format_name,size",
      "-show_entries",
      "stream=index,codec_type,codec_name,width,height,avg_frame_rate,channels,time_base",
      "-of",
      "json",
      signedUrl,
    ],
    { encoding: "utf-8" },
  );

  return JSON.parse(output);
};

const calculateSegmentDuration = (videoStream: any): number => {
  const codec = videoStream.codec_name;
  const width = videoStream.width;
  const height = videoStream.height;

  let estimatedGop = 2;
  if (codec === "hevc") estimatedGop = 4;
  if (codec === "vp9") estimatedGop = 4;
  if (codec === "av1") estimatedGop = 6;

  const minSegment = estimatedGop / 0.05;

  const pixels = width * height;

  if (pixels >= 3840 * 2160) {
    return Math.max(minSegment, 30);
  }

  return Math.max(minSegment, 60);
};

const getTargetResolutions = (width: number, height: number): TResolution[] => {
  const sourceHeight = Math.min(width, height);

  const targets: TResolution[] = [];

  if (sourceHeight >= 2160) {
    targets.push(
      { label: "1080p", height: 1080 },
      { label: "720p", height: 720 },
      { label: "480p", height: 480 },
    );
  } else if (sourceHeight >= 1080) {
    targets.push(
      { label: "720p", height: 720 },
      { label: "480p", height: 480 },
    );
  } else if (sourceHeight >= 720) {
    targets.push({ label: "480p", height: 480 });
  }

  return targets;
};

const getSignedUrlHandler = async (objectKey: string): Promise<string> => {
  const getObjectCommand = new GetObjectCommand({
    Bucket: S3_RAW_BUCKET_NAME,
    Key: objectKey,
  });

  const signedUrl = await getSignedUrl(s3, getObjectCommand, {
    expiresIn: 180,
  });

  return signedUrl;
};
