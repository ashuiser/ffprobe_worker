// Get the event from raw_S3
// The object key is in the format: albumId/fileId/filename
// fileId will be generated when uploading so no need to create here
// Get head object from raw S3 to determine if image or video
// 1. Check if fileId already exists in DB files table
// If image:
//    2. If yes: skip creating file record and return
//    3. If no: create file record in DB files table and send to SQS2 for image processing
// If video:
//    2. If yes: Get all segments in DB segments table by fileId if any and store it in an array.
//    3. If no: Create a file and make the array empty.
//    4. Run ffprobe to get video metadata
//    5. Segment video into segments
//    6. Run loop to process each segment
//    7. Check if the segment exist in previously created array
//    8. If yes: skip processing
//    9. If no:
//        i> Send each segment to SQS2 for video processing
//        ii> Update DB segments table with each new segment that was not in the DB segments table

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
import { randomUUID } from "crypto";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  type QueryCommandOutput,
} from "@aws-sdk/lib-dynamodb";

const S3_RAW_BUCKET_NAME = process.env.S3_RAW_BUCKET_NAME!;
const SQS2_PROCESSING_QUEUE_URL = process.env.SQS2_PROCESSING_QUEUE_URL!;
const DB_FILES_TABLE_NAME = process.env.DB_FILES_TABLE_NAME!;
const DB_SEGMENTS_TABLE_NAME = process.env.DB_SEGMENTS_TABLE_NAME!;

const s3 = new S3Client({});
const sqs = new SQSClient({});
const client = new DynamoDBClient({});
const docClient = DynamoDBDocumentClient.from(client);

interface SQSImageMessageBody {
  type: "image";
  albumId: string;
  fileId: string;
  objectKey: string;
}

interface SQSVideoMessageBody {
  type: "video";
  albumId: string;
  fileId: string;
  objectKey: string;
  segmentId: string;
  segmentIndex: number;
  segmentStart: number;
  segmentDuration: number;
  totalSegments: number;
  height: number;
  width: number;
  requestedHeight: number;
}

type SQSMessageBody = SQSImageMessageBody | SQSVideoMessageBody;

type Resolution = {
  label: string;
  height: number;
};

interface FileTableItemCommon {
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
  processingStatus: "generated" | "assigned" | "processed";
}

interface FileTableItemVideo extends FileTableItemCommon {
  segmentDuration: number;
  totalSegments: number;
  totalSegmentsProcessed: number;
  totalResolutions: number;
  vid4kKey?: string;
  vid4kSize?: number;
  vid1080pKey?: string;
  vid1080pSize?: number;
  vid720pKey?: string;
  vid720pSize?: number;
  vid480pKey?: string;
  vid480pSize?: number;
}

interface FileTableItemImage extends FileTableItemCommon {
  imgJpegKey?: string;
  imgJpegSize?: number;
  imgWebpKey?: string;
  imgWebpSize?: number;
}

type segmentStatus = "generated" | "stitching" | "stitched" | "processed";

interface SegmentTableItem {
  fileId: string;
  requestedHeight: number;
  requestedHeightSegmentIndex: string;
  segmentId: string;
  segmentIndex: number;
  totalSegments: number;
  status: segmentStatus;
}

export const main = async (event: SQSEvent): Promise<void> => {
  try {
    //TODO: Set max batch size to 1 for SQS trigger to ensure only one message is processed at a time
    console.log("Processing event:", event);
    const record = event.Records[0];

    if (!record) {
      throw new Error(
        JSON.stringify({ message: "No records found in event", event })
      );
    }
    const parsedBody: S3Event = JSON.parse(record.body);
    const s3Records = parsedBody.Records[0];

    if (!parsedBody || !s3Records) {
      throw new Error(
        JSON.stringify({ message: "No S3 records found in SQS message", event })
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
      throw new Error("Invalid S3 object key format.");
    }

    let fileExist = false;

    const getCommand = new GetCommand({
      TableName: DB_FILES_TABLE_NAME,
      Key: {
        fileId: fileId,
      },
    });

    const { Item } = await docClient.send(getCommand);

    if (Item) fileExist = true;

    const { ContentType } = await s3.send(
      new HeadObjectCommand({
        Bucket: S3_RAW_BUCKET_NAME,
        Key: objectKey,
      })
    );

    if (!ContentType) {
      throw new Error(
        JSON.stringify({ message: "ContentType not found", event })
      );
    }

    if (ContentType.startsWith("image/")) {
      // IMAGE PROCESSING
      if (fileExist) {
        console.log(
          `File with fileId ${fileId} already exists. Skipping image processing.`
        );
        return;
      }

      const signedUrl = await getSignedUrlHandler(objectKey);
      const metadata = runFFprobe(signedUrl);

      const imageMessageBody: SQSMessageBody = {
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
      const imageItem: FileTableItemImage = {
        fileId,
        fileName,
        albumId,
        contentType: ContentType,
        ownerUserId,
        rawFileKey: objectKey,
        rawFileSize: Number(metadata.format.size),
        rawFileHeight: Number(metadata.streams[0].height),
        rawFileWidth: Number(metadata.streams[0].width),
        processingStatus: "generated",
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
          JSON.stringify({ message: "Invalid video duration", event })
        );
      }

      const primaryVideoStream: FFProbeStream | undefined =
        metadata.streams.find(
          (s: FFProbeStream) =>
            s.codec_type === "video" &&
            s.width &&
            s.height &&
            s.avg_frame_rate !== "0/0"
        );

      if (
        !primaryVideoStream ||
        !primaryVideoStream.width ||
        !primaryVideoStream.height
      ) {
        throw new Error(
          JSON.stringify({ message: "No valid video stream found", event })
        );
      }

      const segmentDuration = calculateSegmentDuration(primaryVideoStream);
      const totalSegments = Math.ceil(duration / segmentDuration);

      const targetResolutions = getTargetResolutions(
        primaryVideoStream.width,
        primaryVideoStream.height
      );

      // UPDATE DB

      const segments: SegmentTableItem[] = [];
      if (fileExist) {
        let lastKey: QueryCommandOutput["LastEvaluatedKey"];

        do {
          const res: QueryCommandOutput = await docClient.send(
            new QueryCommand({
              TableName: DB_SEGMENTS_TABLE_NAME,
              KeyConditionExpression: "fileId = :fileId",
              ExpressionAttributeValues: {
                ":fileId": fileId,
              },
              ExclusiveStartKey: lastKey,
            })
          );

          if (res.Items) {
            segments.push(...(res.Items as SegmentTableItem[]));
          }
          lastKey = res.LastEvaluatedKey;
        } while (lastKey);
      } else {
        const videoItem: FileTableItemVideo = {
          fileId,
          fileName,
          albumId,
          contentType: ContentType,
          ownerUserId,
          rawFileKey: objectKey,
          rawFileSize: Number(metadata.format.size),
          rawFileHeight: Number(primaryVideoStream.height),
          rawFileWidth: Number(primaryVideoStream.width),
          processingStatus: "generated",
          segmentDuration,
          totalSegments,
          totalSegmentsProcessed: 0,
          totalResolutions: targetResolutions.length,
        };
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
          if (
            segments.find(
              (s) =>
                s.segmentIndex === i && s.requestedHeight === resolution.height
            )
          ) {
            console.log(
              `Segment ${i} with height ${resolution.height} already exists. Skipping.`
            );
            continue;
          }
          const segmentId = randomUUID();
          const videoMessageBody: SQSMessageBody = {
            type: "video",
            albumId,
            fileId,
            segmentId,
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
            })
          );

          console.log(
            `Segment ${i} with height ${resolution.height} added to SQS`
          );

          //Also put in DB
          const segmentItem: SegmentTableItem = {
            fileId,
            segmentId,
            requestedHeightSegmentIndex: `${resolution.height}#${i}`,
            segmentIndex: i,
            totalSegments: totalSegments,
            requestedHeight: resolution.height,
            status: "generated",
          };
          const putCommand = new PutCommand({
            TableName: DB_SEGMENTS_TABLE_NAME,
            Item: segmentItem,
          });
          await docClient.send(putCommand);
          console.log("Segment item added to DB");
        }
      }
      return;
    } else {
      throw new Error(
        JSON.stringify({ message: "Unsupported ContentType", event })
      );
    }
  } catch (error) {
    console.error("Error processing event:", error, event);
    throw error;
  }
};

const runFFprobe = (signedUrl: string) => {
  const output = execFileSync(
    "./ffprobe",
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
    { encoding: "utf-8" }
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

const getTargetResolutions = (width: number, height: number): Resolution[] => {
  const sourceHeight = Math.min(width, height);

  const targets: Resolution[] = [];

  if (sourceHeight >= 2160) {
    targets.push(
      { label: "1080p", height: 1080 },
      { label: "720p", height: 720 },
      { label: "480p", height: 480 }
    );
  } else if (sourceHeight >= 1080) {
    targets.push(
      { label: "720p", height: 720 },
      { label: "480p", height: 480 }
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
