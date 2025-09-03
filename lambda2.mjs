import {
  S3Client,
  GetObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3"
import { SNSClient, PublishCommand } from "@aws-sdk/client-sns"

const s3Client = new S3Client({ region: process.env.AWS_REGION })
const snsClient = new SNSClient({ region: process.env.AWS_REGION })
const SNS_TOPIC_ARN = process.env.SNS_TOPIC_ARN
const DESTINATION_BUCKET = process.env.DESTINATION_BUCKET

export const handler = async (event) => {
  try {
    console.log("Received SQS event:", JSON.stringify(event, null, 2))

    for (const record of event.Records) {
      // Correctly parse the SQS message body.
      // SQS message body is a string that needs to be parsed.
      // The JSON from the first Lambda is nested inside the 'body' property.
      const messageBody = JSON.parse(record.body)
      const { bucket, key } = messageBody

      console.log(`Processing image: s3://${bucket}/${key}`)

      // Step 1: Download the image from the source S3 bucket
      const getObjectParams = {
        Bucket: bucket,
        Key: key,
      }

      const { Body } = await s3Client.send(
        new GetObjectCommand(getObjectParams)
      )

      // Step 2: Perform simple "image processing"
      const originalImageBuffer = await Body.transformToByteArray()
      const watermarkedText = Buffer.from("processed-by-lambda")
      const processedImageBuffer = Buffer.concat([
        originalImageBuffer,
        watermarkedText,
      ])

      console.log(
        `Image downloaded and processed. Original size: ${originalImageBuffer.length} bytes, Processed size: ${processedImageBuffer.length} bytes`
      )

      // Step 3: Upload the processed image to the destination S3 bucket
      const putObjectParams = {
        Bucket: DESTINATION_BUCKET,
        Key: `processed-${key}`,
        Body: processedImageBuffer,
      }

      await s3Client.send(new PutObjectCommand(putObjectParams))
      console.log(
        `Processed image uploaded to s3://${DESTINATION_BUCKET}/processed-${key}`
      )

      // Step 4: Publish a notification to SNS
      const message = `Your image "${key}" has been successfully processed and saved to ${DESTINATION_BUCKET}.`
      const publishParams = {
        TopicArn: SNS_TOPIC_ARN,
        Message: message,
      }

      const data = await snsClient.send(new PublishCommand(publishParams))
      console.log("SNS notification sent:", data.MessageId)
    }
  } catch (error) {
    console.error("Error processing message:", error)
  }
}
