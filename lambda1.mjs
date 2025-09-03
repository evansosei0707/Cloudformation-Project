import { SQSClient, SendMessageCommand } from "@aws-sdk/client-sqs"

const sqsClient = new SQSClient({ region: process.env.AWS_REGION })
const SQS_QUEUE_URL = process.env.SQS_QUEUE_URL

export const handler = async (event) => {
  try {
    console.log("Received S3 event:", JSON.stringify(event, null, 2))

    for (const record of event.Records) {
      const bucket = record.s3.bucket.name
      const key = record.s3.object.key

      const messageBody = JSON.stringify({
        bucket: bucket,
        key: key,
      })

      const params = {
        QueueUrl: SQS_QUEUE_URL,
        MessageBody: messageBody,
      }

      const command = new SendMessageCommand(params)
      const data = await sqsClient.send(command)

      console.log("Message sent to SQS:", data.MessageId)
    }
  } catch (error) {
    console.error("Error sending message to SQS:", error)
  }
}
