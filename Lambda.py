import os
import boto3
from datetime import datetime, timedelta, timezone
from collections import Counter
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError
from botocore.config import Config

# Initialize AWS services
dynamodb = boto3.resource("dynamodb")

sns = boto3.client(
    "sns",
    config=Config(retries={"total_max_attempts": 1})
)

# Environment variables
metadata_table = dynamodb.Table(
    os.environ["METADATA_TABLE_NAME"]
)

error_table = dynamodb.Table(
    os.environ["ERROR_TABLE_NAME"]
)

history_table = dynamodb.Table(
    os.environ["HISTORY_TABLE_NAME"]
)

UPLOAD_INDEX = os.environ["UPLOAD_INDEX_NAME"]
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]


# Convert timestamp into a standard format
def format_time(value):
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# Retrieve all matching DynamoDB records
def query_records(table, **kwargs):
    records = []

    while True:
        response = table.query(**kwargs)
        records.extend(response.get("Items", []))

        last_key = response.get("LastEvaluatedKey")

        if not last_key:
            break

        kwargs["ExclusiveStartKey"] = last_key

    return records


# Convert file size into a readable format
def format_size(size):
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if size < 1024 or unit == "TB":
            return f"{size:.2f} {unit}"

        size /= 1024


# Main Lambda function
def lambda_handler(event, context):

    # Calculate the seven-day reporting period
    end_time = datetime.fromisoformat(
        event["time"].replace("Z", "+00:00")
    ).astimezone(timezone.utc)

    start_time = end_time - timedelta(days=7)

    start = format_time(start_time)
    end = format_time(end_time)

    query_end = format_time(
        end_time - timedelta(microseconds=1)
    )

    summary_id = f"WEEKLY#{start}#{end}"

    # Check whether the report already exists
    existing = history_table.get_item(
        Key={"summaryId": summary_id},
        ConsistentRead=True
    )

    if "Item" in existing:
        return {
            "statusCode": 200,
            "message": "Summary already processed"
        }

    # Retrieve uploaded file records
    files = query_records(
        metadata_table,
        IndexName=UPLOAD_INDEX,
        KeyConditionExpression=(
            Key("eventType").eq("UPLOAD") &
            Key("uploadTime").between(start, query_end)
        )
    )

    # Retrieve recorded errors
    errors = query_records(
        error_table,
        KeyConditionExpression=(
            Key("eventType").eq("ERROR") &
            Key("errorTime").between(start, query_end)
        )
    )

    # Calculate total files and file size
    total_files = len(files)

    total_size = sum(
        int(file.get("file_size", 0))
        for file in files
    )

    # Count files based on their format
    file_types = {
        "application/pdf": "PDF",
        "image/jpeg": "JPG/JPEG",
        "image/png": "PNG",
        "text/plain": "TXT"
    }

    file_counts = Counter({
        "PDF": 0,
        "JPG/JPEG": 0,
        "PNG": 0,
        "TXT": 0
    })

    for file in files:
        file_type = file.get("file_type", "")

        category = file_types.get(
            file_type, "Other"
        )

        file_counts[category] += 1

    # Prepare the weekly summary
    message = [
        "DataNova - Weekly Summary",
        "",
        f"Reporting Period: {start} to {end}",
        "",
        f"Total Files Uploaded: {total_files}",
        f"Total File Size: {format_size(total_size)}",
        "",
        "File Type Breakdown:"
    ]

    for category, count in file_counts.items():
        message.append(f"{category}: {count}")

    # Include error information
    message.append("")
    message.append(f"Total Errors: {len(errors)}")

    if errors:
        message.append("")
        message.append("Errors Detected:")

        error_counts = Counter(
            error.get("errorSource", "Unknown")
            for error in errors
        )

        for source, count in error_counts.items():
            message.append(f"{source}: {count}")

        recent_errors = sorted(
            errors,
            key=lambda item: item.get("errorTime", ""),
            reverse=True
        )[:20]

        for error in recent_errors:
            message.append(
                f"\nTime: {error.get('errorTime', 'Unknown')}"
            )

            message.append(
                f"Source: {error.get('errorSource', 'Unknown')}"
            )

            message.append(
                f"File: {str(error.get('fileName', 'Unknown'))[:150]}"
            )

            message.append(
                f"Error: {str(error.get('errorMessage', ''))[:500]}"
            )

    else:
        message.append(
            "No errors detected during the reporting period."
        )

    # Create a history record to prevent duplicates
    try:
        history_table.put_item(
            Item={
                "summaryId": summary_id,
                "status": "PROCESSING",
                "startTime": start,
                "endTime": end,
                "totalFiles": total_files,
                "totalSize": total_size,
                "totalErrors": len(errors),
                "createdAt": format_time(
                    datetime.now(timezone.utc)
                )
            },
            ConditionExpression=(
                "attribute_not_exists(summaryId)"
            )
        )

    except ClientError as error:
        if error.response["Error"]["Code"] == (
            "ConditionalCheckFailedException"
        ):
            return {
                "statusCode": 200,
                "message": "Duplicate summary prevented"
            }

        raise

    # Publish the summary through Amazon SNS
    try:
        response = sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject="DataNova Weekly Summary",
            Message="\n".join(message)
        )

    except Exception:
        history_table.update_item(
            Key={"summaryId": summary_id},
            UpdateExpression="SET #s = :status",
            ExpressionAttributeNames={
                "#s": "status"
            },
            ExpressionAttributeValues={
                ":status": "PUBLISH_UNCERTAIN"
            }
        )

        raise

    # Update the report status after publishing
    history_table.update_item(
        Key={"summaryId": summary_id},
        UpdateExpression=(
            "SET #s = :status, sentAt = :time, "
            "messageId = :message"
        ),
        ExpressionAttributeNames={
            "#s": "status"
        },
        ExpressionAttributeValues={
            ":status": "SENT",
            ":time": format_time(
                datetime.now(timezone.utc)
            ),
            ":message": response["MessageId"]
        }
    )

    return {
        "statusCode": 200,
        "message": "Weekly summary published successfully",
        "totalFiles": total_files,
        "totalSize": total_size,
        "totalErrors": len(errors)
    }
