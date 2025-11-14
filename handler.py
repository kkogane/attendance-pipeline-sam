import boto3
import json
import os
from datetime import datetime

# AWS クライアント初期化
dynamodb = boto3.client("dynamodb")
sqs = boto3.client("sqs")
s3 = boto3.client("s3")

# 環境変数
TABLE_NAME = os.environ["TABLE_NAME"]
BUCKET_NAME = os.environ["BUCKET_NAME"]
QUEUE_NAME = os.environ["QUEUE_NAME"]
QUEUE_URL = os.environ.get("QUEUE_URL")
ACCOUNT_ID = os.environ.get("AWS_ACCOUNT_ID", "")
AWS_REGION = os.environ.get("AWS_REGION", "ap-northeast-1")

# フォールバック（古い形式でも動くように）
if not QUEUE_URL:
    QUEUE_URL = f"https://sqs.{AWS_REGION}.amazonaws.com/{ACCOUNT_ID}/{QUEUE_NAME}"


# === POST /attendance ===
def api_handler(event, context):
    try:
        body = json.loads(event.get("body", "{}"))
        user = body.get("user", "unknown")
        status = body.get("status", "出勤")
        ts = datetime.utcnow().isoformat()

        # DynamoDB 保存
        dynamodb.put_item(
            TableName=TABLE_NAME,
            Item={
                "user": {"S": user},
                "ts": {"S": ts},
                "status": {"S": status},
            }
        )

        # SQS 送信
        sqs.send_message(
            QueueUrl=QUEUE_URL,
            MessageBody=json.dumps({"user": user, "ts": ts, "status": status}, ensure_ascii=False)
        )

        return {
            "statusCode": 200,
            
            "body": json.dumps({"ok": True, "user": user, "status": status, "ts": ts,  "message": "Hello from SAM + CI/CD update test!"}, ensure_ascii=False)
        }

    except Exception as e:
        print(f"Error in api_handler: {e}")
        return {"statusCode": 500, "body": json.dumps({"ok": False, "error": str(e)})}


# === SQS → Lambda (S3バックアップ) ===
def worker_handler(event, context):
    for record in event.get("Records", []):
        try:
            msg = json.loads(record["body"])
            key = f"attendance/{msg['user']}/{msg['ts']}.json"

            s3.put_object(
                Bucket=BUCKET_NAME,
                Key=key,
                Body=json.dumps(msg, ensure_ascii=False),
                ContentType="application/json"
            )
            print(f"processed: {msg}")
        except Exception as e:
            print(f"worker error: {e}")
    return {"ok": True}


# === GET /backup?key=... ===
def get_backup_handler(event, context):
    try:
        key = event.get("queryStringParameters", {}).get("key")
        if not key:
            return {"statusCode": 400, "body": json.dumps({"ok": False, "error": "key パラメータが必要です"})}

        data = s3.get_object(Bucket=BUCKET_NAME, Key=key)
        body = data["Body"].read().decode("utf-8")

        return {"statusCode": 200, "headers": {"Content-Type": "application/json"}, "body": body}
    except Exception as e:
        print(f"get_backup error: {e}")
        return {"statusCode": 500, "body": json.dumps({"ok": False, "error": str(e)})}


# === GET /latest?user=... ===
def get_latest_backup_handler(event, context):
    try:
        user = event.get("queryStringParameters", {}).get("user")
        if not user:
            return {"statusCode": 400, "body": json.dumps({"ok": False, "error": "user パラメータが必要です"})}

        prefix = f"attendance/{user}/"
        listed = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=prefix, MaxKeys=100)

        contents = listed.get("Contents", [])
        if not contents:
            return {"statusCode": 404, "body": json.dumps({"ok": False, "error": "バックアップが存在しません"})}

        latest = sorted(contents, key=lambda x: x["LastModified"], reverse=True)[0]
        data = s3.get_object(Bucket=BUCKET_NAME, Key=latest["Key"])
        body = data["Body"].read().decode("utf-8")

        return {"statusCode": 200, "headers": {"Content-Type": "application/json"}, "body": body}
    except Exception as e:
        print(f"get_latest_backup error: {e}")
        return {"statusCode": 500, "body": json.dumps({"ok": False, "error": str(e)})}


# === GET /getall?user=... ===
def get_all_attendance_handler(event, context):
    try:
        user = event.get("queryStringParameters", {}).get("user")
        if not user:
            return {"statusCode": 400, "body": json.dumps({"ok": False, "error": "user パラメータが必要です"})}

        response = dynamodb.query(
            TableName=TABLE_NAME,
            KeyConditionExpression="#u = :user",
            ExpressionAttributeNames={"#u": "user"},
            ExpressionAttributeValues={":user": {"S": user}},
            ScanIndexForward=True
        )

        items = response.get("Items", [])
        formatted = [{k: list(v.values())[0] for k, v in item.items()} for item in items]

        return {
            "statusCode": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True, "user": user, "count": len(items), "items": formatted}, ensure_ascii=False)
        }

    except Exception as e:
        print(f"get_all_attendance error: {e}")
        return {"statusCode": 500, "body": json.dumps({"ok": False, "error": str(e)})}
