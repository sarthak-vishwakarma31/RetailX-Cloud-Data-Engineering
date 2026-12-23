
import boto3
import json
import os
import urllib.parse

sfn = boto3.client("stepfunctions")
STATE_MACHINE_ARN = os.environ["STATE_MACHINE_ARN"]


def lambda_handler(event, context):
    results = []

    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(
            record["s3"]["object"]["key"]
        )

        response = sfn.start_execution(
            stateMachineArn=STATE_MACHINE_ARN,
            input=json.dumps({
                "bucket": bucket,
                "key": key,
                "trigger": "S3"
            })
        )

        results.append({
            "bucket": bucket,
            "key": key,
            "executionArn": response["executionArn"]
        })

    return {
        "statusCode": 200,
        "body": json.dumps(results)
    }