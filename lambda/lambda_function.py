import boto3
import json
import logging
import re
import time
import urllib.parse

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")

BUCKET_NAME = "guardianapis3bucket"
SOURCE_PREFIX = "raw/source=guardianapi/"
DEST_PREFIX = "esg_companies_sorted/"

MAX_RETRIES = 5        # number of times to retry
RETRY_DELAY = 2        # seconds between retries


def extract_company_from_key(key: str) -> str | None:
    """
    Extract the company name from a Guardian API S3 key.

    Filename pattern:  guardian_{company}_{hash}.json
    Examples:
      guardian_apple_0f9538eab663.json           → "apple"
      guardian_johnson_and_johnson_ab12cd34.json  → "johnson_and_johnson"
    """
    filename = key.split("/")[-1]
    match = re.match(r"^guardian_(.+)_([^_]+)\.json$", filename)
    if not match:
        logger.warning("Filename '%s' does not match expected pattern – skipping.", filename)
        return None
    return match.group(1)


def wait_for_object(bucket: str, key: str) -> bool:
    """
    Wait until the object is fully available in S3.
    Retries up to MAX_RETRIES times with RETRY_DELAY seconds between attempts.
    Returns True if the object exists, False if it never appeared.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            s3.head_object(Bucket=bucket, Key=key)
            logger.info("Object confirmed available on attempt %d: %s", attempt, key)
            return True
        except s3.exceptions.ClientError as e:
            error_code = e.response["Error"]["Code"]
            if error_code in ("404", "NoSuchKey"):
                logger.warning(
                    "Object not yet available (attempt %d/%d): %s — retrying in %ds...",
                    attempt, MAX_RETRIES, key, RETRY_DELAY,
                )
                time.sleep(RETRY_DELAY)
            else:
                logger.error("Unexpected error checking object '%s': %s", key, e)
                return False
    logger.error("Object never became available after %d attempts: %s", MAX_RETRIES, key)
    return False


def copy_article(bucket: str, source_key: str, company: str) -> None:
    """
    Copy an article to esg_companies_sorted/{company}/{filename}.
    File contents and metadata are never modified.
    """
    filename = source_key.split("/")[-1]
    dest_key = f"{DEST_PREFIX}{company}/{filename}"

    # Skip if already copied — safe to re-run
    try:
        s3.head_object(Bucket=bucket, Key=dest_key)
        logger.info("Already exists, skipping: s3://%s/%s", bucket, dest_key)
        return
    except Exception:
        pass  # Does not exist yet — proceed

    s3.copy_object(
        Bucket=bucket,
        CopySource={"Bucket": bucket, "Key": source_key},
        Key=dest_key,
        MetadataDirective="COPY",  # Never alter contents
    )
    logger.info(
        "Copied  s3://%s/%s  →  s3://%s/%s",
        bucket, source_key, bucket, dest_key,
    )


def run_backfill(bucket: str) -> dict:
    """
    One-time backfill: paginate through ALL existing objects under
    raw/source=guardianapi/ across every date folder and copy each
    article to esg_companies_sorted/{company}/{filename}.
    Safe to re-run — already-copied files are skipped.
    """
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=SOURCE_PREFIX)

    results = {"copied": 0, "skipped": 0, "errors": 0}

    for page in pages:
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if not key.endswith(".json"):
                results["skipped"] += 1
                continue

            company = extract_company_from_key(key)
            if company is None:
                results["skipped"] += 1
                continue

            try:
                copy_article(bucket, key, company)
                results["copied"] += 1
            except Exception as exc:
                logger.error("Failed to copy '%s': %s", key, exc)
                results["errors"] += 1

    return results


def run_s3_event(event: dict) -> dict:
    """
    Auto-sort: handle a real S3 PUT event for a newly uploaded file.
    Waits for the file to be fully available before copying.
    """
    results = {"copied": 0, "skipped": 0, "errors": 0}

    for record in event["Records"]:
        if record.get("eventSource") != "aws:s3":
            results["skipped"] += 1
            continue

        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])

        logger.info("New upload detected: bucket=%s key=%s", bucket, key)

        if not key.startswith(SOURCE_PREFIX) or not key.endswith(".json"):
            logger.info("Key '%s' outside scope – ignoring.", key)
            results["skipped"] += 1
            continue

        company = extract_company_from_key(key)
        if company is None:
            results["skipped"] += 1
            continue

        # ── Wait for the file to be fully available before copying ──────────
        if not wait_for_object(bucket, key):
            logger.error("Giving up on '%s' — file never became available.", key)
            results["errors"] += 1
            continue

        try:
            copy_article(bucket, key, company)
            results["copied"] += 1
        except Exception as exc:
            logger.error("Failed to copy '%s': %s", key, exc)
            results["errors"] += 1

    return results


def lambda_handler(event, context):
    """
    Two invocation modes:

    1. BACKFILL (run once manually via Lambda Test with {"backfill": true}):
       Iterates ALL existing date folders and copies every article to
       esg_companies_sorted/{company}/{filename}.

    2. AUTO-SORT (S3 PUT trigger — runs automatically on every new upload):
       Waits for the file to be fully available, then copies it to the
       correct company folder.

    S3 trigger setup — Lambda → Triggers → Add Trigger:
      - Source     : S3
      - Bucket     : guardianapis3bucket
      - Event type : PUT
      - Prefix     : raw/source=guardianapi/
      - Suffix     : .json
    """
    logger.info("Event received: %s", json.dumps(event))

    # ── Mode 1: One-time backfill ─────────────────────────────────────────
    if event.get("backfill") is True:
        logger.info("BACKFILL mode: processing all existing date folders...")
        results = run_backfill(BUCKET_NAME)
        logger.info("Backfill complete. Results: %s", results)
        return {
            "statusCode": 200,
            "body": json.dumps({"message": "Backfill complete", "results": results}),
        }

    # ── Mode 2: S3 PUT event auto-sort ───────────────────────────────────
    if "Records" in event:
        logger.info("AUTO-SORT mode: processing S3 PUT event...")
        results = run_s3_event(event)
        logger.info("Auto-sort complete. Results: %s", results)
        return {"statusCode": 200, "body": json.dumps(results)}

    # ── Unknown invocation ────────────────────────────────────────────────
    logger.warning("Unrecognised event shape – no action taken.")
    return {
        "statusCode": 400,
        "body": "Pass {'backfill': true} for a one-time backfill, or configure an S3 PUT trigger for auto-sorting.",
    }