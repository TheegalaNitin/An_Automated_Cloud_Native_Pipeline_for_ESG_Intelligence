"""
s3_utils_guardian.py - Simple S3 upload utility
"""

import boto3
import json
import hashlib
import logging
import re
from datetime import datetime
from botocore.exceptions import ClientError, NoCredentialsError

logger = logging.getLogger(__name__)

# Initialize S3 client
try:
    s3 = boto3.client("s3")
except NoCredentialsError:
    logger.error("❌ AWS credentials not configured")
    s3 = None

def clean_guardian_content(article):
    """Remove HTML tags from Guardian article content."""
    cleaned = article.copy()
    
    # Clean body text
    body = article.get('fields', {}).get('bodyText', '')
    if body:
        body = re.sub(r'<[^>]+>', '', body)  # Remove HTML tags
        body = re.sub(r'\s+', ' ', body).strip()  # Normalize whitespace
        if 'fields' not in cleaned:
            cleaned['fields'] = {}
        cleaned['fields']['bodyText'] = body
    
    return cleaned

def upload_json_to_s3(bucket, source, data, execution_date):
    """
    Upload articles to S3 — ONE FILE PER ARTICLE.
    Simple and straightforward.
    """
    if not s3:
        raise Exception("❌ S3 client not initialized")
    
    if not data:
        logger.warning("⚠️ No data to upload")
        return {"uploaded_count": 0, "failed_count": 0, "s3_prefix": ""}
    
    date_str = execution_date.strftime("%Y-%m-%d")
    s3_prefix = f"raw/source={source}/date={date_str}"
    
    uploaded_count = 0
    failed_count = 0
    uploaded_files = []
    
    logger.info(f"📤 Uploading {len(data)} articles to s3://{bucket}/{s3_prefix}/")
    
    for i, article in enumerate(data, 1):
        try:
            # Clean the article content
            cleaned = clean_guardian_content(article)
            
            # Create unique filename
            article_id = article.get('id', f'article_{i}')
            company = article.get('primary_company', 'unknown')[:20]
            company_clean = re.sub(r'[^a-zA-Z0-9]', '_', company).lower()
            
            # Generate hash for uniqueness
            unique_string = f"{article_id}_{date_str}_{company}"
            hash_id = hashlib.md5(unique_string.encode()).hexdigest()[:12]
            
            s3_key = f"{s3_prefix}/guardian_{company_clean}_{hash_id}.json"
            
            # Upload to S3
            s3.put_object(
                Bucket=bucket,
                Key=s3_key,
                Body=json.dumps(cleaned, indent=2, default=str, ensure_ascii=False),
                ContentType="application/json",
                Metadata={
                    'source': source,
                    'date': date_str,
                    'company': company,
                    'pipeline': 'guardian-simple'
                }
            )
            
            uploaded_count += 1
            uploaded_files.append(s3_key)
            
            # Log progress every 10 uploads
            if i % 10 == 0 or i == len(data):
                logger.info(f"✅ Uploaded {i}/{len(data)} articles")
            
        except Exception as e:
            failed_count += 1
            logger.error(f"❌ Upload failed for article {i}: {str(e)}")
    
    logger.info(f"📊 Upload complete: {uploaded_count} success, {failed_count} failed")
    
    return {
        "uploaded_count": uploaded_count,
        "failed_count": failed_count,
        "s3_prefix": s3_prefix,
        "uploaded_files": uploaded_files,
        "success_rate": (uploaded_count / len(data)) * 100 if data else 100
    }
