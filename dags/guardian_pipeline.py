"""
Complete Guardian API Pipeline - All-in-One DAG
Retrieves company articles from May 1, 2025 to today
"""

import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta, date
import requests
import json
import time
import logging
import re
from typing import List, Dict, Any

# Import your S3 utility
from s3_utils_guardian import upload_json_to_s3

# =============================================================================
# CONFIGURATION - All settings in one place
# =============================================================================

# Date Configuration - START FROM MAY 1, 2025
DATA_START_DATE = date(2026,3,14)  # May 1, 2025

# API Configuration
GUARDIAN_API_KEY = GUARDIAN_API_KEY = os.environ["GUARDIAN_API_KEY"]
GUARDIAN_BASE_URL = "https://content.guardianapis.com/search"

# S3 Configuration
S3_BUCKET = "guardianapis3bucket"

# Target Companies (keeping your existing list)
TARGET_COMPANIES = [
    # Technology Giants
    "Apple", "Microsoft", "Google", "Amazon", "Meta", "Facebook", "Tesla",
    "IBM", "Intel", "Nvidia", "Salesforce", "Adobe", "Netflix", "Uber",
    "Airbnb", "PayPal", "Oracle", "SAP", "ServiceNow", "Zoom",
    
    # Energy & Utilities
    "Shell", "BP", "Exxon", "ExxonMobil", "Chevron", "TotalEnergies", 
    "ConocoPhillips", "Equinor", "Eni", "NextEra Energy", "Duke Energy",
    "Dominion Energy", "Enel", "Iberdrola", "Ørsted", "Vestas",
    
    # Automotive
    "Tesla", "Toyota", "Volkswagen", "BMW", "Mercedes", "Mercedes-Benz",
    "Ford", "GM", "General Motors", "Stellantis", "Honda", "Nissan",
    "Volvo", "BYD", "NIO", "XPeng", "Lucid", "Rivian", "Polestar",
    
    # Industrial & Manufacturing
    "Siemens", "ABB", "Schneider Electric", "GE", "General Electric",
    "Caterpillar", "3M", "Honeywell", "Emerson", "Johnson Controls",
    
    # Consumer Goods & Retail
    "Unilever", "Procter & Gamble", "P&G", "Nestle", "Coca-Cola", 
    "PepsiCo", "Danone", "Kraft Heinz", "Mars", "Mondelez",
    
    # Financial Services
    "JPMorgan", "Bank of America", "Wells Fargo", "Citigroup",
    "Goldman Sachs", "Morgan Stanley", "American Express", "Capital One",
    
    # Healthcare & Pharma
    "Johnson & Johnson", "Pfizer", "Roche", "Novartis", "Merck",
    "AbbVie", "Bristol Myers Squibb", "AstraZeneca", "GSK", "Sanofi",
    
    # Food & Beverage
    "McDonald's", "Starbucks", "KFC", "Subway", "Domino's"
]

# Company Exclusion Patterns (keeping your existing patterns)
EXCLUSION_PATTERNS = {
    "Amazon": ["rainforest", "jungle", "deforestation", "river"],
    "Apple": ["fruit", "orchard", "harvest", "juice", "recipe"],
    "Shell": ["seashell", "beach", "ocean", "mollusk"],
    "Target": ["archery", "shooting", "bulls"],
    "Ford": ["river", "crossing", "bridge"],
    "Meta": ["metaphor", "metadata"]
}

# Business Context Keywords (keeping your existing keywords)
BUSINESS_KEYWORDS = [
    'stock', 'shares', 'earnings', 'revenue', 'profit', 'company', 'corporation',
    'business', 'ceo', 'executive', 'financial', 'market', 'investor',
    'acquisition', 'merger', 'partnership', 'announcement', 'quarterly'
]

# =============================================================================
# DATE UTILITIES - NEW FUNCTIONS
# =============================================================================

def calculate_collection_date_range(execution_date):
    """Calculate the date range for data collection"""
    
    today = date.today()
    execution_date_only = execution_date.date() if hasattr(execution_date, 'date') else execution_date
    
    # Determine from_date and to_date
    if execution_date_only < DATA_START_DATE:
        # If execution date is before our start date, don't collect anything
        logging.info(f"⏭️ Execution date {execution_date_only} is before data start date {DATA_START_DATE}")
        return None, None
    
    # For the first run (May 1, 2025), collect from start date to execution date
    # For subsequent runs, collect from execution date backwards 7 days (but not before start date)
    
    to_date = min(execution_date_only, today)  # Don't go beyond today
    
    # Look back 7 days from execution date, but not before our start date
    from_date_candidate = execution_date_only - timedelta(days=7)
    from_date = max(from_date_candidate, DATA_START_DATE)
    
    # Special case: if this is the first run (execution date = start date), 
    # collect just from start date to start date
    if execution_date_only == DATA_START_DATE:
        from_date = DATA_START_DATE
        to_date = DATA_START_DATE
    
    logging.info(f"📅 Collection Range: {from_date} to {to_date}")
    return from_date.strftime('%Y-%m-%d'), to_date.strftime('%Y-%m-%d')

def is_collection_date_valid(execution_date):
    """Check if we should collect data for this execution date"""
    
    today = date.today()
    execution_date_only = execution_date.date() if hasattr(execution_date, 'date') else execution_date
    
    # Don't collect if execution date is before our start date
    if execution_date_only < DATA_START_DATE:
        return False
    
    # Don't collect for future dates
    if execution_date_only > today:
        return False
    
    return True

# =============================================================================
# GUARDIAN API FUNCTIONS (keeping your existing functions)
# =============================================================================

def build_search_query(company: str) -> str:
    """Build precise search query for company"""
    
    # Base query targeting business context
    base_query = f'"{company}" AND (company OR corporation OR business OR stock OR earnings)'
    
    # Add exclusions for ambiguous company names
    if company in EXCLUSION_PATTERNS:
        exclusions = " AND ".join([f'NOT "{word}"' for word in EXCLUSION_PATTERNS[company]])
        base_query = f"({base_query}) AND ({exclusions})"
    
    return base_query

def fetch_company_articles(company: str, from_date: str, to_date: str) -> List[Dict]:
    """Fetch and filter articles for a specific company"""
    
    all_articles = []
    page = 1
    max_pages = 5  # Limit to prevent excessive API calls
    
    search_query = build_search_query(company)
    
    logging.info(f"🔍 Fetching articles for: {company}")
    
    while page <= max_pages:
        params = {
            'api-key': GUARDIAN_API_KEY,
            'q': search_query,
            'from-date': from_date,
            'to-date': to_date,
            'page': page,
            'page-size': 50,
            'show-fields': 'headline,byline,bodyText,wordcount,publication',
            'show-tags': 'keyword,tone',
            'order-by': 'relevance'
        }
        
        try:
            response = requests.get(GUARDIAN_BASE_URL, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            if 'response' not in data or 'results' not in data['response']:
                break
                
            articles = data['response']['results']
            if not articles:
                break
            
            # Filter relevant articles
            filtered_articles = filter_relevant_articles(articles, company)
            all_articles.extend(filtered_articles)
            
            # Check if we've reached the last page
            total_pages = data['response']['pages']
            if page >= total_pages:
                break
                
            page += 1
            time.sleep(0.3)  # Rate limiting
            
        except Exception as e:
            logging.error(f"❌ API error for {company}, page {page}: {str(e)}")
            break
    
    logging.info(f"✅ Found {len(all_articles)} relevant articles for {company}")
    return all_articles

def filter_relevant_articles(articles: List[Dict], company: str) -> List[Dict]:
    """Filter articles to ensure they're actually about the target company"""
    
    relevant_articles = []
    
    for article in articles:
        if is_article_relevant(article, company):
            # Add company context to article
            article['primary_company'] = company
            article['retrieval_timestamp'] = datetime.utcnow().isoformat()
            relevant_articles.append(article)
    
    return relevant_articles

def is_article_relevant(article: Dict, company: str) -> bool:
    """Check if article is truly about the target company"""
    
    # Combine text fields for analysis
    text_to_check = " ".join([
        article.get('webTitle', ''),
        article.get('fields', {}).get('headline', ''),
        article.get('fields', {}).get('bodyText', '')[:500]  # First 500 chars
    ]).lower()
    
    company_lower = company.lower()
    
    # Must contain company name
    if company_lower not in text_to_check:
        return False
    
    # Apply exclusion patterns
    if company in EXCLUSION_PATTERNS:
        for exclusion_word in EXCLUSION_PATTERNS[company]:
            if exclusion_word.lower() in text_to_check:
                return False
    
    # Check for business context
    business_score = sum(1 for keyword in BUSINESS_KEYWORDS if keyword in text_to_check)
    
    # Require at least 2 business context indicators
    return business_score >= 2

# =============================================================================
# AIRFLOW TASK FUNCTIONS - MODIFIED FOR NEW DATE RANGE
# =============================================================================

def extract_all_articles(**context):
    """Main extraction function - processes all companies"""
    
    execution_date = context['execution_date']
    
    # Check if we should collect data for this date
    if not is_collection_date_valid(execution_date):
        logging.info(f"⏭️ Skipping data collection for {execution_date.strftime('%Y-%m-%d')} - outside collection range")
        return {
            'total_articles': 0,
            'company_stats': {},
            'skipped': True,
            'reason': 'Outside collection date range'
        }
    
    # Calculate date range
    from_date, to_date = calculate_collection_date_range(execution_date)
    
    if not from_date or not to_date:
        logging.info("⏭️ No valid date range for collection")
        return {'total_articles': 0, 'company_stats': {}, 'skipped': True}
    
    logging.info(f"\n{'='*60}")
    logging.info(f"🚀 STARTING GUARDIAN API EXTRACTION")
    logging.info(f"📅 Date Range: {from_date} to {to_date}")
    logging.info(f"🏢 Companies: {len(TARGET_COMPANIES)}")
    logging.info(f"🗓️ Data Collection Period: {DATA_START_DATE} to Today")
    logging.info(f"{'='*60}")
    
    all_articles = []
    company_stats = {}
    
    for i, company in enumerate(TARGET_COMPANIES, 1):
        try:
            logging.info(f"\n[{i}/{len(TARGET_COMPANIES)}] Processing: {company}")
            
            # Fetch articles for this company
            articles = fetch_company_articles(company, from_date, to_date)
            
            all_articles.extend(articles)
            company_stats[company] = {
                'article_count': len(articles),
                'status': 'success'
            }
            
            # Small delay between companies
            time.sleep(0.5)
            
        except Exception as e:
            logging.error(f"❌ Failed to process {company}: {str(e)}")
            company_stats[company] = {
                'article_count': 0,
                'status': 'failed',
                'error': str(e)
            }
    
    # Upload all articles to S3
    if all_articles:
        logging.info(f"\n📤 Uploading {len(all_articles)} articles to S3...")
        
        upload_result = upload_json_to_s3(
            bucket=S3_BUCKET,
            source="guardianapi",
            data=all_articles,
            execution_date=execution_date
        )
        
        # Log final summary
        logging.info(f"\n{'='*60}")
        logging.info(f"✅ EXTRACTION COMPLETE!")
        logging.info(f"📊 Total Articles: {len(all_articles)}")
        logging.info(f"📤 Uploaded: {upload_result['uploaded_count']}")
        logging.info(f"❌ Failed: {upload_result['failed_count']}")
        logging.info(f"📁 S3 Location: s3://{S3_BUCKET}/{upload_result['s3_prefix']}/")
        logging.info(f"{'='*60}\n")
        
        return {
            'total_articles': len(all_articles),
            'company_stats': company_stats,
            'upload_result': upload_result,
            'date_range': f"{from_date} to {to_date}",
            'skipped': False
        }
    else:
        logging.warning("⚠️ No articles found to upload")
        return {
            'total_articles': 0, 
            'company_stats': company_stats,
            'date_range': f"{from_date} to {to_date}",
            'skipped': False
        }

def validate_extraction(**context):
    """Validate that extraction was successful"""
    
    # Get results from previous task
    task_instance = context['task_instance']
    extraction_result = task_instance.xcom_pull(task_ids='extract_articles')
    
    if not extraction_result:
        raise Exception("❌ No extraction results found")
    
    if extraction_result.get('skipped', False):
        logging.info(f"✅ Task skipped as expected: {extraction_result.get('reason', 'Unknown reason')}")
        return extraction_result
    
    total_articles = extraction_result.get('total_articles', 0)
    
    if total_articles == 0:
        logging.warning("⚠️ No articles were extracted - this may indicate an issue")
    else:
        logging.info(f"✅ Validation passed: {total_articles} articles extracted successfully")
    
    return extraction_result

# =============================================================================
# AIRFLOW DAG DEFINITION - UPDATED START DATE
# =============================================================================

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 14),  # 🔥 CHANGED: Start from May 1, 2025
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'catchup': True  # 🔥 CHANGED: Enable catchup to collect historical data
}

dag = DAG(
    'guardian_company_articles',
    default_args=default_args,
    description='Extract company articles from Guardian API (May 1, 2025 - Today)',
    schedule_interval='@daily',
    max_active_runs=1,
    tags=['guardian-api', 'news', 'companies', 'may2025-today']
)

# Task 1: Extract articles
extract_task = PythonOperator(
    task_id='extract_articles',
    python_callable=extract_all_articles,
    dag=dag
)

# Task 2: Validate results
validate_task = PythonOperator(
    task_id='validate_extraction',
    python_callable=validate_extraction,
    dag=dag
)

# Task dependencies
extract_task >> validate_task