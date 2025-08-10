#!/usr/bin/env python3
"""
Production-level NHL predictions and odds processing module.

This module provides:
- Database connection and operations (PredictionRepository)
- Scraping and parsing predictions from Moneypuck
- Airtable integration for uploading and updating records
- Fetching and updating odds from an external Odds API
- Scheduling and monitoring capabilities
- Enhanced error handling and recovery
- Starter tracking and notifications
"""

import os
import re
import time
import logging
from logging.handlers import RotatingFileHandler
import requests
import datetime
from datetime import datetime as dt, timedelta
from typing import Any, Optional, List, Dict, Union
import calendar
import pandas as pd
import singlestoredb as s2
from bs4 import BeautifulSoup
from sqlalchemy import create_engine, text
from sqlalchemy.pool import QueuePool
from json import loads, dumps
from dotenv import load_dotenv
from functools import lru_cache
from collections import defaultdict
import threading
from threading import Lock
from apscheduler.schedulers.background import BackgroundScheduler
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from zoneinfo import ZoneInfo
import json as _json

# Load environment variables
load_dotenv()

# -----------------------------------------------------------------------------
# Custom Exceptions
# -----------------------------------------------------------------------------
class PipelineError(Exception):
    """Base exception for pipeline errors."""
    pass

class ScrapingError(PipelineError):
    """Exception raised for scraping related errors."""
    pass

class ValidationError(PipelineError):
    """Exception raised for data validation errors."""
    pass

class DatabaseError(PipelineError):
    """Exception raised for database related errors."""
    pass

# -----------------------------------------------------------------------------
# Configuration Management
# -----------------------------------------------------------------------------
def getenv_any(keys, default=None, cast=str):
    for k in keys:
        v = os.getenv(k)
        if v is not None and v != "":
            try:
                return cast(v)
            except Exception:
                return default
    return default

class Config:
    """Centralized configuration management"""
    DB_CONFIG = {
        'password': getenv_any(['DB_PASSWORD', 'MYSQL_PASSWORD', 'MYSQL_ROOT_PASSWORD'], ""),
        'host': getenv_any(['DB_HOST', 'MYSQL_HOST'], "localhost"),
        'port': getenv_any(['DB_PORT', 'MYSQL_PORT'], 3306, int),
        'user': getenv_any(['DB_USER', 'MYSQL_USER'], "root"),
        'database': getenv_any(['DB_DATABASE', 'MYSQL_DATABASE'], "NHL")
    }
    
    AIRTABLE_CONFIG = {
        'api_key': os.getenv('AIRTABLE_API_KEY', ""),
        'base_id': os.getenv('AIRTABLE_BASE_ID', ""),
        'table_name': os.getenv('AIRTABLE_TABLE_NAME', "")
    }
    
    ODDS_API_CONFIG = {
        'api_key': os.getenv('ODDS_API_KEY', ""),
        'sport_key': os.getenv('ODDS_SPORT_KEY', "icehockey_nhl"),
        'regions': os.getenv('ODDS_REGIONS', "us"),
        'markets': os.getenv('ODDS_MARKETS', "h2h"),
        'bookmakers': os.getenv('ODDS_BOOKMAKERS', "draftkings"),
        'date_format': os.getenv('ODDS_DATE_FORMAT', "iso")
    }
    
    LOGGING_CONFIG = {
        'level': os.getenv('LOG_LEVEL', "DEBUG"),
        'file': os.getenv('LOG_FILE', "nhl_pipeline.log"),
        'max_bytes': int(os.getenv('LOG_MAX_BYTES', 5*1024*1024)),  # 5MB
        'backup_count': int(os.getenv('LOG_BACKUP_COUNT', 3))
    }
    
    SCHEDULER_CONFIG = {
        'retry_attempts': getenv_any(['SCHEDULER_RETRY_ATTEMPTS', 'RETRY_ATTEMPTS', 'MAX_RETRIES'], 3, int),
        'retry_delay': getenv_any(['SCHEDULER_RETRY_DELAY', 'RETRY_DELAY'], 300, int),  # seconds
        'run_window': {
            'start_hour': getenv_any(['SCHEDULER_START_HOUR', 'RUN_START_HOUR'], 16, int),  # 4 PM
            'end_hour': getenv_any(['SCHEDULER_END_HOUR', 'RUN_END_HOUR'], 1, int),         # 1 AM
            'interval_minutes': getenv_any(['SCHEDULER_INTERVAL', 'RUN_INTERVAL', 'SCRAPE_INTERVAL'], 15, int)
        },
        'no_data_cooldown_threshold': getenv_any(['NO_DATA_COOLDOWN_THRESHOLD'], 3, int),
        'no_data_cooldown_seconds': getenv_any(['NO_DATA_COOLDOWN_SECONDS'], 3600, int)
    }
    
    NOTIFICATION_CONFIG = {
        'email': {
            'smtp_server': os.getenv('SMTP_SERVER'),
            'smtp_port': int(os.getenv('SMTP_PORT', 587)),
            'sender_email': os.getenv('SENDER_EMAIL'),
            'recipient_emails': os.getenv('RECIPIENT_EMAILS') or os.getenv('RECIPIENT_EMAIL', '')
                .replace(';', ',').split(',')
        },
        'slack': {
            'webhook_url': os.getenv('SLACK_WEBHOOK_URL')
        }
    }
    
    MONEYPUCK_CONFIG = {
        'base_url': os.getenv('MONEYPUCK_BASE_URL', "https://moneypuck.com"),
        'predictions_path': os.getenv('MONEYPUCK_PREDICTIONS_PATH', "/moneypuck/dates")
    }
    
    MONEYPUCK_BASE_URL = MONEYPUCK_CONFIG['base_url']
    MONEYPUCK_PREDICTIONS_PATH = MONEYPUCK_CONFIG['predictions_path']
    USE_UPSERT = os.getenv('USE_UPSERT', 'true').lower() in ('1', 'true', 'yes')

    CACHE_MAX_SIZE = getenv_any(['CACHE_MAX_SIZE'], 1000, int)
    CACHE_TTL = getenv_any(['CACHE_TTL'], 3600, int)
    TIMEZONE = os.getenv('TZ', 'America/New_York')

# -----------------------------------------------------------------------------
# Database Connection
# -----------------------------------------------------------------------------
class DBConnector:
    """Manages database connections and operations."""
    
    def __init__(self):
        self.connection = None
        self.engine = None
        self.connect()
        
    def connect(self):
        """Establish database connection."""
        try:
            # Create SingleStore connection
            self.connection = s2.connect(
                host=Config.DB_CONFIG['host'],
                port=Config.DB_CONFIG['port'],
                user=Config.DB_CONFIG['user'],
                password=Config.DB_CONFIG['password'],
                database=Config.DB_CONFIG['database']
            )
            
            # Create SQLAlchemy engine for SingleStore
            connection_string = f"mysql+pymysql://{Config.DB_CONFIG['user']}:{Config.DB_CONFIG['password']}@{Config.DB_CONFIG['host']}:{Config.DB_CONFIG['port']}/{Config.DB_CONFIG['database']}"
            self.engine = create_engine(
                connection_string,
                poolclass=QueuePool,
                pool_size=5,
                max_overflow=10
            )
            
            logger.info("Database connection established successfully")
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            raise
            
    def get_connection(self):
        """Get the database connection."""
        if not self.connection or not self.connection.is_connected():
            self.connect()
        return self.connection
        
    def get_engine(self):
        """Get the SQLAlchemy engine."""
        if not self.engine:
            self.connect()
        return self.engine
        
    def close(self):
        """Close database connections."""
        if self.connection:
            self.connection.close()
        if self.engine:
            self.engine.dispose()

# -----------------------------------------------------------------------------
# Cache Management
# -----------------------------------------------------------------------------
class CacheManager:
    """Manages caching of frequently accessed data."""
    
    def __init__(self, maxsize=1000, ttl=3600):
        self.cache = {}
        self.maxsize = maxsize
        self.ttl = ttl
        self.lock = Lock()
        
    def get(self, key):
        """Get a value from the cache."""
        with self.lock:
            if key in self.cache:
                value, timestamp = self.cache[key]
                if time.time() - timestamp <= self.ttl:
                    return value
                else:
                    del self.cache[key]
            return None
            
    def set(self, key, value):
        """Set a value in the cache."""
        with self.lock:
            if len(self.cache) >= self.maxsize:
                # Remove oldest item
                oldest_key = min(self.cache.keys(), key=lambda k: self.cache[k][1])
                del self.cache[oldest_key]
            self.cache[key] = (value, time.time())
            
    def clear(self):
        """Clear all items from the cache."""
        with self.lock:
            self.cache.clear()

# -----------------------------------------------------------------------------
# Logging Setup (refactored)
# -----------------------------------------------------------------------------
logger = logging.getLogger("NHLPredictionLogger")

def configure_logging():
    """Configure logging handlers once."""
    logger.setLevel(getattr(logging, Config.LOGGING_CONFIG['level'].upper()))
    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    log_dir = os.getenv("LOG_DIR", os.path.join(os.path.dirname(__file__), "logs"))
    os.makedirs(log_dir, exist_ok=True)
    log_file = os.path.join(log_dir, "nhl_pipeline.log")

    # Clear existing handlers to avoid duplicates
    for h in list(logger.handlers):
        logger.removeHandler(h)

    file_handler = RotatingFileHandler(
        log_file,
        maxBytes=10*1024*1024,
        backupCount=5
    )
    file_handler.setLevel(getattr(logging, Config.LOGGING_CONFIG['level'].upper()))
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(getattr(logging, Config.LOGGING_CONFIG['level'].upper()))
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

def shutdown_logging():
    """Close and remove handlers to avoid ResourceWarnings."""
    for h in list(logger.handlers):
        try:
            h.close()
        finally:
            logger.removeHandler(h)

# -----------------------------------------------------------------------------
# Pipeline Scheduler
# -----------------------------------------------------------------------------
class PipelineScheduler:
    """Manages scheduled runs of the pipeline."""
    
    def __init__(self):
        self.tz = ZoneInfo(Config.TIMEZONE)
        self.scheduler = BackgroundScheduler(timezone=self.tz)
        self.max_retries = Config.SCHEDULER_CONFIG['retry_attempts']
        self.retry_delay = Config.SCHEDULER_CONFIG['retry_delay']
        self.no_data_cooldown_threshold = Config.SCHEDULER_CONFIG['no_data_cooldown_threshold']
        self.no_data_cooldown_seconds = Config.SCHEDULER_CONFIG['no_data_cooldown_seconds']
        self._consecutive_no_data = 0
        self._cooldown_until_ts = 0.0
        
    def schedule_pipeline(self):
        """Schedule pipeline runs throughout the day."""
        # Run every 15 minutes
        self.scheduler.add_job(
            self.run_pipeline,
            'interval',
            minutes=Config.SCHEDULER_CONFIG['run_window']['interval_minutes']
        )
        self.scheduler.start()
        
    def run_pipeline(self):
        """Run the pipeline with retry logic."""
        # Check if we're within the run window (4 PM - 1 AM ET)
        current_hour = datetime.datetime.now(self.tz).hour
        start_hour = Config.SCHEDULER_CONFIG['run_window']['start_hour']
        end_hour = Config.SCHEDULER_CONFIG['run_window']['end_hour']
        
        # Cooldown check
        now_ts = time.time()
        if now_ts < self._cooldown_until_ts:
            logger.info(f"In cooldown for {int(self._cooldown_until_ts - now_ts)}s due to repeated no-data; skipping run")
            return

        # Handle the case where the window spans midnight
        if start_hour > end_hour:
            if current_hour >= start_hour or current_hour <= end_hour:
                result = self._execute_pipeline()
                self._handle_result(result)
        else:
            if start_hour <= current_hour <= end_hour:
                result = self._execute_pipeline()
                self._handle_result(result)

    def _handle_result(self, result: str):
        if result in ('no_data', 'live_only'):
            self._consecutive_no_data += 1
            if self._consecutive_no_data >= self.no_data_cooldown_threshold:
                self._cooldown_until_ts = time.time() + self.no_data_cooldown_seconds
                logger.info(f"Entering cooldown for {self.no_data_cooldown_seconds}s after {self._consecutive_no_data} consecutive no-data runs")
                self._consecutive_no_data = 0
        elif result == 'success':
            self._consecutive_no_data = 0
            self._cooldown_until_ts = 0.0
        else:
            # on error, do not change counters
            pass
     
    def _execute_pipeline(self):
        """Execute the pipeline with retries."""
        for attempt in range(self.max_retries):
            try:
                return main()
            except Exception as e:
                logger.error(f"Pipeline attempt {attempt + 1} failed: {e}")
                if attempt < self.max_retries - 1:
                    time.sleep(self.retry_delay)
        return 'error'

# -----------------------------------------------------------------------------
# Starter Tracking
# -----------------------------------------------------------------------------
class StarterTracker:
    """Tracks starter information and sends notifications."""
    
    def __init__(self):
        self.starter_cache = CacheManager(maxsize=100)
        self.notification_threshold = 2  # hours before game
        
    def check_starter_status(self, game):
        """Check if both starters are confirmed and notify if needed."""
        has_both_starters = (
            game['Starter_1'] and game['Starter_2'] and
            game['Starter_1'].strip() and game['Starter_2'].strip()
        )
        
        if has_both_starters:
            self._notify_starters_confirmed(game)
            return True
        return False
        
    def _notify_starters_confirmed(self, game):
        """Send notification when starters are confirmed."""
        message = (
            f"Starters confirmed for {game['Team_1_Name']} vs {game['Team_2_Name']}:\n"
            f"{game['Team_1_Name']}: {game['Starter_1']} ({game['Source_1']})\n"
            f"{game['Team_2_Name']}: {game['Starter_2']} ({game['Source_2']})"
        )
        # Implement notification logic (email, Slack, etc.)
        logger.info(f"Starters confirmed: {message}")

# -----------------------------------------------------------------------------
# Error Handling
# -----------------------------------------------------------------------------
class PipelineErrorHandler:
    """Handles errors and implements recovery strategies."""
    
    def __init__(self):
        self.error_counts = defaultdict(int)
        self.max_errors = 5
        self.error_window = 3600  # 1 hour
        
    def handle_error(self, error, context):
        """Handle errors with appropriate recovery actions."""
        error_key = f"{type(error).__name__}_{context}"
        self.error_counts[error_key] += 1
        
        if self.error_counts[error_key] >= self.max_errors:
            self._escalate_error(error, context)
        else:
            self._log_error(error, context)
            
    def _escalate_error(self, error, context):
        """Escalate critical errors for immediate attention."""
        logger.error(f"Critical error in {context}: {error}")
        # Implement escalation logic (email, SMS, etc.)
        
    def _log_error(self, error, context):
        """Log non-critical errors."""
        logger.warning(f"Error in {context}: {error}")

# -----------------------------------------------------------------------------
# Database State Management
# -----------------------------------------------------------------------------
class DatabaseStateManager:
    """Manages database state and handles conflicts."""
    
    def __init__(self, db_connector):
        self.db_connector = db_connector
        self.lock_timeout = 300  # 5 minutes
        self.active_locks = {}
        
    def acquire_lock(self, game_id):
        """Acquire a lock for processing a specific game."""
        if game_id in self.active_locks:
            if time.time() - self.active_locks[game_id] < self.lock_timeout:
                return False
        self.active_locks[game_id] = time.time()
        return True
        
    def release_lock(self, game_id):
        """Release the lock for a game."""
        if game_id in self.active_locks:
            del self.active_locks[game_id]
        
    def check_duplicate(self, game_data):
        """Check for duplicate entries before insertion."""
        try:
            repo = PredictionRepository(self.db_connector)
            existing_uuids = repo.fetch_existing_uuids()
            return game_data['UUID'] in existing_uuids
        except Exception as e:
            logger.error(f"Error checking for duplicates: {e}")
            return False

# -----------------------------------------------------------------------------
# Metrics Collection
# -----------------------------------------------------------------------------
class MetricsCollector:
    """Collects and tracks pipeline metrics."""
    
    def __init__(self):
        self.metrics = defaultdict(int)
        self.start_time = time.time()
        
    def increment(self, metric_name, value=1):
        """Increment a metric counter."""
        self.metrics[metric_name] += value
        
    def get_metric(self, metric_name):
        """Get a metric value."""
        return self.metrics.get(metric_name, 0)
        
    def get_uptime(self):
        """Get uptime as timedelta."""
        return timedelta(seconds=time.time() - self.start_time)
        
    def reset(self):
        """Reset all metrics."""
        self.metrics.clear()
        self.start_time = time.time()
        
    def get_metrics(self):
        """Get all current metrics."""
        metrics = dict(self.metrics)
        metrics['uptime'] = self.get_uptime()
        return metrics

# -----------------------------------------------------------------------------
# Pipeline Monitoring
# -----------------------------------------------------------------------------
class PipelineMonitor:
    """Monitors pipeline health and performance."""
    
    def __init__(self):
        self.metrics = MetricsCollector()
        self.health_checks = []
        
    def add_health_check(self, check_func):
        """Add a health check function."""
        self.health_checks.append(check_func)
        
    def run_health_checks(self):
        """Run all registered health checks."""
        results = []
        for check in self.health_checks:
            try:
                result = check()
                results.append({"check": check.__name__, "status": "pass" if result else "fail"})
            except Exception as e:
                results.append({"check": check.__name__, "status": "error", "message": str(e)})
        return results

# -----------------------------------------------------------------------------
# MoneyPuck Scraping
# -----------------------------------------------------------------------------
class MoneyPuckScraper:
    """Scrapes and processes NHL predictions from MoneyPuck."""
    
    def __init__(self):
        self.base_url = Config.MONEYPUCK_BASE_URL
        self.session = requests.Session()
        self.cache = CacheManager(maxsize=Config.CACHE_MAX_SIZE, ttl=Config.CACHE_TTL)
        # Configure retries and headers for robustness
        retry = Retry(
            total=3,
            connect=3,
            read=3,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",)
        )
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0 Safari/537.36"
        })
        # Ensure bound methods exist even if older definitions were out of class
        self.fetch_predictions = self._fetch_predictions_impl
        self.validate_predictions = self._validate_predictions_impl

    def _fetch_predictions_impl(self, date=None):
        import re as _re
        from bs4 import BeautifulSoup as _BS
        import pandas as _pd
        import datetime as _dt

        def _classify_phase(text: str) -> str:
            t = (text or '').strip().lower()
            if 'final' in t:
                return 'final'
            if 'preview' in t:
                return 'pregame'
            # Detect scheduled time strings like "7:30 PM ET"
            if _re.search(r"\b\d{1,2}:\d{2}\s*(am|pm)(\s*(et|ct|mt|pt))?\b", t):
                return 'pregame'
            return 'live'

        def _parse_result(result: str):
            s = (result or '').strip()
            if 'Preview' in s:
                status = s.replace('Preview', '').strip()
                return ('', '', status)
            m = _re.match(r'(\d+)\s*-\s*(\d+)(.*)', s)
            if 'Final' in s:
                if m:
                    return (m.group(1).strip(), m.group(2).strip(), m.group(3).strip())
                return ('', '', s)
            if 'Overtime' in s:
                if m:
                    return (m.group(1).strip(), m.group(2).strip(), m.group(3).strip())
                return ('', '', s)
            if m:
                t1, t2, st = m.group(1).strip(), m.group(2).strip(), m.group(3).strip()
                st = t2[-1] + st
                t2 = t2[:-1]
                return (t1, t2, st)
            return ('', '', s)

        if not date:
            date = _dt.datetime.now().strftime('%Y%m%d')

        cache_key = f'predictions_{date}'
        cached = self.cache.get(cache_key)
        if cached is not None:
            return cached

        try:
            url = f"{self.base_url}/moneypuck/dates/{date}.htm"
            resp = self.session.get(url)
            resp.raise_for_status()
            soup = _BS(resp.text, 'html.parser')
            table = soup.find('table')
            if table is None:
                empty = _pd.DataFrame(columns=[
                    'DateTime','SourceDate','UUID','Team_1_Name','Team_1_Prediction','Team_1_Score',
                    'Status','Phase','Team_2_Score','Team_2_Prediction','Team_2_Name','Starter_1','Source_1','Starter_2','Source_2'
                ])
                self.cache.set(cache_key, empty)
                return empty

            rows = []
            for tr in table.find_all('tr'):
                tds = tr.find_all('td')
                if len(tds) != 5:
                    continue
                data = [td.find('img')['alt'] if td.find('img') else td.get_text(strip=True) for td in tds]
                if not any(bool(x) for x in data):
                    continue
                rows.append(data)

            df = _pd.DataFrame(rows, columns=['Team_1_Prediction','Team_1_Name','Result','Team_2_Name','Team_2_Prediction'])
            parsed = df['Result'].apply(_parse_result)
            parsed_df = _pd.DataFrame(parsed.tolist(), columns=['Team_1_Score','Team_2_Score','Status'])
            df = _pd.concat([df.reset_index(drop=True), parsed_df.reset_index(drop=True)], axis=1)
            # Recompute Phase based on parsed Status (more reliable)
            df['Phase'] = df['Status'].apply(_classify_phase)

            # Extract numeric percents
            def _extract(text: str) -> str:
                m = _re.search(r'(\d+(?:\.\d+)?)', text or '')
                return m.group(1) if m else ''
            df['Team_1_Prediction'] = df['Team_1_Prediction'].apply(_extract)
            df['Team_2_Prediction'] = df['Team_2_Prediction'].apply(_extract)

            # Starters/sources
            def _starter_source(raw: str):
                raw = raw or ''
                s1 = None; sc = None
                sm = _re.search(r'Starter:\s*([^\n\r:]+?)(?:\s+Source:|$)', raw, flags=_re.IGNORECASE)
                if sm: s1 = sm.group(1).strip().upper()
                scm = _re.search(r'Source:\s*([^\s]+)', raw, flags=_re.IGNORECASE)
                if scm: sc = scm.group(1).strip()
                return s1, sc
            raw1 = df['Team_1_Prediction']
            raw2 = df['Team_2_Prediction']
            ss1 = raw1.apply(_starter_source)
            df['Starter_1'] = ss1.apply(lambda t: t[0])
            df['Source_1'] = ss1.apply(lambda t: t[1])
            ss2 = raw2.apply(_starter_source)
            df['Starter_2'] = ss2.apply(lambda t: t[0])
            df['Source_2'] = ss2.apply(lambda t: t[1])

            df['DateTime'] = [_dt.datetime.now()] * len(df)
            df['SourceDate'] = date
            df['UUID'] = (date + df['Team_1_Name'].str[:3] + df['Team_1_Prediction'] + df['Status'].str[:4] + df['Team_2_Name'].str[:3] + df['Team_2_Prediction']).str.replace(' ', '')
            df = df[['DateTime','SourceDate','UUID','Team_1_Name','Team_1_Prediction','Team_1_Score','Status','Phase','Team_2_Score','Team_2_Prediction','Team_2_Name','Starter_1','Source_1','Starter_2','Source_2']]
            self.cache.set(cache_key, df)
            return df
        except requests.exceptions.HTTPError as e:
            if getattr(e, 'response', None) is not None and e.response.status_code == 404:
                empty = _pd.DataFrame(columns=['DateTime','SourceDate','UUID','Team_1_Name','Team_1_Prediction','Team_1_Score','Status','Phase','Team_2_Score','Team_2_Prediction','Team_2_Name','Starter_1','Source_1','Starter_2','Source_2'])
                self.cache.set(cache_key, empty)
                return empty
            raise

    def _validate_predictions_impl(self, predictions):
        if predictions.empty:
            raise ValidationError('No predictions data available')
        required = ['DateTime','UUID','Team_1_Name','Team_1_Prediction','Team_2_Name','Team_2_Prediction','Status']
        if not all(c in predictions.columns for c in required):
            raise ValidationError('Missing required columns in prediction data')
        if not all(0 <= float(p) <= 100 for p in predictions['Team_1_Prediction'].dropna()):
            raise ValidationError('Team 1 predictions must be between 0 and 100')
        if not all(0 <= float(p) <= 100 for p in predictions['Team_2_Prediction'].dropna()):
            raise ValidationError('Team 2 predictions must be between 0 and 100')

    def _configure_session(self):
        """Configure retries and headers for robustness."""
        retry = Retry(
            total=3,
            connect=3,
            read=3,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",)
        )
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0 Safari/537.36"
        })

    @staticmethod
    def classify_phase(status_text: str) -> str:
        """Classify the game phase based on status string.
        Returns one of: 'pregame', 'final', 'live'.
        """
        text = (status_text or "").strip().lower()
        if "final" in text:
            return "final"
        if "preview" in text:
            return "pregame"
        import re as _re
        if _re.search(r"\b\d{1,2}:\d{2}\s*(am|pm)(\s*(et|ct|mt|pt))?\b", text):
            return "pregame"
        return "live"
        
    def parse_result(self, result):
        """Parse the game result string into scores and status."""
        result = (result or '').strip()
        if 'Preview' in result:
            status = result.replace('Preview', '').strip()
            return ('', '', status)
        
        ongoing_match = re.match(r'(\d+)\s*-\s*(\d+)(.*)', result)
        if 'Final' in result:
            if ongoing_match:
                team_1_score = ongoing_match.group(1).strip()
                team_2_score = ongoing_match.group(2).strip()
                status = ongoing_match.group(3).strip()
                return (team_1_score, team_2_score, status)
            # Final with no explicit scores
            return ('', '', result)
        
        if 'Overtime' in result:
            if ongoing_match:
                team_1_score = ongoing_match.group(1).strip()
                team_2_score = ongoing_match.group(2).strip()
                status = ongoing_match.group(3).strip()
                return (team_1_score, team_2_score, status)
            return ('', '', result)

        if ongoing_match:
            team_1_score = ongoing_match.group(1).strip()
            team_2_score = ongoing_match.group(2).strip()
            status = ongoing_match.group(3).strip()

            # Correct Score
            status = team_2_score[-1]+status
            team_2_score = team_2_score[:-1]
            return (team_1_score, team_2_score, status)
        return ('', '', result)
        
    def fetch_predictions(self, date=None):
        """Fetch predictions for a specific date."""
        if not date:
            date = datetime.datetime.now().strftime("%Y%m%d")
            
        cache_key = f"predictions_{date}"
        cached_data = self.cache.get(cache_key)
        if cached_data:
            return cached_data
            
        try:
            url = f"{self.base_url}/moneypuck/dates/{date}.htm"
            response = self.session.get(url)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.text, "html.parser")
            table = soup.find("table")
            if table is None:
                logger.info(f"No table found for date {date}; returning empty DataFrame")
                empty = pd.DataFrame(columns=[
                    "DateTime", "SourceDate", "UUID", "Team_1_Name", "Team_1_Prediction", "Team_1_Score",
                    "Status", "Team_2_Score", "Team_2_Prediction", "Team_2_Name", "Starter_1", "Source_1",
                    "Starter_2", "Source_2", "Phase"
                ])
                self.cache.set(cache_key, empty)
                return empty

            rows = []
            for row in table.find_all("tr"):
                cells = row.find_all("td")
                if len(cells) != 5:
                    continue
                row_data = [cell.find("img")["alt"] if cell.find("img") else cell.get_text(strip=True) for cell in cells]
                # Skip empty rows
                if not any(bool(x) for x in row_data):
                    continue
                rows.append(row_data)

            df = pd.DataFrame(rows, columns=["Team_1_Prediction", "Team_1_Name", "Result", "Team_2_Name", "Team_2_Prediction"])

            # Classify phase using parsed Status for reliability
            df['Phase'] = df['Status'].apply(self.classify_phase)
            # Parse results safely into scores and normalized status
            parsed = df['Result'].apply(self.parse_result)
            parsed_df = pd.DataFrame(parsed.tolist(), columns=['Team_1_Score', 'Team_2_Score', 'Status'])
            df = pd.concat([df.reset_index(drop=True), parsed_df.reset_index(drop=True)], axis=1)

            # Keep raw text for starter/source parsing
            df['Raw_1'] = df['Team_1_Prediction']
            df['Raw_2'] = df['Team_2_Prediction']
            # Parse Predictions robustly by extracting numeric percent
            def extract_percent(text: str) -> str:
                try:
                    m = re.search(r"(\d+(?:\.\d+)?)", text or "")
                    return m.group(1) if m else ""
                except Exception:
                    return ""
            
            df['Team_1_Prediction'] = df['Team_1_Prediction'].apply(extract_percent)
            df['Team_2_Prediction'] = df['Team_2_Prediction'].apply(extract_percent)

            # Parse Source
            def parse_starter_source(raw: str):
                raw = raw or ""
                starter = None
                source = None
                sm = re.search(r"Starter:\s*([^\n\r:]+?)(?:\s+Source:|$)", raw, flags=re.IGNORECASE)
                if sm:
                    starter = sm.group(1).strip().upper()
                scm = re.search(r"Source:\s*([^\s]+)", raw, flags=re.IGNORECASE)
                if scm:
                    source = scm.group(1).strip()
                return starter, source

            starters_sources = df['Raw_1'].apply(parse_starter_source)
            df['Starter_1'] = starters_sources.apply(lambda t: t[0])
            df['Source_1'] = starters_sources.apply(lambda t: t[1])
            starters_sources2 = df['Raw_2'].apply(parse_starter_source)
            df['Starter_2'] = starters_sources2.apply(lambda t: t[0])
            df['Source_2'] = starters_sources2.apply(lambda t: t[1])

            # Set DateTime column using a simpler approach
            df["DateTime"] = [datetime.datetime.now()] * len(df)
            df["SourceDate"] = date

            # Generate UUID
            df["UUID"] = (date + df["Team_1_Name"].str[:3] + df["Team_1_Prediction"] + 
                         df["Status"].str[:4] + df["Team_2_Name"].str[:3] + df["Team_2_Prediction"]).str.replace(' ', '')

            df = df[["DateTime", "SourceDate", "UUID", "Team_1_Name", "Team_1_Prediction", "Team_1_Score", 
                    "Status", "Phase", "Team_2_Score", "Team_2_Prediction", "Team_2_Name", 
                    "Starter_1", "Source_1", "Starter_2", "Source_2"]]
            
            self.cache.set(cache_key, df)
            return df
        except requests.exceptions.HTTPError as e:
            if getattr(e, 'response', None) is not None and e.response.status_code == 404:
                logger.info(f"No MoneyPuck page for date {date} (404); returning empty DataFrame")
                empty = pd.DataFrame(columns=[
                    "DateTime", "SourceDate", "UUID", "Team_1_Name", "Team_1_Prediction", "Team_1_Score",
                    "Status", "Phase", "Team_2_Score", "Team_2_Prediction", "Team_2_Name", "Starter_1", "Source_1",
                    "Starter_2", "Source_2"
                ])
                self.cache.set(cache_key, empty)
                return empty
            logger.error(f"HTTP error fetching predictions: {e}")
            raise ScrapingError(f"Failed to fetch predictions: {str(e)}")
        except Exception as e:
            logger.error(f"Error fetching predictions: {e}")
            raise ScrapingError(f"Failed to fetch predictions: {str(e)}")
            
    def validate_predictions(self, predictions):
        """Validate the predictions data."""
        if predictions.empty:
            raise ValidationError("No predictions data available")
            
        required_columns = ["DateTime", "UUID", "Team_1_Name", "Team_1_Prediction", 
                          "Team_2_Name", "Team_2_Prediction", "Status"]
        if not all(col in predictions.columns for col in required_columns):
            raise ValidationError("Missing required columns in prediction data")
            
        # Validate prediction values
        if not all(0 <= float(p) <= 100 for p in predictions['Team_1_Prediction'].dropna()):
            raise ValidationError("Team 1 predictions must be between 0 and 100")
        if not all(0 <= float(p) <= 100 for p in predictions['Team_2_Prediction'].dropna()):
            raise ValidationError("Team 2 predictions must be between 0 and 100")

# -----------------------------------------------------------------------------
# Database Operations
# -----------------------------------------------------------------------------
class PredictionRepository:
    """Handles database operations for predictions."""
    
    def __init__(self, db_connector):
        self.db_connector = db_connector
        
    def migrate_schema(self):
        """Ensure required columns and indexes exist for efficient upserts and tracking."""
        engine = self.db_connector.get_engine()
        with engine.begin() as conn:
            # Snapshots table (for time-series tracking of pregame and final rows)
            conn.execute(text(
                """
                CREATE TABLE IF NOT EXISTS moneypuck_prediction_snapshots (
                  id BIGINT AUTO_INCREMENT PRIMARY KEY,
                  CapturedAt TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
                  SourceDate VARCHAR(8) NULL,
                  GameKey VARCHAR(255) NULL,
                  Team_1_Name VARCHAR(255) NULL,
                  Team_1_Prediction VARCHAR(16) NULL,
                  Team_1_Score VARCHAR(16) NULL,
                  Status VARCHAR(255) NULL,
                  Phase VARCHAR(16) NULL,
                  Team_2_Score VARCHAR(16) NULL,
                  Team_2_Prediction VARCHAR(16) NULL,
                  Team_2_Name VARCHAR(255) NULL,
                  Starter_1 VARCHAR(255) NULL,
                  Source_1 VARCHAR(255) NULL,
                  Starter_2 VARCHAR(255) NULL,
                  Source_2 VARCHAR(255) NULL
                )
                """
            ))
            # View: last pregame snapshot per game/date (SingleStore-safe)
            try:
                conn.execute(text("DROP VIEW IF EXISTS vw_moneypuck_last_pregame"))
            except Exception:
                pass
            conn.execute(text(
                """
                CREATE VIEW vw_moneypuck_last_pregame AS
                SELECT s.*
                FROM moneypuck_prediction_snapshots s
                JOIN (
                  SELECT SourceDate, GameKey, MAX(CapturedAt) AS max_cap
                  FROM moneypuck_prediction_snapshots
                  WHERE Phase = 'pregame'
                  GROUP BY SourceDate, GameKey
                ) t
                  ON s.SourceDate = t.SourceDate
                 AND s.GameKey = t.GameKey
                 AND s.CapturedAt = t.max_cap
                WHERE s.Phase = 'pregame'
                """
            ))

            # Finals archive table: last season of final games
            try:
                conn.execute(text(
                    """
                    CREATE ROWSTORE TABLE IF NOT EXISTS moneypuck_final_games (
                      SourceDate VARCHAR(8) NOT NULL,
                      Team_1_Name VARCHAR(255) NOT NULL,
                      Team_1_Score SMALLINT NULL,
                      Team_2_Name VARCHAR(255) NOT NULL,
                      Team_2_Score SMALLINT NULL,
                      Status VARCHAR(255) NULL,
                      DateTime TIMESTAMP NULL,
                      created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
                      updated_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                      PRIMARY KEY (SourceDate, Team_1_Name, Team_2_Name)
                    )
                    """
                ))
            except Exception:
                # Fallback without ROWSTORE keyword if not supported in this version
                conn.execute(text(
                    """
                    CREATE TABLE IF NOT EXISTS moneypuck_final_games (
                      SourceDate VARCHAR(8) NOT NULL,
                      Team_1_Name VARCHAR(255) NOT NULL,
                      Team_1_Score SMALLINT NULL,
                      Team_2_Name VARCHAR(255) NOT NULL,
                      Team_2_Score SMALLINT NULL,
                      Status VARCHAR(255) NULL,
                      DateTime TIMESTAMP NULL,
                      created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
                      updated_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                      PRIMARY KEY (SourceDate, Team_1_Name, Team_2_Name)
                    )
                    """
                ))

            # Pregame + Final combined table
            try:
                conn.execute(text(
                    """
                    CREATE ROWSTORE TABLE IF NOT EXISTS moneypuck_pregame_final (
                      SourceDate VARCHAR(8) NOT NULL,
                      Team_1_Name VARCHAR(255) NOT NULL,
                      Team_2_Name VARCHAR(255) NOT NULL,
                      Team_1_Pregame DECIMAL(5,2) NULL,
                      Team_2_Pregame DECIMAL(5,2) NULL,
                      Starter_1 VARCHAR(255) NULL,
                      Starter_2 VARCHAR(255) NULL,
                      Team_1_Score SMALLINT NULL,
                      Team_2_Score SMALLINT NULL,
                      created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
                      updated_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                      PRIMARY KEY (SourceDate, Team_1_Name, Team_2_Name)
                    )
                    """
                ))
            except Exception:
                conn.execute(text(
                    """
                    CREATE TABLE IF NOT EXISTS moneypuck_pregame_final (
                      SourceDate VARCHAR(8) NOT NULL,
                      Team_1_Name VARCHAR(255) NOT NULL,
                      Team_2_Name VARCHAR(255) NOT NULL,
                      Team_1_Pregame DECIMAL(5,2) NULL,
                      Team_2_Pregame DECIMAL(5,2) NULL,
                      Starter_1 VARCHAR(255) NULL,
                      Starter_2 VARCHAR(255) NULL,
                      Team_1_Score SMALLINT NULL,
                      Team_2_Score SMALLINT NULL,
                      created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
                      updated_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                      PRIMARY KEY (SourceDate, Team_1_Name, Team_2_Name)
                    )
                    """
                ))
            # Check and add SourceDate column
            has_source_date = conn.execute(text(
                """
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND table_name = 'moneypuck_predictions'
                  AND column_name = 'SourceDate'
                """
            )).scalar() > 0
            if not has_source_date:
                conn.execute(text("ALTER TABLE moneypuck_predictions ADD COLUMN SourceDate VARCHAR(8) NULL"))
            # Backfill SourceDate from DateTime where possible
            try:
                conn.execute(text(
                    """
                    UPDATE moneypuck_predictions
                    SET SourceDate = DATE_FORMAT(
                        COALESCE(CAST(DateTime AS DATETIME), STR_TO_DATE(DateTime, '%Y-%m-%d %H:%i:%s')),
                        '%Y%m%d'
                    )
                    WHERE SourceDate IS NULL AND DateTime IS NOT NULL
                    """
                ))
            except Exception:
                pass

            # Ensure numeric types for prediction/score columns
            # Predictions: DECIMAL(5,2) NULL; Scores: SMALLINT NULL
            def ensure_column_type(column, target_sql):
                try:
                    conn.execute(text(f"ALTER TABLE moneypuck_predictions MODIFY COLUMN {column} {target_sql}"))
                except Exception as _e:
                    # Ignore if not applicable or already correct
                    pass

            ensure_column_type('Team_1_Prediction', 'DECIMAL(5,2) NULL')
            ensure_column_type('Team_2_Prediction', 'DECIMAL(5,2) NULL')
            ensure_column_type('Team_1_Score', 'SMALLINT NULL')
            ensure_column_type('Team_2_Score', 'SMALLINT NULL')

            # created_at / updated_at
            has_created = conn.execute(text(
                """
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND table_name = 'moneypuck_predictions'
                  AND column_name = 'created_at'
                """
            )).scalar() > 0
            if not has_created:
                conn.execute(text("ALTER TABLE moneypuck_predictions ADD COLUMN created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP"))

            has_updated = conn.execute(text(
                """
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND table_name = 'moneypuck_predictions'
                  AND column_name = 'updated_at'
                """
            )).scalar() > 0
            if not has_updated:
                conn.execute(text("ALTER TABLE moneypuck_predictions ADD COLUMN updated_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"))

            # Phase column (normalized from Status)
            has_phase = conn.execute(text(
                """
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND table_name = 'moneypuck_predictions'
                  AND column_name = 'Phase'
                """
            )).scalar() > 0
            if not has_phase:
                conn.execute(text("ALTER TABLE moneypuck_predictions ADD COLUMN Phase VARCHAR(16) NULL"))
            # Backfill Phase from Status (mirror classify_phase: preview->pregame, final->final, else live)
            conn.execute(text(
                """
                UPDATE moneypuck_predictions
                SET Phase = CASE
                  WHEN LOWER(COALESCE(Status,'')) LIKE '%final%' THEN 'final'
                  WHEN LOWER(COALESCE(Status,'')) LIKE '%preview%'
                       OR LOWER(COALESCE(Status,'')) REGEXP '[0-9]{1,2}:[0-9]{2}[[:space:]]*(am|pm)([[:space:]]*(et|ct|mt|pt))?'
                    THEN 'pregame'
                  ELSE 'live'
                END
                """
            ))
            # For final rows, remove predictions (align with current pipeline behavior)
            try:
                conn.execute(text(
                    """
                    UPDATE moneypuck_predictions
                    SET Team_1_Prediction = NULL,
                        Team_2_Prediction = NULL
                    WHERE Phase = 'final'
                    """
                ))
            except Exception:
                pass

            # Unique index on UUID (SingleStore-safe): drop any existing non-unique index on UUID first
            idx_rows = conn.execute(text(
                """
                SELECT index_name, non_unique, index_type
                FROM information_schema.statistics
                WHERE table_schema = DATABASE()
                  AND table_name = 'moneypuck_predictions'
                  AND column_name = 'UUID'
                """
            )).mappings().all()
            # Determine if a unique index already exists
            has_unique_uuid = any(int(r['non_unique']) == 0 for r in idx_rows)
            if not has_unique_uuid:
                # Drop a non-unique index on UUID if present
                for r in idx_rows:
                    if int(r['non_unique']) == 1:
                        conn.execute(text(f"ALTER TABLE moneypuck_predictions DROP INDEX {r['index_name']}"))
                # Add a BTREE unique index to avoid SingleStore HASH conflict
                try:
                    conn.execute(text("ALTER TABLE moneypuck_predictions ADD UNIQUE KEY uq_uuid (UUID) USING BTREE"))
                except Exception:
                    # Fallback without USING clause if not supported
                    conn.execute(text("ALTER TABLE moneypuck_predictions ADD UNIQUE KEY uq_uuid (UUID)"))

        logger.info("Database schema migration completed or already up to date")

    def insert_snapshots(self, predictions_df: pd.DataFrame):
        """Insert snapshot rows for audit/time-series tracking."""
        try:
            engine = self.db_connector.get_engine()
            snapshots = predictions_df.copy()
            # Compute a simple GameKey for grouping snapshots of the same game
            def game_key(row):
                t1 = (row.get('Team_1_Name') or '')[:3].upper()
                t2 = (row.get('Team_2_Name') or '')[:3].upper()
                return f"{row.get('SourceDate','')}_{t1}_VS_{t2}"
            snapshots['GameKey'] = snapshots.apply(game_key, axis=1)
            snapshots.rename(columns={'DateTime': 'CapturedAt'}, inplace=True)
            cols = [
                'CapturedAt','SourceDate','GameKey','Team_1_Name','Team_1_Prediction','Team_1_Score',
                'Status','Phase','Team_2_Score','Team_2_Prediction','Team_2_Name',
                'Starter_1','Source_1','Starter_2','Source_2'
            ]
            existing_cols = [c for c in cols if c in snapshots.columns]
            snapshots[existing_cols].to_sql(
                'moneypuck_prediction_snapshots',
                con=engine,
                if_exists='append',
                index=False
            )
            logger.info(f"Inserted {len(snapshots)} snapshot rows")
        except Exception as e:
            logger.warning(f"Failed to insert snapshots: {e}")

    def upsert_final_games(self, finals_df: pd.DataFrame) -> int:
        """Insert or update final games into moneypuck_final_games using SourceDate/team names as key."""
        if finals_df is None or finals_df.empty:
            return 0
        engine = self.db_connector.get_engine()
        df = finals_df.copy()
        # Keep only necessary columns
        cols = ['SourceDate', 'Team_1_Name', 'Team_1_Score', 'Team_2_Name', 'Team_2_Score', 'Status', 'DateTime']
        existing = [c for c in cols if c in df.columns]
        df = df[existing]
        # Ensure numeric scores
        for c in ['Team_1_Score', 'Team_2_Score']:
            if c in df.columns:
                df[c] = pd.to_numeric(df[c], errors='coerce').astype('Int64')
        records = df.to_dict(orient='records')
        placeholders = ", ".join([f":{c}" for c in existing])
        col_list = ", ".join(existing)
        set_update = ", ".join([f"{c} = VALUES({c})" for c in existing if c not in ('SourceDate','Team_1_Name','Team_2_Name')])
        sql = text(
            f"""
            INSERT INTO moneypuck_final_games ({col_list})
            VALUES ({placeholders})
            ON DUPLICATE KEY UPDATE {set_update}
            """
        )
        with engine.begin() as conn:
            conn.execute(sql, records)
        return len(df)

    def upsert_pregame_final_by_date(self, source_date: str) -> int:
        """Upsert combined pregame + final rows for a given date."""
        engine = self.db_connector.get_engine()
        insert_from_view = text(
            """
            INSERT INTO moneypuck_pregame_final (
              SourceDate, Team_1_Name, Team_2_Name, Team_1_Pregame, Team_2_Pregame, Starter_1, Starter_2, Team_1_Score, Team_2_Score
            )
            SELECT p.SourceDate,
                   p.Team_1_Name,
                   p.Team_2_Name,
                   CAST(p.Team_1_Prediction AS DECIMAL(5,2)) AS Team_1_Pregame,
                   CAST(p.Team_2_Prediction AS DECIMAL(5,2)) AS Team_2_Pregame,
                   p.Starter_1,
                   p.Starter_2,
                   f.Team_1_Score,
                   f.Team_2_Score
            FROM vw_moneypuck_last_pregame p
            JOIN moneypuck_final_games f
              ON f.SourceDate = p.SourceDate
             AND (
                 (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_1_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_2_Name)))
                 OR
                 (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_2_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_1_Name)))
             )
            WHERE p.SourceDate = :d
            ON DUPLICATE KEY UPDATE
              Team_1_Pregame = VALUES(Team_1_Pregame),
              Team_2_Pregame = VALUES(Team_2_Pregame),
              Starter_1 = VALUES(Starter_1),
              Starter_2 = VALUES(Starter_2),
              Team_1_Score = VALUES(Team_1_Score),
              Team_2_Score = VALUES(Team_2_Score),
              updated_at = CURRENT_TIMESTAMP
            """
        )

        # Fallback: derive pregame from moneypuck_predictions if snapshots are missing
        insert_from_predictions = text(
            """
            INSERT INTO moneypuck_pregame_final (
              SourceDate, Team_1_Name, Team_2_Name, Team_1_Pregame, Team_2_Pregame, Starter_1, Starter_2, Team_1_Score, Team_2_Score
            )
            SELECT p.SourceDate,
                   p.Team_1_Name,
                   p.Team_2_Name,
                   CAST(p.Team_1_Prediction AS DECIMAL(5,2)) AS Team_1_Pregame,
                   CAST(p.Team_2_Prediction AS DECIMAL(5,2)) AS Team_2_Pregame,
                   p.Starter_1,
                   p.Starter_2,
                   f.Team_1_Score,
                   f.Team_2_Score
            FROM (
              SELECT mp.*
              FROM moneypuck_predictions mp
              JOIN (
                SELECT SourceDate,
                       LEAST(UPPER(TRIM(Team_1_Name)), UPPER(TRIM(Team_2_Name))) AS t_min,
                       GREATEST(UPPER(TRIM(Team_1_Name)), UPPER(TRIM(Team_2_Name))) AS t_max,
                       MAX(DateTime) AS max_dt
                FROM moneypuck_predictions
                WHERE SourceDate = :d
                  AND (Phase = 'pregame' OR LOWER(COALESCE(Status,'')) REGEXP '[0-9]{1,2}:[0-9]{2}[[:space:]]*(am|pm)')
                GROUP BY SourceDate, t_min, t_max
              ) g
                ON mp.SourceDate = g.SourceDate
               AND (
                 (UPPER(TRIM(mp.Team_1_Name)) = g.t_min AND UPPER(TRIM(mp.Team_2_Name)) = g.t_max)
                 OR
                 (UPPER(TRIM(mp.Team_2_Name)) = g.t_min AND UPPER(TRIM(mp.Team_1_Name)) = g.t_max)
               )
               AND mp.DateTime = g.max_dt
            ) p
            JOIN moneypuck_final_games f
              ON f.SourceDate = p.SourceDate
             AND (
                 (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_1_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_2_Name)))
                 OR
                 (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_2_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_1_Name)))
             )
            WHERE p.SourceDate = :d
            ON DUPLICATE KEY UPDATE
              Team_1_Pregame = VALUES(Team_1_Pregame),
              Team_2_Pregame = VALUES(Team_2_Pregame),
              Starter_1 = VALUES(Starter_1),
              Starter_2 = VALUES(Starter_2),
              Team_1_Score = VALUES(Team_1_Score),
              Team_2_Score = VALUES(Team_2_Score),
              updated_at = CURRENT_TIMESTAMP
            """
        )

        total = 0
        with engine.begin() as conn:
            res1 = conn.execute(insert_from_view, {"d": source_date})
            rc1 = getattr(res1, 'rowcount', 0) or 0
            total += rc1
            # Always run fallback as well to fill gaps where snapshots are missing
            res2 = conn.execute(insert_from_predictions, {"d": source_date})
            rc2 = getattr(res2, 'rowcount', 0) or 0
            total += rc2
        return total
 
    def fetch_existing_uuids(self):
        """Fetch all existing UUIDs from the database."""
        try:
            engine = self.db_connector.get_engine()
            query = "SELECT UUID FROM moneypuck_predictions;"
            with engine.connect() as conn:
                existing = pd.read_sql(query, conn)
            return set(existing["UUID"].tolist())
        except Exception as e:
            logger.error(f"Error fetching existing UUIDs: {e}")
            raise DatabaseError(f"Failed to fetch existing UUIDs: {str(e)}")
        
    def insert_predictions(self, predictions_df):
        """Insert new predictions into the database."""
        try:
            engine = self.db_connector.get_engine()
            predictions_df.to_sql(
                'moneypuck_predictions',
                con=engine,
                if_exists='append',
                index=False
            )
            logger.info(f"Successfully inserted {len(predictions_df)} predictions")
        except Exception as e:
            logger.error(f"Error inserting predictions: {e}")
            raise DatabaseError(f"Failed to insert predictions: {str(e)}")
        
    def update_predictions(self, predictions_df):
        """Update existing predictions in the database."""
        try:
            engine = self.db_connector.get_engine()
            for _, row in predictions_df.iterrows():
                update_query = text("""
                    UPDATE moneypuck_predictions
                    SET Team_1_Prediction = :t1_pred,
                        Team_2_Prediction = :t2_pred,
                        Team_1_Score = :t1_score,
                        Team_2_Score = :t2_score,
                        Status = :status,
                        Starter_1 = :starter1,
                        Source_1 = :source1,
                        Starter_2 = :starter2,
                        Source_2 = :source2,
                        DateTime = :datetime
                    WHERE UUID = :uuid
                """)
                
                with engine.connect() as conn:
                    conn.execute(update_query, {
                        't1_pred': row['Team_1_Prediction'],
                        't2_pred': row['Team_2_Prediction'],
                        't1_score': row['Team_1_Score'],
                        't2_score': row['Team_2_Score'],
                        'status': row['Status'],
                        'starter1': row['Starter_1'],
                        'source1': row['Source_1'],
                        'starter2': row['Starter_2'],
                        'source2': row['Source_2'],
                        'datetime': row['DateTime'],
                        'uuid': row['UUID']
                    })
                    conn.commit()
            logger.info(f"Successfully updated {len(predictions_df)} predictions")
        except Exception as e:
            logger.error(f"Error updating predictions: {e}")
            raise DatabaseError(f"Failed to update predictions: {str(e)}")

    def upsert_predictions(self, predictions_df: pd.DataFrame):
        """Bulk upsert predictions using INSERT ... ON DUPLICATE KEY UPDATE.
        Falls back to insert/update split if upsert fails.
        """
        try:
            engine = self.db_connector.get_engine()

            # Ensure types are strings for SQL params where expected
            df = predictions_df.copy()
            # Build param dicts
            records = df.to_dict(orient='records')

            # Columns present in DataFrame to include
            columns = [
                'UUID', 'DateTime', 'SourceDate', 'Team_1_Name', 'Team_1_Prediction',
                'Team_1_Score', 'Status', 'Team_2_Score', 'Team_2_Prediction',
                'Team_2_Name', 'Starter_1', 'Source_1', 'Starter_2', 'Source_2'
            ]
            columns = [c for c in columns if c in df.columns]
            placeholders = ", ".join([f":{c}" for c in columns])
            col_list = ", ".join(columns)
            update_assignments = ", ".join([f"{c} = VALUES({c})" for c in columns if c != 'UUID'])

            sql = text(
                f"""
                INSERT INTO moneypuck_predictions ({col_list})
                VALUES ({placeholders})
                ON DUPLICATE KEY UPDATE {update_assignments}
                """
            )

            with engine.begin() as conn:
                conn.execute(sql, records)
            logger.info(f"Upserted {len(records)} predictions")
        except Exception as e:
            logger.warning(f"Upsert failed, falling back to insert/update: {e}")
            # Fallback to legacy flow
            try:
                existing_uuids = self.fetch_existing_uuids()
                new_df = predictions_df[~predictions_df['UUID'].isin(existing_uuids)]
                existing_df = predictions_df[predictions_df['UUID'].isin(existing_uuids)]
                if not new_df.empty:
                    self.insert_predictions(new_df)
                if not existing_df.empty:
                    self.update_predictions(existing_df)
            except Exception as e2:
                logger.error(f"Fallback insert/update also failed: {e2}")
                raise DatabaseError(str(e2))

    def fetch_last_pregame_by_date(self, source_date: str) -> pd.DataFrame:
        """Return last pregame snapshots for a given YYYYMMDD date."""
        engine = self.db_connector.get_engine()
        query = text(
            """
            SELECT *
            FROM vw_moneypuck_last_pregame
            WHERE SourceDate = :d
            ORDER BY GameKey
            """
        )
        with engine.connect() as conn:
            df = pd.read_sql(query, conn, params={"d": source_date})
        return df

# -----------------------------------------------------------------------------
# Main Function
# -----------------------------------------------------------------------------
def check_database_connection():
    """Health check for database connection."""
    try:
        db = DBConnector()
        conn = db.get_connection()
        return conn is not None and conn.is_connected()
    except Exception:
        return False

def check_moneypuck_availability():
    """Health check for MoneyPuck website."""
    try:
        response = requests.get(Config.MONEYPUCK_BASE_URL)
        return response.status_code == 200
    except Exception:
        return False

def main():
    """Main pipeline execution."""
    try:
        configure_logging()
        # Initialize components
        logger.info("Initializing pipeline components...")
        db_connector = DBConnector()
        db_state = DatabaseStateManager(db_connector)
        repo = PredictionRepository(db_connector)
        monitor = PipelineMonitor()
        starter_tracker = StarterTracker()
        scraper = MoneyPuckScraper()
        
        # Add health checks
        monitor.add_health_check(check_database_connection)
        monitor.add_health_check(check_moneypuck_availability)
        
        # Run health checks
        health_results = monitor.run_health_checks()
        all_passed = all(result['status'] == 'pass' for result in health_results)
        
        if not all_passed:
            failed_checks = [r for r in health_results if r['status'] != 'pass']
            error_msg = "Health checks failed: " + ", ".join(f"{c['check']}: {c['status']}" for c in failed_checks)
            logger.error(error_msg)
            raise PipelineError(error_msg)
            
        # Fetch and process predictions
        logger.info("Fetching predictions...")
        predictions_df = scraper.fetch_predictions()
        if predictions_df.empty:
            logger.info("No predictions available for the requested date; skipping DB operations")
            return 'no_data'
        # Keep only pregame predictions and final scores
        filtered_df = predictions_df[predictions_df['Phase'].isin(['pregame', 'final'])]
        if filtered_df.empty:
            logger.info("Only live games found; skipping DB operations")
            return 'live_only'
        # Do not store predictions for final games
        df_for_write = filtered_df.copy()
        if 'Phase' in df_for_write.columns:
            final_mask = df_for_write['Phase'] == 'final'
            if 'Team_1_Prediction' in df_for_write.columns and 'Team_2_Prediction' in df_for_write.columns:
                df_for_write.loc[final_mask, ['Team_1_Prediction', 'Team_2_Prediction']] = None
        
        # Derive run context
        source_dates = sorted(df_for_write['SourceDate'].dropna().unique().tolist())
        source_date = source_dates[0] if source_dates else None
        fetched_url = f"{Config.MONEYPUCK_BASE_URL}/moneypuck/dates/{source_date}.htm" if source_date else None
        start_ts = time.time()

        # Validate predictions
        logger.info("Validating predictions...")
        df_for_write = coerce_numeric_types(df_for_write)
        scraper.validate_predictions(df_for_write)
        
        # Prefer bulk upsert path
        if Config.USE_UPSERT:
            # Estimate insert vs update counts for logging
            try:
                existing_uuids = repo.fetch_existing_uuids()
                insert_count = int((~df_for_write['UUID'].isin(existing_uuids)).sum())
                update_count = int(len(df_for_write) - insert_count)
            except Exception:
                insert_count = update_count = None
            # Insert snapshots for tracking
            try:
                repo.insert_snapshots(df_for_write)
            except Exception:
                pass
            repo.upsert_predictions(df_for_write)
        else:
            existing_uuids = repo.fetch_existing_uuids()
            new_predictions = df_for_write[~df_for_write['UUID'].isin(existing_uuids)]
            if not new_predictions.empty:
                for _, prediction in new_predictions.iterrows():
                    logger.info(f"Processing prediction for {prediction['Team_1_Name']} vs {prediction['Team_2_Name']}")
                    starter_tracker.check_starter_status(prediction)
                try:
                    repo.insert_snapshots(new_predictions)
                except Exception:
                    pass
                repo.insert_predictions(new_predictions)
                logger.info(f"Inserted {len(new_predictions)} new predictions")
            existing_predictions = df_for_write[df_for_write['UUID'].isin(existing_uuids)]
            if not existing_predictions.empty:
                try:
                    repo.insert_snapshots(existing_predictions)
                except Exception:
                    pass
                repo.update_predictions(existing_predictions)
                logger.info(f"Updated {len(existing_predictions)} existing predictions")
            insert_count = int(len(new_predictions))
            update_count = int(len(existing_predictions))
        
        duration_ms = int((time.time() - start_ts) * 1000)
        logger.info(
            f"RunSummary source_date={source_date} url={fetched_url} total_rows={len(predictions_df)} "
            f"filtered_rows={len(df_for_write)} inserted={insert_count} updated={update_count} duration_ms={duration_ms}"
        )
        # Write heartbeat summary
        try:
            hb = {
                "timestamp": datetime.datetime.now(ZoneInfo(Config.TIMEZONE)).isoformat(),
                "source_date": source_date,
                "url": fetched_url,
                "total_rows": int(len(predictions_df)),
                "filtered_rows": int(len(df_for_write)),
                "inserted": int(insert_count) if insert_count is not None else None,
                "updated": int(update_count) if update_count is not None else None,
                "duration_ms": duration_ms,
            }
            log_dir = os.getenv("LOG_DIR", os.path.join(os.path.dirname(__file__), "logs"))
            os.makedirs(log_dir, exist_ok=True)
            with open(os.path.join(log_dir, "heartbeat.json"), "w", encoding="utf-8") as f:
                f.write(_json.dumps(hb, ensure_ascii=False))
            # Append to JSONL run history
            with open(os.path.join(log_dir, "run_history.jsonl"), "a", encoding="utf-8") as f:
                f.write(_json.dumps(hb, ensure_ascii=False) + "\n")
        except Exception as _e:
            logger.debug(f"Failed to write heartbeat: {_e}")
        logger.info("Pipeline run completed successfully")
        return 'success'
    except Exception as e:
        logger.error(f"Error in Main pipeline: {str(e)}")
        raise
    finally:
        if 'db_connector' in locals():
            db_connector.close()
        shutdown_logging()

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="NHL Predictions and Odds Processing")
    parser.add_argument("--no-filter-starters", action="store_true", help="Don't filter out games without confirmed starters")
    parser.add_argument("--no-filter-preview", action="store_true", help="Don't filter out games that have already started")
    parser.add_argument("--schedule", action="store_true", help="Run in scheduled mode")
    parser.add_argument("--scrape-only", action="store_true", help="Scrape and print predictions without DB operations")
    parser.add_argument("--date", help="Date in YYYYMMDD to fetch predictions (defaults to today)")
    parser.add_argument("--json", action="store_true", help="Output scrape results as JSON in scrape-only mode")
    parser.add_argument("--backfill", type=int, help="Scan back N days from today and process non-empty dates")
    parser.add_argument("--dry-run", action="store_true", help="When backfilling, do not write to DB; just report")
    parser.add_argument("--migrate-db", action="store_true", help="Run DB schema migration and exit")
    parser.add_argument("--report-last-pregame", action="store_true", help="Print last pregame snapshots for --date from snapshots view")
    args = parser.parse_args()

    # Validate date argument if provided
    if args.date:
        try:
            datetime.datetime.strptime(args.date, "%Y%m%d")
        except Exception:
            raise SystemExit(f"Invalid --date format: {args.date}. Expected YYYYMMDD.")
    if args.backfill is not None and args.backfill <= 0:
        raise SystemExit("--backfill must be a positive integer")

    if args.migrate_db:
        configure_logging()
        db_connector = DBConnector()
        repo = PredictionRepository(db_connector)
        repo.migrate_schema()
        print("Database schema migration completed.")
        shutdown_logging()
    elif args.report_last_pregame:
        if not args.date:
            raise SystemExit("--report-last-pregame requires --date YYYYMMDD")
        configure_logging()
        try:
            db_connector = DBConnector()
            repo = PredictionRepository(db_connector)
            df = repo.fetch_last_pregame_by_date(args.date)
            print(df.to_json(orient='records', date_format='iso'))
        finally:
            if 'db_connector' in locals():
                db_connector.close()
            shutdown_logging()
    elif args.schedule:
        configure_logging()
        scheduler = PipelineScheduler()
        scheduler.schedule_pipeline()
        scheduler.scheduler.start()
        try:
            while True:
                time.sleep(1)
        except (KeyboardInterrupt, SystemExit):
            scheduler.scheduler.shutdown()
    elif args.scrape_only:
        configure_logging()
        try:
            scraper = MoneyPuckScraper()
            if args.backfill:
                from datetime import datetime as _dt, timedelta as _td
                start = _dt.utcnow()
                total_rows = 0
                processed_dates = []
                for i in range(0, args.backfill):
                    d = (start - _td(days=i)).strftime('%Y%m%d')
                    df = scraper.fetch_predictions(d)
                    if not df.empty:
                        df = df[df['Phase'].isin(['pregame', 'final'])]
                    if df.empty:
                        continue
                    processed_dates.append(d)
                    total_rows += len(df)
                    if args.json:
                        print(df.to_json(orient='records', date_format='iso'))
                    else:
                        print({"date": d, "rows": len(df)})
                print({"processed_dates": processed_dates, "total_rows": total_rows})
            else:
                df = scraper.fetch_predictions(args.date)
                if not df.empty:
                    df = df[df['Phase'].isin(['pregame', 'final'])]
                # Optionally filter here based on flags
                if not args.no_filter_starters and not df.empty:
                    # Keep rows where both starters exist (if present)
                    def has_both(row):
                        s1 = str(row.get("Starter_1") or "").strip()
                        s2 = str(row.get("Starter_2") or "").strip()
                        return bool(s1 and s2)
                    if "Starter_1" in df.columns and "Starter_2" in df.columns:
                        df = df[df.apply(has_both, axis=1) | (~df["Starter_1"].notna() & ~df["Starter_2"].notna())]
                # Print output
                if args.json:
                    print(df.to_json(orient='records', date_format='iso'))
                else:
                    preview = df.head(10)
                    print({"rows": len(df)})
                    try:
                        cols = [c for c in [
                            "Team_1_Name", "Team_1_Prediction", "Status", "Phase", "Team_2_Prediction", "Team_2_Name", "Starter_1", "Starter_2"
                        ] if c in preview.columns]
                        print(preview[cols].to_string(index=False))
                    except Exception:
                        print(preview.to_string(index=False))
        except Exception as e:
            logger.error(f"Scrape-only failed: {e}")
            print({"scrape_error": str(e)})
        finally:
            shutdown_logging()
    else:
        if args.backfill:
            configure_logging()
            try:
                db_connector = DBConnector()
                repo = PredictionRepository(db_connector)
                scraper = MoneyPuckScraper()
                from datetime import datetime as _dt, timedelta as _td
                start = _dt.utcnow()
                for i in range(0, args.backfill):
                    d = (start - _td(days=i)).strftime('%Y%m%d')
                    df = scraper.fetch_predictions(d)
                    if not df.empty:
                        df = df[df['Phase'].isin(['pregame', 'final'])]
                        # Do not store predictions for final games
                        if not df.empty:
                            final_mask = df['Phase'] == 'final'
                            if 'Team_1_Prediction' in df.columns and 'Team_2_Prediction' in df.columns:
                                df.loc[final_mask, ['Team_1_Prediction', 'Team_2_Prediction']] = None
                    if df.empty:
                        logger.info(f"No data for backfill date {d}; skipping")
                        continue
                    try:
                        df = coerce_numeric_types(df)
                        scraper.validate_predictions(df)
                    except ValidationError as ve:
                        logger.warning(f"Validation failed for {d}: {ve}")
                        continue
                    if args.dry_run:
                        logger.info(f"Dry-run: would upsert {len(df)} rows for {d}")
                        print({"date": d, "rows": len(df)})
                    else:
                        if Config.USE_UPSERT:
                            repo.upsert_predictions(df)
                        else:
                            existing_uuids = repo.fetch_existing_uuids()
                            new_predictions = df[~df['UUID'].isin(existing_uuids)]
                            if not new_predictions.empty:
                                repo.insert_predictions(new_predictions)
                            existing_predictions = df[df['UUID'].isin(existing_uuids)]
                            if not existing_predictions.empty:
                                repo.update_predictions(existing_predictions)
                        logger.info(f"Backfilled {len(df)} rows for {d}")
            finally:
                if 'db_connector' in locals():
                    db_connector.close()
                shutdown_logging()
        else:
            main() 