#!/usr/bin/env python3
"""
Unit tests for the NHL MoneyPuck pipeline.

This test suite verifies the functionality of various components in the NHL MoneyPuck pipeline,
including configuration management, metrics collection, caching, data validation,
scraping, and pipeline monitoring.

The tests use Python's unittest framework and mocking to isolate components and test them independently.
"""

import unittest
import pandas as pd
import datetime
from datetime import datetime as dt, timedelta
from unittest.mock import patch, MagicMock
import requests
from bs4 import BeautifulSoup
import json
import os

from nhl_moneypuck_pipeline_v2 import (
    Config,
    MetricsCollector,
    CacheManager,
    DBConnector,
    PredictionRepository,
    MoneyPuckScraper,
    PipelineScheduler,
    StarterTracker,
    PipelineErrorHandler,
    DatabaseStateManager,
    PipelineMonitor
)

class TestConfig(unittest.TestCase):
    """Test the configuration management."""
    
    def setUp(self):
        """Set up test environment."""
        self.original_env = dict(os.environ)
        os.environ.clear()
        
    def tearDown(self):
        """Clean up test environment."""
        os.environ.clear()
        os.environ.update(self.original_env)
        
    def test_default_values(self):
        """Test that default values are used when environment variables are not set."""
        self.assertEqual(Config.DB_CONFIG['host'], "108.195.104.154")
        self.assertEqual(Config.DB_CONFIG['port'], 3306)
        self.assertEqual(Config.MONEYPUCK_CONFIG['base_url'], "https://moneypuck.com")
        
    def test_environment_variables(self):
        """Test that environment variables override defaults."""
        os.environ['DB_HOST'] = "test_host"
        os.environ['DB_PORT'] = "1234"
        os.environ['MONEYPUCK_BASE_URL'] = "test_url"
        
        # Reload the module to pick up new environment variables
        import importlib
        import nhl_moneypuck_pipeline_v2
        importlib.reload(nhl_moneypuck_pipeline_v2)
        
        self.assertEqual(nhl_moneypuck_pipeline_v2.Config.DB_CONFIG['host'], "test_host")
        self.assertEqual(nhl_moneypuck_pipeline_v2.Config.DB_CONFIG['port'], 1234)
        self.assertEqual(nhl_moneypuck_pipeline_v2.Config.MONEYPUCK_CONFIG['base_url'], "test_url")

class TestMetricsCollector(unittest.TestCase):
    """Test the metrics collection functionality."""
    
    def setUp(self):
        """Set up test environment."""
        self.metrics = MetricsCollector()
        
    def test_increment(self):
        """Test incrementing metrics."""
        self.metrics.increment('test_metric')
        self.assertEqual(self.metrics.get_metric('test_metric'), 1)
        
        self.metrics.increment('test_metric', 5)
        self.assertEqual(self.metrics.get_metric('test_metric'), 6)
        
    def test_reset(self):
        """Test resetting metrics."""
        self.metrics.increment('test_metric')
        self.metrics.reset()
        self.assertEqual(self.metrics.get_metric('test_metric'), 0)
        
    def test_uptime(self):
        """Test uptime calculation."""
        uptime = self.metrics.get_uptime()
        self.assertIsInstance(uptime, timedelta)
        self.assertGreater(uptime.total_seconds(), 0)

class TestCacheManager(unittest.TestCase):
    """Test the caching functionality."""
    
    def setUp(self):
        """Set up test environment."""
        self.cache = CacheManager(maxsize=2)
        
    def test_set_and_get(self):
        """Test setting and getting cache values."""
        self.cache.set('key1', 'value1')
        self.assertEqual(self.cache.get('key1'), 'value1')
        
    def test_maxsize(self):
        """Test maximum cache size."""
        self.cache.set('key1', 'value1')
        self.cache.set('key2', 'value2')
        self.cache.set('key3', 'value3')  # Should remove key1
        
        self.assertIsNone(self.cache.get('key1'))
        self.assertIsNotNone(self.cache.get('key2'))
        self.assertIsNotNone(self.cache.get('key3'))

class TestMoneyPuckScraper(unittest.TestCase):
    """Test the MoneyPuck scraping functionality."""
    
    def test_classify_phase(self):
        from nhl_moneypuck_pipeline_v2 import MoneyPuckScraper
        self.assertEqual(MoneyPuckScraper.classify_phase("Preview 7:00 PM ET"), "pregame")
        self.assertEqual(MoneyPuckScraper.classify_phase("Final (OT) Thursday April 24, 2025"), "final")
        self.assertEqual(MoneyPuckScraper.classify_phase("2 - 1 2nd Period 12:34"), "live")
        self.assertEqual(MoneyPuckScraper.classify_phase("") , "live")

    def test_session_configuration(self):
        from nhl_moneypuck_pipeline_v2 import MoneyPuckScraper, HTTPAdapter
        s = MoneyPuckScraper()
        self.assertIn('User-Agent', s.session.headers)
        self.assertIsInstance(s.session.adapters.get('https://'), HTTPAdapter)
        self.assertIsInstance(s.session.adapters.get('http://'), HTTPAdapter)

    @patch('requests.Session')
    @patch('datetime.datetime')
    def test_scrape(self, mock_datetime, mock_session_class):
        """Test scraping functionality with mock data."""
        # Mock datetime to return a fixed date
        mock_date = dt(2025, 4, 24)
        mock_datetime.now.return_value = mock_date
        
        # Mock session
        mock_session = MagicMock()
        mock_session_class.return_value = mock_session
        
        # Mock response
        mock_response = MagicMock()
        mock_response.text = """
        <table>
            <tr>
                <td>50% Chance of Winning: Starter: SMITH Source: @source1</td>
                <td>Team A</td>
                <td>Preview 7:00 PM ET</td>
                <td>Team B</td>
                <td>50% Chance of Winning: Starter: JONES Source: @source2</td>
            </tr>
            <tr>
                <td>55% Chance of Winning:</td>
                <td>Live A</td>
                <td>2 - 1 2nd Period 12:34</td>
                <td>Live B</td>
                <td>45% Chance of Winning:</td>
            </tr>
            <tr>
                <td>60% Chance of Winning:</td>
                <td>Final A</td>
                <td>Final Thursday April 24, 2025</td>
                <td>Final B</td>
                <td>40% Chance of Winning:</td>
            </tr>
        </table>
        """
        mock_session.get.return_value = mock_response
        
        # Create scraper and fetch predictions
        with patch('nhl_moneypuck_pipeline_v2.Config.MONEYPUCK_BASE_URL', 'https://moneypuck.com'):
            scraper = MoneyPuckScraper()
            df = scraper.fetch_predictions()
        
        # Verify the URL was constructed correctly
        expected_url = "https://moneypuck.com/moneypuck/dates/20250424.htm"
        mock_session.get.assert_called_once_with(expected_url)
        
        # Verify the DataFrame contents
        self.assertIsInstance(df, pd.DataFrame)
        # First row is pregame
        self.assertEqual(df.iloc[0]['Starter_1'], 'SMITH')
        self.assertEqual(df.iloc[0]['Source_1'], '@source1')
        self.assertEqual(df.iloc[0]['Starter_2'], 'JONES')
        self.assertEqual(df.iloc[0]['Source_2'], '@source2')
        self.assertEqual(df.iloc[0]['Phase'], 'pregame')
        # Second row is live
        self.assertEqual(df.iloc[1]['Phase'], 'live')
        # Third row is final
        self.assertEqual(df.iloc[2]['Phase'], 'final')

    @patch('requests.Session')
    def test_404_returns_empty(self, mock_session_class):
        """Ensure 404 HTTPError returns an empty DataFrame and not an exception."""
        from nhl_moneypuck_pipeline_v2 import MoneyPuckScraper
        mock_session = MagicMock()
        mock_resp = MagicMock()
        # Configure raise_for_status to raise HTTPError with response.status_code 404
        http_err = requests.HTTPError("404 Not Found")
        http_err.response = MagicMock(status_code=404)
        mock_resp.raise_for_status.side_effect = http_err
        mock_session.get.return_value = mock_resp
        mock_session_class.return_value = mock_session

        scraper = MoneyPuckScraper()
        df = scraper.fetch_predictions('20250101')
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(len(df), 0)

class TestPipelineScheduler(unittest.TestCase):
    """Test the pipeline scheduler functionality."""
    
    def setUp(self):
        """Set up test environment."""
        self.patcher = patch('nhl_moneypuck_pipeline_v2.BackgroundScheduler')
        self.mock_scheduler_class = self.patcher.start()
        self.mock_scheduler = MagicMock()
        self.mock_scheduler_class.return_value = self.mock_scheduler
        # Save and override run window to deterministic defaults
        from nhl_moneypuck_pipeline_v2 import Config
        self._orig_run_window = dict(Config.SCHEDULER_CONFIG['run_window'])
        Config.SCHEDULER_CONFIG['run_window'] = {
            'start_hour': 16,
            'end_hour': 1,
            'interval_minutes': 15,
        }
        
    def tearDown(self):
        """Clean up test environment."""
        self.patcher.stop()
        # Restore run window
        from nhl_moneypuck_pipeline_v2 import Config
        Config.SCHEDULER_CONFIG['run_window'] = self._orig_run_window
    
    def test_schedule_pipeline(self):
        """Test pipeline scheduling."""
        # Create and schedule the pipeline
        scheduler = PipelineScheduler()
        scheduler.schedule_pipeline()
        
        # Verify that add_job was called with appropriate arguments
        self.mock_scheduler.add_job.assert_called_once()
        args = self.mock_scheduler.add_job.call_args
        self.assertEqual(args[0][0], scheduler.run_pipeline)  # First positional arg should be the function
        self.assertEqual(args[0][1], 'interval')  # Second positional arg should be the trigger
        self.assertEqual(args[1]['minutes'], Config.SCHEDULER_CONFIG['run_window']['interval_minutes'])  # Minutes should be in kwargs
        self.mock_scheduler.start.assert_called_once()
    
    @patch('datetime.datetime')
    def test_run_pipeline_in_window(self, mock_datetime):
        """Test pipeline execution within the run window."""
        scheduler = PipelineScheduler()
        
        # Test during window (e.g., 6 PM)
        mock_datetime.now.return_value = dt(2025, 4, 24, 18, 0)  # 6 PM
        with patch.object(scheduler, '_execute_pipeline') as mock_execute:
            scheduler.run_pipeline()
            mock_execute.assert_called_once()
    
    @patch('datetime.datetime')
    def test_run_pipeline_outside_window(self, mock_datetime):
        """Test pipeline execution outside the run window."""
        scheduler = PipelineScheduler()
        
        # Test outside window (e.g., 2 PM)
        mock_datetime.now.return_value = dt(2025, 4, 24, 14, 0)  # 2 PM
        with patch.object(scheduler, '_execute_pipeline') as mock_execute:
            scheduler.run_pipeline()
            mock_execute.assert_not_called()

class TestStarterTracker(unittest.TestCase):
    """Test the starter tracking functionality."""
    
    def setUp(self):
        """Set up test environment."""
        self.tracker = StarterTracker()
        
    def test_check_starter_status(self):
        """Test starter status checking."""
        game = {
            'Team_1_Name': 'Team A',
            'Team_2_Name': 'Team B',
            'Starter_1': 'SMITH',
            'Starter_2': 'JONES',
            'Source_1': '@source1',
            'Source_2': '@source2'
        }
        self.assertTrue(self.tracker.check_starter_status(game))
        
        game['Starter_2'] = None
        self.assertFalse(self.tracker.check_starter_status(game))

class TestPipelineErrorHandler(unittest.TestCase):
    """Test the error handling functionality."""
    
    def setUp(self):
        """Set up test environment."""
        self.handler = PipelineErrorHandler()
        
    def test_handle_error(self):
        """Test error handling."""
        error = Exception("Test error")
        self.handler.handle_error(error, "test_context")
        self.assertEqual(self.handler.error_counts["Exception_test_context"], 1)

class TestDatabaseStateManager(unittest.TestCase):
    """Test the database state management functionality."""
    
    def setUp(self):
        """Set up test environment."""
        self.db_connector = MagicMock()
        self.state_manager = DatabaseStateManager(self.db_connector)
        
    def test_acquire_lock(self):
        """Test lock acquisition."""
        self.assertTrue(self.state_manager.acquire_lock("test_game"))
        self.assertFalse(self.state_manager.acquire_lock("test_game"))  # Already locked
        
    def test_release_lock(self):
        """Test lock release."""
        self.state_manager.acquire_lock("test_game")
        self.state_manager.release_lock("test_game")
        self.assertTrue(self.state_manager.acquire_lock("test_game"))  # Should be able to acquire again

class TestPipelineMonitor(unittest.TestCase):
    """Test the pipeline monitoring functionality."""
    
    def setUp(self):
        """Set up test environment."""
        self.monitor = PipelineMonitor()
        
    def test_health_checks(self):
        """Test health check functionality."""
        def passing_check():
            return True
            
        def failing_check():
            return False
            
        self.monitor.add_health_check(passing_check)
        results = self.monitor.run_health_checks()
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]['status'], 'pass')
        
        self.monitor.add_health_check(failing_check)
        results = self.monitor.run_health_checks()
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]['status'], 'pass')
        self.assertEqual(results[1]['status'], 'fail')

if __name__ == '__main__':
    unittest.main() 