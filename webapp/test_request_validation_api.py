"""Requests a person or client can get wrong must be refused, not crash the server.

Needs SPENDING_TEST_DATABASE_URL (a disposable local _test database); synthetic data only.
"""
import os
import unittest
from unittest.mock import patch

import psycopg2.extensions
from fastapi.testclient import TestClient

from test_tag_model import app

TEST_DSN = os.getenv('SPENDING_TEST_DATABASE_URL', '')


@unittest.skipUnless(TEST_DSN, 'Set SPENDING_TEST_DATABASE_URL to a disposable local test DB')
class RequestValidationApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        config = psycopg2.extensions.parse_dsn(TEST_DSN)
        host = config.get('host', '')
        if not config.get('dbname', '').endswith('_test') or not (host in ('localhost', '127.0.0.1') or host.startswith('/tmp/')):
            raise RuntimeError('Integration tests require an explicitly named local _test database')
        cls.patches = [patch.object(app, 'DATABASE_URL', TEST_DSN), patch.object(app, '_pool', None),
                       patch.object(app, 'LOCAL_DEV', False)]
        for p in cls.patches:
            p.start()
        app.init_db()
        # A crash must show up as a 500 response here, as it does for a real client.
        cls.client = TestClient(app.app, raise_server_exceptions=False)

    @classmethod
    def tearDownClass(cls):
        cls.client.close()
        app.app.dependency_overrides.clear()
        if app._pool:
            app._pool.closeall()
        for p in reversed(cls.patches):
            p.stop()

    def setUp(self):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('TRUNCATE users, upload_jobs RESTART IDENTITY CASCADE')
                cur.execute("INSERT INTO users(email,name) VALUES('owner@example.test','Test owner') RETURNING id")
                self.uid = cur.fetchone()[0]
                cur.execute("INSERT INTO tags(user_id,name) VALUES(%s,'Groceries'),(%s,'Home') RETURNING id",
                            (self.uid, self.uid))
                self.grocery, self.home = [r[0] for r in cur.fetchall()]
                cur.execute("""INSERT INTO transactions(user_id,date,description,amount,source,dedup_key,primary_tag_id)
                    VALUES(%s,'2024-02-29','EXAMPLE GROCERY',30,'Example card','leap',%s),
                          (%s,'2026-03-01','EXAMPLE HOME',12.5,'Example card','march',%s)""",
                    (self.uid, self.grocery, self.uid, self.home))
        user = {'id': self.uid, 'role': 'owner', 'is_owner': True, 'name': 'Test owner', 'email': 'owner@example.test'}
        app.app.dependency_overrides[app.get_current_user] = lambda: user

    def tag_names(self):
        return sorted(t['name'] for t in self.client.get('/api/tags').json()['tags'])

    def test_renaming_a_tag_to_an_existing_name_is_a_conflict(self):
        response = self.client.patch('/api/tags', json={'old_name': 'Home', 'new_name': 'Groceries'})
        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.json()['detail'], 'Tag already exists')
        self.assertEqual(self.tag_names(), ['Groceries', 'Home'])
        # The row keeps its own category, and an ordinary rename still works.
        self.assertEqual(self.client.get('/api/transactions', params={'tag': 'Home'}).json()['total'], 1)
        renamed = self.client.patch('/api/tags', json={'old_name': 'Home', 'new_name': 'House'})
        self.assertEqual(renamed.status_code, 200)
        self.assertEqual(self.tag_names(), ['Groceries', 'House'])

    def test_impossible_filter_dates_are_refused(self):
        for path in ('/api/transactions', '/api/stats', '/api/analytics'):
            for params in ({'date_from': '2026-02-30'}, {'date_to': '2026-13-01'},
                           {'date_from': 'not-a-date'}, {'date_from': '2023-02-29', 'date_to': '2023-03-01'}):
                with self.subTest(path=path, params=params):
                    response = self.client.get(path, params=params)
                    self.assertEqual(response.status_code, 422)
                    self.assertEqual(response.json()['detail'], 'Invalid request value')

    def test_real_and_empty_filter_dates_still_filter(self):
        leap = {'date_from': '2024-02-29', 'date_to': '2024-02-29'}
        self.assertEqual(self.client.get('/api/transactions', params=leap).json()['total'], 1)
        self.assertEqual(self.client.get('/api/stats', params=leap).json()['total'], 30)
        self.assertEqual(self.client.get('/api/analytics', params=leap).json()['legacy_total'], 30)
        empty = {'date_from': '', 'date_to': ''}
        self.assertEqual(self.client.get('/api/transactions', params=empty).json()['total'], 2)
        self.assertEqual(self.client.get('/api/stats', params=empty).json()['total'], 42.5)
        self.assertEqual(self.client.get('/api/analytics', params=empty).json()['legacy_total'], 42.5)

    def test_upload_history_refuses_negative_paging(self):
        for params in ({'limit': -1}, {'offset': -1}):
            with self.subTest(params=params):
                response = self.client.get('/api/uploads', params=params)
                self.assertEqual(response.status_code, 422)
                self.assertEqual(response.json()['detail'], 'Invalid request value')
        self.assertEqual(self.client.get('/api/uploads', params={'limit': 25, 'offset': 0}).status_code, 200)
        self.assertEqual(self.client.get('/api/uploads', params={'limit': 0}).json()['uploads'], [])

    def test_unfinished_exact_tag_filter_is_ignored(self):
        # '__exact:<name>__' is the "Misc" filter; a token cut short names no tag.
        for path, count in (('/api/transactions', 'total'), ('/api/stats', 'count')):
            with self.subTest(path=path):
                response = self.client.get(path, params={'tag': '__exact:'})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()[count], 2)
        exact = self.client.get('/api/transactions', params={'tag': '__exact:Home__'})
        self.assertEqual(exact.json()['total'], 1)


if __name__ == '__main__':
    unittest.main()
