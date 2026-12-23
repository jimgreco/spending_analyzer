"""iPhone app sign-in: PKCE-bound code, bearer token, renewal and web-session separation."""
import unittest
from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient
from itsdangerous import URLSafeTimedSerializer
from test_tag_model import app

VERIFIER = 'v' * 43
CHALLENGE = app._pkce_challenge(VERIFIER)
USER = {'id': 7, 'email': 'owner@example.test', 'name': 'Owner', 'picture': None}


@contextmanager
def fake_db():
    cur = MagicMock()
    cur.fetchone.return_value = dict(USER)
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    yield conn


def google_client():
    """httpx.AsyncClient stand-in: a good token exchange and profile."""
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    client.post = AsyncMock(return_value=MagicMock(status_code=200, json=lambda: {'access_token': 'synthetic'}))
    client.get = AsyncMock(return_value=MagicMock(json=lambda: {
        'id': 'g-1', 'email': USER['email'], 'name': USER['name']}))
    return client


class AppSignInTests(unittest.TestCase):
    def setUp(self):
        for name, value in [('LOCAL_DEV', False), ('OWNER_EMAIL', ''), ('GOOGLE_CLIENT_ID', 'synthetic'),
                            ('GOOGLE_CLIENT_SECRET', 'synthetic'), ('db', fake_db)]:
            item = patch.object(app, name, value)
            item.start()
            self.addCleanup(item.stop)
        overrides = patch.dict(app.app.dependency_overrides, clear=True)
        overrides.start()
        self.addCleanup(overrides.stop)
        self.client = TestClient(app.app, follow_redirects=False)

    def query(self, response):
        self.assertEqual(response.status_code, 302)
        return {k: v[0] for k, v in parse_qs(urlsplit(response.headers['location']).query).items()}

    def callback(self, **params):
        with patch.object(app.httpx, 'AsyncClient', side_effect=lambda: google_client()):
            return self.client.get('/auth/google/callback', params=params)

    def signed_in_token(self):
        state = self.query(self.client.get('/auth/login', params={'app_challenge': CHALLENGE}))['state']
        response = self.callback(code='google-code', state=state)
        self.assertTrue(response.headers['location'].startswith('com.jimgreco.spending://signin?'))
        self.assertNotIn('set-cookie', response.headers)
        exchanged = self.client.post('/auth/app/token', json={'code': self.query(response)['code'], 'verifier': VERIFIER})
        self.assertEqual(exchanged.status_code, 200)
        self.assertEqual(exchanged.headers['cache-control'], 'no-store')
        return exchanged.json()['token']

    def me(self, token):
        return self.client.get('/auth/me', headers={'Authorization': f'Bearer {token}'})

    def test_full_sign_in_and_renewal(self):
        token = self.signed_in_token()
        self.assertEqual(self.me(token).json()['email'], USER['email'])
        renewed = self.client.post('/auth/app/renew', headers={'Authorization': f'Bearer {token}'})
        self.assertEqual(self.me(renewed.json()['token']).status_code, 200)

    def test_code_needs_its_verifier_and_expires(self):
        code = app._app_code_signer.dumps({'uid': 7, 'challenge': CHALLENGE})
        body = {'code': code, 'verifier': 'w' * 43}
        self.assertEqual(self.client.post('/auth/app/token', json=body).status_code, 401)
        with patch.object(app, 'APP_CODE_MAX_AGE', -1):
            body['verifier'] = VERIFIER
            self.assertEqual(self.client.post('/auth/app/token', json=body).status_code, 401)

    def test_credentials_are_not_interchangeable(self):
        code = app._app_code_signer.dumps({'uid': 7, 'challenge': CHALLENGE})
        forged = URLSafeTimedSerializer('other-key', salt='app-token').dumps({'uid': 7})
        for value in [code, app._sign_session(7), forged, 'junk', '']:
            with self.subTest(value=value[:12]):
                self.assertEqual(self.me(value).status_code, 401)
        # An app token is not a web cookie, and a bad bearer never falls back to the cookie.
        self.client.cookies.set('session', app._app_token_signer.dumps({'uid': 7}))
        self.assertEqual(self.client.get('/auth/me').status_code, 401)
        self.client.cookies.set('session', app._sign_session(7))
        self.assertEqual(self.client.get('/auth/me').status_code, 200)
        self.assertEqual(self.me('junk').status_code, 401)
        self.assertEqual(self.client.post('/auth/app/renew').status_code, 401)

    def test_expired_token_is_refused(self):
        token = app._app_token_signer.dumps({'uid': 7})
        with patch.object(app, 'APP_TOKEN_MAX_AGE', -1):
            self.assertEqual(self.me(token).status_code, 401)

    def test_bad_state_and_denial_return_to_the_app(self):
        self.assertEqual(self.query(self.callback(code='x', state='tampered')), {'error': 'expired'})
        state = app._app_state_signer.dumps({'challenge': CHALLENGE})
        self.assertEqual(self.query(self.callback(error='access_denied', state=state)), {'error': 'denied'})

    def test_web_sign_in_is_unchanged(self):
        self.assertNotIn('state', self.query(self.client.get('/auth/login')))
        response = self.callback(code='google-code')
        self.assertEqual(response.headers['location'], '/')
        self.assertIn('session=', response.headers['set-cookie'])

    def test_malformed_challenge_is_rejected(self):
        self.assertEqual(self.client.get('/auth/login', params={'app_challenge': 'short'}).status_code, 422)


if __name__ == '__main__':
    unittest.main()
