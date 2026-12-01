import datetime as dt
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.test import TestCase, override_settings
from django.utils.encoding import force_bytes
from django.utils.http import urlsafe_base64_encode

from .email_activation import activation_token_generator
from .password_reset import password_reset_token_generator


@override_settings(RESEND_API_KEY="test-key", RESEND_FROM_EMAIL="accounts@example.com")
class PasswordResetTests(TestCase):
    def setUp(self):
        cache.clear()
        self.user = get_user_model().objects.create_user(
            username="viewer@example.com", email="viewer@example.com", password="OldStrongPassword123!",
        )
        self.uid = urlsafe_base64_encode(force_bytes(self.user.pk))

    def tearDown(self):
        cache.clear()

    def confirm(self, token=None, **changes):
        data = {
            "uid": self.uid,
            "token": token or password_reset_token_generator.make_token(self.user),
            "password": "NewStrongPassword456!",
        }
        data.update(changes)
        return self.client.post("/api/auth/password-reset/confirm/", data, content_type="application/json")

    @patch("entsoe_api.password_reset.requests.post")
    def test_email_link_resets_password_and_cannot_be_reused(self, post):
        response = self.client.post("/api/auth/password-reset/", {"email": "VIEWER@example.com"})
        self.assertEqual(response.status_code, 200)
        email = post.call_args.kwargs["json"]
        link = email["text"].splitlines()[0].removeprefix("Reset your password: ")
        self.assertEqual(urlsplit(link).path, "/reset-password")
        query = parse_qs(urlsplit(link).query)
        self.assertEqual(query["uid"], [self.uid])
        token = query["token"][0]
        self.assertEqual(self.confirm(token).status_code, 200)
        self.user.refresh_from_db()
        self.assertTrue(self.user.check_password("NewStrongPassword456!"))
        self.assertFalse(self.user.check_password("OldStrongPassword123!"))
        self.assertEqual(self.confirm(token).status_code, 400)
        login = self.client.post("/api/auth/login/", {"email": self.user.email, "password": "NewStrongPassword456!"})
        self.assertEqual(login.status_code, 200)

    @patch("entsoe_api.password_reset.requests.post")
    def test_unknown_inactive_and_unusable_accounts_receive_same_response(self, post):
        response = self.client.post("/api/auth/password-reset/", {"email": "absent@example.com"})
        self.assertEqual(response.status_code, 200)
        self.user.is_active = False
        self.user.save()
        inactive = self.client.post("/api/auth/password-reset/", {"email": self.user.email})
        self.user.is_active = True
        self.user.set_unusable_password()
        self.user.save()
        unusable = self.client.post("/api/auth/password-reset/", {"email": self.user.email})
        self.assertEqual(inactive.json(), response.json())
        self.assertEqual(unusable.json(), response.json())
        post.assert_not_called()

    @patch("entsoe_api.views.send_password_reset_email", side_effect=RuntimeError("mail unavailable"))
    def test_mail_failure_does_not_disclose_account_or_change_password(self, send):
        with self.assertLogs("entsoe_api.views", level="ERROR"):
            response = self.client.post("/api/auth/password-reset/", {"email": self.user.email})
        self.assertEqual(response.status_code, 200)
        self.user.refresh_from_db()
        self.assertTrue(self.user.check_password("OldStrongPassword123!"))

    def test_expired_invalid_and_activation_tokens_are_rejected(self):
        past = dt.datetime.now() - dt.timedelta(hours=2)
        with patch.object(password_reset_token_generator, "_now", return_value=past):
            expired = password_reset_token_generator.make_token(self.user)
        for token in [expired, "invalid", activation_token_generator.make_token(self.user)]:
            self.assertEqual(self.confirm(token).status_code, 400)
        self.assertEqual(self.confirm(uid="invalid").status_code, 400)
        self.user.refresh_from_db()
        self.assertTrue(self.user.check_password("OldStrongPassword123!"))

    def test_password_validation_preserves_token_for_retry(self):
        token = password_reset_token_generator.make_token(self.user)
        response = self.confirm(token, password="123")
        self.assertEqual(response.status_code, 400)
        self.assertIn("password", response.json())
        self.assertEqual(self.confirm(token).status_code, 200)

    def test_inactive_account_cannot_reset_password(self):
        token = password_reset_token_generator.make_token(self.user)
        self.user.is_active = False
        self.user.save()
        self.assertEqual(self.confirm(token).status_code, 400)

    def test_request_validation_and_throttling(self):
        self.assertEqual(self.client.post("/api/auth/password-reset/", {"email": "bad"}).status_code, 400)
        for _ in range(4):
            self.assertEqual(self.client.post("/api/auth/password-reset/", {"email": "absent@example.com"}).status_code, 200)
        self.assertEqual(self.client.post("/api/auth/password-reset/", {"email": "absent@example.com"}).status_code, 429)
