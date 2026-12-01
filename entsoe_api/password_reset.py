"""One-time password recovery links delivered through Resend."""
from urllib.parse import urlencode

import requests
from django.conf import settings
from django.contrib.auth.tokens import PasswordResetTokenGenerator
from django.utils.encoding import force_bytes
from django.utils.http import base36_to_int, urlsafe_base64_encode


class RecoveryTokenGenerator(PasswordResetTokenGenerator):
    # Keep recovery tokens separate from account activation tokens.
    key_salt = "entsoe_api.password_reset.RecoveryTokenGenerator"

    def check_token(self, user, token):
        if not super().check_token(user, token):
            return False
        timestamp = base36_to_int(token.split("-")[0])
        return self._num_seconds(self._now()) - timestamp <= settings.PASSWORD_RESET_LINK_TTL_SECONDS


password_reset_token_generator = RecoveryTokenGenerator()


def send_password_reset_email(user):
    if not settings.RESEND_API_KEY or not settings.RESEND_FROM_EMAIL:
        raise RuntimeError("RESEND_API_KEY and RESEND_FROM_EMAIL must be configured.")
    query = urlencode({
        "uid": urlsafe_base64_encode(force_bytes(user.pk)),
        "token": password_reset_token_generator.make_token(user),
    })
    reset_url = f"{settings.FRONTEND_PUBLIC_URL.rstrip('/')}/reset-password?{query}"
    response = requests.post(
        "https://api.resend.com/emails",
        headers={"Authorization": f"Bearer {settings.RESEND_API_KEY}", "Content-Type": "application/json"},
        json={
            "from": settings.RESEND_FROM_EMAIL,
            "to": [user.email],
            "subject": "Reset your visualize.energy password",
            "text": (
                f"Reset your password: {reset_url}\n\n"
                f"This link expires in {settings.PASSWORD_RESET_LINK_TTL_SECONDS // 60} minutes "
                "and can only be used once. If you did not request this, ignore this email."
            ),
        },
        timeout=10,
    )
    response.raise_for_status()
