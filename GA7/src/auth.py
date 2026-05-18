import json
import base64
import urllib3
import datetime
import google.auth

from google.auth.credentials import Credentials
from google.auth.transport.urllib3 import Request

from kafka.sasl.oauth import AbstractTokenProvider


def encode(source: str):
    return base64.urlsafe_b64encode(source.encode("utf-8")).decode("utf-8").rstrip("=")


class GCPTokenProvider(AbstractTokenProvider):
    """
    Provides OAuth tokens from Google Cloud Application Default credentials.
    """

    HEADER = json.dumps({"typ": "JWT", "alg": "GOOG_OAUTH2_TOKEN"})

    def __init__(self):
        super().__init__()
        self.credentials: Credentials = google.auth.default()[0]
        self.http_client = urllib3.PoolManager()

    def get_refresh_creds(self):
        if not self.credentials.valid:
            self.credentials.refresh(Request(self.http_client))
        return self.credentials

    def get_jwt(self, creds: Credentials):
        if not creds.expiry or not getattr(creds, "service_account_email"):
            return

        token_data = dict(
            exp=creds.expiry.timestamp(),
            iat=datetime.datetime.now(datetime.timezone.utc).timestamp(),
            iss="Google",
            scope="kafka",
            sub=creds.service_account_email,  # type: ignore
        )
        return json.dumps(token_data)

    def token(self):  # type: ignore
        creds = self.get_refresh_creds()
        if not creds.token or not creds.expiry:
            return

        jwt = self.get_jwt(creds)
        if not jwt:
            return

        return ".".join([encode(i) for i in [self.HEADER, jwt, creds.token]])
