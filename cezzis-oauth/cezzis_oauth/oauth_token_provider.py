import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Protocol, runtime_checkable

import httpx
from authlib.integrations.httpx_client import AsyncOAuth2Client

from cezzis_oauth.oauth_provider import (
    PROVIDER_AUTH0,
    PROVIDER_ZITADEL,
    ZITADEL_ROLES_SCOPE,
    normalize_provider,
    token_url,
    zitadel_audience_scope,
)


@runtime_checkable
class IOAuthTokenProvider(Protocol):
    """Protocol for OAuth token providers."""

    async def get_access_token(self) -> str:
        """Get a valid access token, refreshing if necessary."""
        ...


class OAuthTokenProvider(IOAuthTokenProvider):
    """
    Provides OAuth access tokens using OAuth 2.0 client credentials flow.
    Handles token caching and automatic refresh.

    ``provider`` defaults to ``auth0``, where ``audience`` is sent as a request parameter and ``scope`` is passed
    through. For ``zitadel``, ``audience`` is the id of the target API's project: it is requested with the project
    audience scope, the roles scope is added so role claims are included, and ``scope`` should only hold standard or
    Zitadel scopes (``openid`` is always sent).
    """

    def __init__(
        self,
        domain: str,
        client_id: str,
        client_secret: str,
        audience: str,
        scope: str,
        provider: str | None = PROVIDER_AUTH0,
    ):
        self._provider = normalize_provider(provider)
        self._domain = domain
        self._client_id = client_id
        self._client_secret = client_secret
        self._audience = audience
        self._scope = scope
        self._logger = logging.getLogger(__name__)
        self._token: str | None = None
        self._token_expiry: datetime | None = None
        self._lock = asyncio.Lock()

    async def get_access_token(self) -> str:
        """
        Get a valid access token. Fetches a new token if none exists or if expired.

        Returns:
            str: A valid OAuth access token.

        Raises:
            RuntimeError: If token acquisition fails.
        """
        async with self._lock:
            # Check if we have a valid cached token
            if self._token and self._token_expiry:
                # Refresh 60 seconds before expiry to avoid edge cases
                if datetime.now(timezone.utc) < (self._token_expiry - timedelta(seconds=60)):
                    return self._token

            # Fetch new token
            self._token = await self._fetch_token()
            return self._token

    async def _fetch_token(self) -> str:
        """
        Fetch a new access token from OAuth using client credentials flow.

        Returns:
            str: The access token.

        Raises:
            RuntimeError: If token acquisition fails.
        """
        endpoint = token_url(self._domain, self._provider)

        try:
            async with AsyncOAuth2Client(
                client_id=self._client_id,
                client_secret=self._client_secret,
            ) as client:
                if self._provider == PROVIDER_ZITADEL:
                    token = await client.fetch_token(
                        endpoint,
                        grant_type="client_credentials",
                        scope=self._zitadel_scope(),
                    )
                else:
                    token = await client.fetch_token(
                        endpoint,
                        grant_type="client_credentials",
                        audience=self._audience,
                        scope=self._scope,
                    )

                # Cache token and expiry
                access_token: str = token["access_token"]
                self._token = access_token
                expires_in = token.get("expires_in", 3600)  # Default to 1 hour
                self._token_expiry = datetime.now(timezone.utc) + timedelta(seconds=expires_in)

                self._logger.info(f"Successfully fetched OAuth access token, expires in {expires_in} seconds")
                return access_token

        except httpx.HTTPError as e:
            self._logger.error(f"HTTP error fetching OAuth token: {e}")
            raise RuntimeError(f"Failed to fetch OAuth access token: {e}") from e
        except Exception as e:
            self._logger.error(f"Unexpected error fetching OAuth token: {e}")
            raise RuntimeError(f"Failed to fetch OAuth access token: {e}") from e

    def _zitadel_scope(self) -> str:
        """Build the Zitadel scope string: openid, the configured scopes, the audience scope and the roles scope."""
        scopes = ["openid", *self._scope.split()]
        if self._audience:
            scopes.append(zitadel_audience_scope(self._audience))
        scopes.append(ZITADEL_ROLES_SCOPE)

        # Drop duplicates but keep the order
        return " ".join(dict.fromkeys(scopes))
