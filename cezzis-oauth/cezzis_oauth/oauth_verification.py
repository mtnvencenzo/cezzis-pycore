import logging
import time
from typing import Any

import httpx
from jose import JWTError, jwt

from cezzis_oauth.oauth_provider import PROVIDER_AUTH0, extract_permissions, jwks_url, normalize_provider

_logger = logging.getLogger("oauth_verification")

# A token signed with a key that is not in the cached JWKS triggers one refresh, but no more often than this.
_JWKS_REFRESH_MIN_INTERVAL_SECONDS = 60.0


class TokenVerificationError(Exception):
    """Exception raised when token verification fails."""

    pass


class SigningKeyNotFoundError(TokenVerificationError):
    """Raised when the token's signing key (kid) is not in the JWKS."""

    pass


class OAuth2TokenVerifier:
    """Verifies OAuth2 JWT tokens from OAuth.

    ``domain`` is the identity provider host (``login.example.com``, assumed https) or a full base URL with a scheme
    (``http://localhost:8080``). ``provider`` selects the provider's endpoints and defaults to ``auth0``; use
    ``zitadel`` for Zitadel.
    """

    def __init__(
        self,
        domain: str,
        audience: str,
        algorithms: list[str],
        issuer: str,
        provider: str | None = PROVIDER_AUTH0,
    ):
        self._domain = domain
        self._audience = audience
        self._algorithms = algorithms
        self._issuer = issuer
        self._provider = normalize_provider(provider)
        self._jwks_cache: dict[str, Any] | None = None
        self._jwks_fetched_at: float | None = None

    async def get_jwks(self, force_refresh: bool = False) -> dict[str, Any]:
        """Fetch JWKS (JSON Web Key Set) from OAuth.

        Args:
            force_refresh: Fetch the key set again even when one is cached.

        Returns:
            dict: The JWKS data containing public keys.
        """
        if self._jwks_cache and not force_refresh:
            return self._jwks_cache

        url = jwks_url(self._domain, self._provider)

        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(url, timeout=10.0)
                response.raise_for_status()
                self._jwks_cache = response.json()
                self._jwks_fetched_at = time.monotonic()
                assert self._jwks_cache is not None
                return self._jwks_cache
        except Exception as e:
            _logger.error(f"Failed to fetch JWKS from OAuth: {e}")
            raise TokenVerificationError("Unable to fetch JWKS for token verification")

    def _can_refresh_jwks(self) -> bool:
        """Whether enough time has passed since the last fetch to try again for an unknown key."""
        if self._jwks_fetched_at is None:
            return True
        return (time.monotonic() - self._jwks_fetched_at) >= _JWKS_REFRESH_MIN_INTERVAL_SECONDS

    def _get_signing_key(self, token: str, jwks: dict[str, Any]) -> str:
        """Extract the signing key from JWKS based on the token's kid (key ID).

        Args:
            token: The JWT token
            jwks: The JWKS data

        Returns:
            str: The RSA public key for verification

        Raises:
            TokenVerificationError: If the signing key is not found
        """
        try:
            unverified_header = jwt.get_unverified_header(token)
            kid = unverified_header.get("kid")

            if not kid:
                raise TokenVerificationError("Token header missing 'kid' field")

            # Find the key with matching kid
            for key in jwks.get("keys", []):
                if key.get("kid") == kid:
                    # Construct RSA public key from JWK
                    from jose.backends.cryptography_backend import CryptographyRSAKey

                    rsa_key = CryptographyRSAKey(key, algorithm="RS256")
                    return rsa_key.to_pem().decode()

            raise SigningKeyNotFoundError(f"Unable to find signing key with kid: {kid}")
        except JWTError as e:
            _logger.error(f"Error extracting signing key: {e}")
            raise TokenVerificationError("Invalid token header")

    async def verify_token(self, token: str) -> dict[str, Any]:
        """Verify an OAuth JWT token and return its payload.

        Args:
            token: The JWT token to verify

        Returns:
            dict: The decoded token payload containing claims

        Raises:
            TokenVerificationError: If verification fails
        """
        if not self._domain or not self._audience:
            raise TokenVerificationError("OAuth configuration is incomplete")

        try:
            # Get JWKS
            jwks = await self.get_jwks()

            # Get the signing key. The provider rotates keys, so one unknown key triggers a refresh of the key set.
            try:
                rsa_key = self._get_signing_key(token, jwks)
            except SigningKeyNotFoundError:
                if not self._can_refresh_jwks():
                    raise
                jwks = await self.get_jwks(force_refresh=True)
                rsa_key = self._get_signing_key(token, jwks)

            # Decode and verify the token
            payload = jwt.decode(
                token,
                rsa_key,
                algorithms=self._algorithms,
                audience=self._audience,
                issuer=self._issuer,
            )

            return payload

        except JWTError as e:
            _logger.warning(f"JWT verification failed: {e}")
            raise TokenVerificationError(f"Token verification failed: {str(e)}")
        except Exception as e:
            _logger.error(f"Unexpected error during token verification: {e}")
            raise TokenVerificationError("Token verification failed")

    def verify_scopes(self, payload: dict[str, Any], required_scopes: list[str]) -> bool:
        """Verify that the token has all required scopes.

        A required scope is satisfied by a ``scope`` entry, a ``permissions`` entry, or a Zitadel role key.

        Args:
            payload: The decoded JWT payload
            required_scopes: List of scope strings that must be present

        Returns:
            bool: True if all required scopes are present

        Raises:
            TokenVerificationError: If required scopes are missing
        """
        if not required_scopes:
            return True

        # Scopes can be in the 'scope' claim, the 'permissions' array, or (Zitadel) the keys of the role claims
        token_scopes = extract_permissions(payload)

        missing_scopes = [scope for scope in required_scopes if scope not in token_scopes]

        if missing_scopes:
            _logger.warning(f"Token missing required scopes: {missing_scopes}")
            raise TokenVerificationError(f"Missing required scopes: {', '.join(missing_scopes)}")

        return True
