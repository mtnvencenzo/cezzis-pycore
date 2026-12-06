"""Cezzis OAuth - A lightweight library for OAuth authentication and utilities."""

from cezzis_oauth.oauth_openapi import generate_openapi_oauth2_scheme
from cezzis_oauth.oauth_provider import (
    PROVIDER_AUTH0,
    PROVIDER_ZITADEL,
    OAuthProvider,
    extract_permissions,
)
from cezzis_oauth.oauth_token_provider import IOAuthTokenProvider, OAuthTokenProvider
from cezzis_oauth.oauth_verification import OAuth2TokenVerifier, SigningKeyNotFoundError, TokenVerificationError

# Dynamically read version from package metadata
try:
    from importlib.metadata import version

    __version__ = version("cezzis_oauth")
except Exception:
    __version__ = "unknown"

__all__ = [
    "IOAuthTokenProvider",
    "OAuthProvider",
    "OAuthTokenProvider",
    "OAuth2TokenVerifier",
    "PROVIDER_AUTH0",
    "PROVIDER_ZITADEL",
    "SigningKeyNotFoundError",
    "TokenVerificationError",
    "extract_permissions",
    "generate_openapi_oauth2_scheme",
]
