# 🚀 Cezzis OAuth

[![Python Version](https://img.shields.io/badge/python-3.12%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Code style: ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)
[![PyPI version](https://img.shields.io/pypi/v/cezzis-oauth.svg)](https://pypi.org/project/cezzis-oauth/)
[![CI/CD](https://github.com/mtnvencenzo/cezzis-pycore/actions/workflows/cezzis-oauth-cicd.yaml/badge.svg)](https://github.com/mtnvencenzo/cezzis-pycore/actions/workflows/cezzis-oauth-cicd.yaml)

A lightweight, production-ready Python library for OAuth 2.0 authentication. Provides both **token acquisition** and **JWT verification** with enterprise-grade features including automatic token caching, refresh management, JWKS-based verification, and scope validation.


## Installation

### Using Poetry (Recommended)

```bash
poetry add cezzis-oauth
```

### Using pip

```bash
pip install cezzis-oauth
```

## Features

### 🔑 Token Acquisition
- **OAuth 2.0 Client Credentials Flow** - Secure token acquisition using client credentials
- **Automatic Token Caching** - Tokens are cached and reused until near expiration
- **Smart Token Refresh** - Automatic refresh 60 seconds before expiry to avoid edge cases
- **Thread-Safe Operations** - Async lock ensures safe concurrent access

### ✅ Token Verification
- **JWT Verification** - Validate JWT tokens using JWKS (JSON Web Key Set)
- **JWKS Caching** - Public keys are cached for performance
- **Scope Validation** - Verify tokens have required scopes/permissions
- **Comprehensive Error Handling** - Clear error messages for debugging

## Quick Start

### Token Acquisition

Acquire OAuth 2.0 access tokens using client credentials flow:

```python
import asyncio
from cezzis_oauth import OAuthTokenProvider

async def main():
    # Initialize the token provider
    provider = OAuthTokenProvider(
        domain="your-domain.auth0.com",
        client_id="your_client_id",
        client_secret="your_client_secret",
        audience="https://your-api.com",
        scope="read:data write:data"
    )
    
    # Get an access token (automatically cached and refreshed)
    token = await provider.get_access_token()
    print(f"Access Token: {token}")
    
    # Subsequent calls return cached token if still valid
    token = await provider.get_access_token()

if __name__ == "__main__":
    asyncio.run(main())
```

### Token Verification

Verify JWT tokens and validate scopes:

```python
import asyncio
from cezzis_oauth import OAuth2TokenVerifier, TokenVerificationError

async def main():
    # Initialize the verifier
    verifier = OAuth2TokenVerifier(
        domain="your-domain.auth0.com",
        audience="https://your-api.com",
        algorithms=["RS256"],
        issuer="https://your-domain.auth0.com/"
    )
    
    try:
        # Verify the token
        token = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9..."
        payload = await verifier.verify_token(token)
        
        print(f"Token is valid! User: {payload.get('sub')}")
        
        # Verify required scopes
        required_scopes = ["read:data", "write:data"]
        verifier.verify_scopes(payload, required_scopes)
        print("Token has all required scopes!")
        
    except TokenVerificationError as e:
        print(f"Token verification failed: {e}")

if __name__ == "__main__":
    asyncio.run(main())
```

### Using with FastAPI

Protect your API endpoints with JWT verification:

```python
from fastapi import FastAPI, Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from cezzis_oauth import OAuth2TokenVerifier, TokenVerificationError

app = FastAPI()
security = HTTPBearer()

# Initialize verifier (do this once at startup)
verifier = OAuth2TokenVerifier(
    domain="your-domain.auth0.com",
    audience="https://your-api.com",
    algorithms=["RS256"],
    issuer="https://your-domain.auth0.com/"
)

async def verify_token(credentials: HTTPAuthorizationCredentials = Depends(security)):
    """Dependency to verify JWT tokens."""
    try:
        payload = await verifier.verify_token(credentials.credentials)
        return payload
    except TokenVerificationError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token"
        )

@app.get("/protected")
async def protected_route(payload: dict = Depends(verify_token)):
    """Protected endpoint requiring valid JWT."""
    return {"message": f"Hello {payload.get('sub')}!"}

@app.get("/admin")
async def admin_route(payload: dict = Depends(verify_token)):
    """Admin endpoint requiring specific scopes."""
    try:
        verifier.verify_scopes(payload, ["admin:access"])
        return {"message": "Welcome, admin!"}
    except TokenVerificationError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Insufficient permissions"
        )
```

## API Reference

### OAuthTokenProvider

**Constructor Parameters:**
- `domain` (str): OAuth domain (e.g., "your-domain.auth0.com"), or a base URL with a scheme (e.g., "http://localhost:8080")
- `client_id` (str): OAuth application client ID
- `client_secret` (str): OAuth application client secret
- `audience` (str): API identifier/audience (for Zitadel, the id of the API's project)
- `scope` (str): Space-separated list of scopes
- `provider` (str, optional): `"auth0"` (default) or `"zitadel"`, see [Providers](#providers)

**Methods:**
- `async get_access_token() -> str`: Get a valid access token (cached and auto-refreshed)

### OAuth2TokenVerifier

**Constructor Parameters:**
- `domain` (str): OAuth domain
- `audience` (str): Expected token audience
- `algorithms` (list[str]): Allowed signing algorithms (e.g., ["RS256"])
- `issuer` (str): Expected token issuer
- `provider` (str, optional): `"auth0"` (default) or `"zitadel"`, see [Providers](#providers)

**Methods:**
- `async verify_token(token: str) -> dict`: Verify JWT and return payload
- `verify_scopes(payload: dict, required_scopes: list[str]) -> bool`: Validate token has required scopes
- `async get_jwks(force_refresh: bool = False) -> dict`: Fetch JWKS from OAuth (cached). When a token is signed with a key that is not in the cached set, the set is reloaded once (at most once a minute), so key rotation does not need a restart.

**Exceptions:**
- `TokenVerificationError`: Raised when token verification fails


## Providers

Everything defaults to Auth0 and behaves as before. Pass `provider="zitadel"` to use Zitadel:

| | Auth0 (default) | Zitadel |
| --- | --- | --- |
| JWKS | `/.well-known/jwks.json` | `/oauth/v2/keys` |
| Token endpoint | `/oauth/token` | `/oauth/v2/token` |
| Authorization endpoint | `/authorize?audience=...` | `/oauth/v2/authorize` |
| Audience | `audience` request parameter | scope `urn:zitadel:iam:org:project:id:{projectId}:aud`, built from `audience` |
| Permissions | `scope` claim or `permissions` array | role keys in `urn:zitadel:iam:org:project:roles` or `urn:zitadel:iam:org:project:{projectId}:roles` |

Notes for Zitadel:

- `OAuthTokenProvider` sends `openid`, your `scope`, the project audience scope and `urn:zitadel:iam:org:projects:roles` (so role claims are in the token). Keep `scope` to standard or Zitadel scopes, as Zitadel has no custom API scopes.
- `verify_scopes` reads the union of the `scope` claim, the `permissions` array and Zitadel role keys, so a required scope is satisfied by a role with the same key. Naming the Zitadel roles after the old Auth0 scopes (for example `write:embeddings`) means callers need no changes.
- The service account or application must be set to issue **JWT** access tokens. Zitadel's access tokens have no `scope` claim, and no email or name.
- `extract_permissions(payload)` returns the combined permissions if you need them directly.

## License
This project is licensed under the MIT License - see the [LICENSE](../LICENSE) file for details.


## Support

- Issues: [GitHub Issues](https://github.com/mtnvencenzo/cezzis-pycore/issues)
- Discussions: [GitHub Discussions](https://github.com/mtnvencenzo/cezzis-pycore/discussions)

## Acknowledgments

Built with:
- [Poetry](https://python-poetry.org/) - Dependency management and packaging


