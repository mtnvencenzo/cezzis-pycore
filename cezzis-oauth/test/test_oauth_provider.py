from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from cezzis_oauth import (
    PROVIDER_ZITADEL,
    OAuth2TokenVerifier,
    OAuthTokenProvider,
    SigningKeyNotFoundError,
    TokenVerificationError,
    extract_permissions,
    generate_openapi_oauth2_scheme,
)
from cezzis_oauth.oauth_provider import (
    authorization_url,
    base_url,
    jwks_url,
    normalize_provider,
    token_url,
)

PROJECT_ID = "69234237810729019"


class TestProviderUrls:
    """Tests for the provider specific endpoints."""

    def test_bare_host_is_https(self):
        assert base_url("login.example.com") == "https://login.example.com"

    def test_scheme_is_kept_and_trailing_slash_removed(self):
        assert base_url("http://cezzis-login.127.0.0.1.sslip.io/") == "http://cezzis-login.127.0.0.1.sslip.io"

    def test_auth0_endpoints_are_the_default(self):
        assert jwks_url("d.auth0.com") == "https://d.auth0.com/.well-known/jwks.json"
        assert token_url("d.auth0.com") == "https://d.auth0.com/oauth/token"
        assert authorization_url("d.auth0.com", "aud") == "https://d.auth0.com/authorize?audience=aud"

    def test_zitadel_endpoints(self):
        assert jwks_url("auth.example.com", "zitadel") == "https://auth.example.com/oauth/v2/keys"
        assert token_url("auth.example.com", "zitadel") == "https://auth.example.com/oauth/v2/token"
        assert (
            authorization_url("auth.example.com", PROJECT_ID, "zitadel")
            == "https://auth.example.com/oauth/v2/authorize"
        )

    def test_unknown_provider_is_rejected(self):
        with pytest.raises(ValueError):
            normalize_provider("okta")


class TestExtractPermissions:
    """Tests for reading permissions from scope, permissions and Zitadel role claims."""

    def test_scope_string_and_permissions_array(self):
        payload = {"scope": "read:data write:data", "permissions": ["admin:data"]}

        assert extract_permissions(payload) == {"read:data", "write:data", "admin:data"}

    def test_zitadel_roles_claim_keys_are_permissions(self):
        payload = {"urn:zitadel:iam:org:project:roles": {"write:embeddings": {"123": "cezzis.auth.cezzis.com"}}}

        assert extract_permissions(payload) == {"write:embeddings"}

    def test_zitadel_per_project_roles_claims(self):
        payload = {
            f"urn:zitadel:iam:org:project:{PROJECT_ID}:roles": {"admin:cezzi-cocktails": {"123": "d"}},
            "urn:zitadel:iam:org:project:555:roles": {"write:embeddings": {"123": "d"}},
        }

        assert extract_permissions(payload) == {"admin:cezzi-cocktails", "write:embeddings"}

    def test_unrelated_claims_are_ignored(self):
        payload = {"sub": "1", "urn:zitadel:iam:org:domain:primary:x": "x", "urn:zitadel:iam:user:metadata": {"a": "b"}}

        assert extract_permissions(payload) == set()


def _mock_jwks_client(keys):
    mock_client = AsyncMock()
    mock_response = MagicMock()
    mock_response.json = MagicMock(return_value={"keys": keys})
    mock_response.raise_for_status = MagicMock()
    mock_client.get = AsyncMock(return_value=mock_response)
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=None)
    return mock_client


@pytest.fixture
def zitadel_verifier():
    return OAuth2TokenVerifier(
        domain="http://cezzis-login.127.0.0.1.sslip.io",
        audience=PROJECT_ID,
        algorithms=["RS256"],
        issuer="http://cezzis-login.127.0.0.1.sslip.io",
        provider="zitadel",
    )


class TestZitadelVerifier:
    """Tests for verifying tokens issued by Zitadel."""

    @pytest.mark.asyncio
    async def test_jwks_is_fetched_from_zitadel_keys_endpoint(self, zitadel_verifier):
        with patch("httpx.AsyncClient") as mock_client_class:
            mock_client = _mock_jwks_client([{"kid": "a"}])
            mock_client_class.return_value = mock_client

            await zitadel_verifier.get_jwks()

            mock_client.get.assert_called_once_with(
                "http://cezzis-login.127.0.0.1.sslip.io/oauth/v2/keys", timeout=10.0
            )

    @pytest.mark.asyncio
    async def test_unknown_key_reloads_the_key_set_once_and_retries(self, zitadel_verifier):
        """A rotated signing key must not need a restart: an unknown kid reloads the JWKS and tries again."""
        zitadel_verifier._jwks_cache = {"keys": [{"kid": "old"}]}
        zitadel_verifier._jwks_fetched_at = 0.0  # fetched long ago, so a refresh is allowed
        payload = {"sub": "1"}

        with (
            patch.object(
                zitadel_verifier,
                "_get_signing_key",
                side_effect=[SigningKeyNotFoundError("Unable to find signing key with kid: rotated"), "pem"],
            ),
            patch.object(zitadel_verifier, "get_jwks", new=AsyncMock(return_value={"keys": []})) as get_jwks,
            patch("cezzis_oauth.oauth_verification.jwt.decode", return_value=payload),
        ):
            assert await zitadel_verifier.verify_token("token") == payload

            assert get_jwks.await_args_list[-1].kwargs == {"force_refresh": True}

    @pytest.mark.asyncio
    async def test_unknown_key_does_not_reload_again_within_the_minimum_interval(self, zitadel_verifier):
        """Tokens with random key ids must not be able to make the service hammer the identity provider."""
        zitadel_verifier._jwks_cache = {"keys": [{"kid": "old"}]}
        zitadel_verifier._jwks_fetched_at = float("inf")  # just fetched

        with (
            patch.object(
                zitadel_verifier,
                "_get_signing_key",
                side_effect=SigningKeyNotFoundError("Unable to find signing key with kid: unknown"),
            ),
            patch.object(zitadel_verifier, "get_jwks", new=AsyncMock(return_value={"keys": []})) as get_jwks,
        ):
            with pytest.raises(TokenVerificationError):
                await zitadel_verifier.verify_token("token")

            get_jwks.assert_awaited_once_with()

    def test_a_role_key_satisfies_a_required_scope(self, zitadel_verifier):
        payload = {f"urn:zitadel:iam:org:project:{PROJECT_ID}:roles": {"write:embeddings": {"1": "d"}}}

        assert zitadel_verifier.verify_scopes(payload, ["write:embeddings"]) is True

    def test_a_missing_role_is_rejected(self, zitadel_verifier):
        payload = {f"urn:zitadel:iam:org:project:{PROJECT_ID}:roles": {"write:embeddings": {"1": "d"}}}

        with pytest.raises(TokenVerificationError, match="admin:cezzi-cocktails"):
            zitadel_verifier.verify_scopes(payload, ["admin:cezzi-cocktails"])


class TestZitadelTokenProvider:
    """Tests for the client credentials flow against Zitadel."""

    @pytest.mark.asyncio
    async def test_audience_and_roles_are_requested_with_scopes(self):
        provider = OAuthTokenProvider(
            domain="auth.example.com",
            client_id="id",
            client_secret="secret",
            audience=PROJECT_ID,
            scope="openid",
            provider=PROVIDER_ZITADEL,
        )

        with patch("cezzis_oauth.oauth_token_provider.AsyncOAuth2Client") as mock_client_class:
            mock_client = AsyncMock()
            mock_client.fetch_token = AsyncMock(return_value={"access_token": "t", "expires_in": 3600})
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=None)
            mock_client_class.return_value = mock_client

            assert await provider.get_access_token() == "t"

            # No `audience` parameter (Zitadel ignores it), and `openid` is not repeated
            mock_client.fetch_token.assert_called_once_with(
                "https://auth.example.com/oauth/v2/token",
                grant_type="client_credentials",
                scope=f"openid urn:zitadel:iam:org:project:id:{PROJECT_ID}:aud urn:zitadel:iam:org:projects:roles",
            )


class TestZitadelOpenApiScheme:
    """Tests for the OpenAPI OAuth2 scheme generated for Zitadel."""

    def test_urls_and_scopes(self):
        result = generate_openapi_oauth2_scheme(
            name="oauth2",
            client_id="client",
            domain="auth.example.com",
            audience=PROJECT_ID,
            provider="zitadel",
        )

        flow = result["oauth2"]["flows"]["authorizationCode"]
        assert flow["authorizationUrl"] == "https://auth.example.com/oauth/v2/authorize"
        assert flow["tokenUrl"] == "https://auth.example.com/oauth/v2/token"
        assert f"urn:zitadel:iam:org:project:id:{PROJECT_ID}:aud" in flow["scopes"]
        assert "urn:zitadel:iam:org:projects:roles" in flow["scopes"]
