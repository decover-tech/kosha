"""Hosted ``kosha-mcp``: an OAuth 2.1 protected resource (#624).

``kosha-mcp --transport http --auth oauth`` serves many tenants from one
stateless process, so any replica can answer any request:

- ``/.well-known/oauth-protected-resource`` (RFC 9728) names the
  authorization server (``https://app.getkosha.dev``); a request without a
  valid token gets ``401`` with ``WWW-Authenticate`` pointing at it.
- Access tokens are JWTs, verified against the issuer's JWKS: signature,
  ``iss``, ``aud``, ``exp`` and a ``grant`` claim. Scopes come from
  ``scope`` (space-separated) or ``scp``.
- The ``grant`` is swapped for that grant's tenant API key at the account
  service (``POST <grant-exchange-url>`` ``{"grant": ...}`` with
  ``Authorization: Bearer $KOSHA_MCP_INTERNAL_TOKEN``, answering
  ``{"api_key": ..., "tenant": ...}``, or 404/410 for an unknown or revoked
  grant). Keys are cached in memory only, for five minutes.
- Each tool call builds its own Kosha client from that key.

Needs the ``hosted`` extra: ``pip install 'kosha-client[hosted]'``.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

from mcp.server.auth.provider import AccessToken
from pydantic import Field

logger = logging.getLogger(__name__)

DEFAULT_ISSUER = "https://app.getkosha.dev"
DEFAULT_RESOURCE_URL = "https://mcp.getkosha.dev"
INTERNAL_TOKEN_ENV = "KOSHA_MCP_INTERNAL_TOKEN"
GRANT_CACHE_TTL_SECONDS = 300.0
# Asymmetric only: an HMAC or `none` token would need no private key to forge.
ALGORITHMS = ("RS256", "ES256", "EdDSA")


class TenantAccessToken(AccessToken):
    """A verified token plus the tenant key its grant stands for."""

    grant: str
    tenant: str | None = None
    api_key: str = Field(repr=False, exclude=True)


class GrantRevoked(Exception):
    """The account service does not know the grant (revoked or never issued)."""


class GrantExchange:
    """Swaps a grant id for its tenant API key, caching each answer for
    ``ttl`` seconds in this process's memory."""

    def __init__(
        self,
        url: str,
        internal_token: str,
        ttl: float = GRANT_CACHE_TTL_SECONDS,
        timeout: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.url = url
        self._token = internal_token
        self.ttl = ttl
        self.timeout = timeout
        self._clock = clock
        self._cache: dict[str, tuple[float, dict]] = {}
        self._lock = threading.Lock()

    def key_for(self, grant: str) -> dict:
        """``{"api_key", "tenant"?}`` for ``grant``; raises ``GrantRevoked``."""
        now = self._clock()
        with self._lock:
            hit = self._cache.get(grant)
            if hit and hit[0] > now:
                return hit[1]
        entry = self._fetch(grant)
        with self._lock:
            self._cache[grant] = (now + self.ttl, entry)
            if len(self._cache) > 10_000:
                self._cache = {g: v for g, v in self._cache.items() if v[0] > now}
        return entry

    def _fetch(self, grant: str) -> dict:
        req = urllib.request.Request(
            self.url,
            data=json.dumps({"grant": grant}).encode(),
            method="POST",
            headers={
                "authorization": f"Bearer {self._token}",
                "content-type": "application/json",
                "accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            if e.code in (404, 410):
                raise GrantRevoked(grant) from None
            raise RuntimeError(f"grant exchange failed: HTTP {e.code}") from None
        key = body.get("api_key")
        if not isinstance(key, str) or not key:
            raise RuntimeError("grant exchange answered without an api_key")
        return {"api_key": key, "tenant": body.get("tenant")}


class JwtGrantVerifier:
    """The MCP SDK ``TokenVerifier`` for hosted mode."""

    def __init__(
        self,
        issuer: str,
        audiences: list[str],
        exchange: GrantExchange,
        jwks_url: str | None = None,
        key_resolver: Callable[[str], Any] | None = None,
        leeway: float = 30.0,
    ) -> None:
        if key_resolver is None:
            import jwt

            # The JWK set is cached for five minutes as a whole; per-key
            # caching (`cache_keys`) would keep trusting a removed key.
            jwks = jwt.PyJWKClient(jwks_url or _jwks_url(issuer), cache_keys=False, lifespan=300)
            key_resolver = lambda token: jwks.get_signing_key_from_jwt(token).key  # noqa: E731
        self.issuer = issuer
        self.audiences = list(audiences)
        self.exchange = exchange
        self._key = key_resolver
        self.leeway = leeway

    def decode(self, token: str) -> dict:
        import jwt

        return jwt.decode(
            token,
            self._key(token),
            algorithms=list(ALGORITHMS),
            audience=self.audiences,
            # The metadata advertises the issuer with a trailing slash
            # (pydantic URL normalization); accept either form.
            issuer=[self.issuer.rstrip("/"), self.issuer.rstrip("/") + "/"],
            leeway=self.leeway,
            options={"require": ["exp", "iss", "aud", "grant"]},
        )

    def verify(self, token: str) -> TenantAccessToken | None:
        """Blocking: the token's access, or ``None`` (a 401) when it is
        invalid, expired, for another audience, or its grant is revoked."""
        import jwt

        try:
            claims = self.decode(token)
        except (jwt.PyJWTError, ValueError) as e:
            logger.info("kosha-mcp: token refused: %s", e)
            return None
        grant = claims.get("grant")
        if not isinstance(grant, str) or not grant:
            return None
        try:
            entry = self.exchange.key_for(grant)
        except GrantRevoked:
            logger.info("kosha-mcp: grant %s is revoked", grant)
            return None
        scope = claims.get("scope")
        scopes = scope.split() if isinstance(scope, str) else list(claims.get("scp") or [])
        aud = claims.get("aud")
        return TenantAccessToken(
            token=token,
            client_id=str(claims.get("client_id") or claims.get("azp") or ""),
            scopes=scopes,
            expires_at=int(claims["exp"]),
            resource=aud if isinstance(aud, str) else next(iter(aud or []), None),
            subject=claims.get("sub"),
            claims={k: claims[k] for k in ("iss", "sub", "grant") if k in claims},
            grant=grant,
            tenant=entry.get("tenant"),
            api_key=entry["api_key"],
        )

    async def verify_token(self, token: str) -> TenantAccessToken | None:
        import anyio

        return await anyio.to_thread.run_sync(self.verify, token)


def _jwks_url(issuer: str) -> str:
    return issuer.rstrip("/") + "/.well-known/jwks.json"


def default_audiences(resource_url: str) -> list[str]:
    """The resource URL, with and without a trailing slash, and its host."""
    base = resource_url.rstrip("/")
    host = urllib.parse.urlparse(base).netloc
    return [a for a in dict.fromkeys([base, base + "/", host]) if a]


def hosted_settings(
    issuer: str = DEFAULT_ISSUER,
    resource_url: str = DEFAULT_RESOURCE_URL,
    audiences: list[str] | None = None,
    jwks_url: str | None = None,
    grant_exchange_url: str | None = None,
    internal_token: str | None = None,
    verifier: JwtGrantVerifier | None = None,
) -> dict:
    """``FastMCP`` settings for hosted mode: auth, verifier, stateless HTTP."""
    from mcp.server.auth.settings import AuthSettings

    if verifier is None:
        internal_token = internal_token or os.environ.get(INTERNAL_TOKEN_ENV)
        if not internal_token:
            raise ValueError(f"--auth oauth needs {INTERNAL_TOKEN_ENV} for the grant exchange")
        exchange = GrantExchange(
            grant_exchange_url or issuer.rstrip("/") + "/internal/mcp/grant-key", internal_token
        )
        verifier = JwtGrantVerifier(
            issuer, audiences or default_audiences(resource_url), exchange, jwks_url
        )
    return {
        "auth": AuthSettings(
            issuer_url=issuer,
            resource_server_url=resource_url,
            required_scopes=None,
            # The verifier checks `aud` itself, against `audiences`.
            validate_token_resource=False,
        ),
        "token_verifier": verifier,
        "stateless_http": True,
        "json_response": True,
    }
