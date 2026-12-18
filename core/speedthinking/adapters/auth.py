"""Authentication boundary adapters (JwtAuth and RecordingAuth)."""

from __future__ import annotations

import time
from typing import Any, Callable, Protocol

import jwt
from pydantic import BaseModel, Field

from speedthinking.adapters.clock import Clock
from speedthinking.recorder import record_sync
from speedthinking.redact import pseudo_id


class AuthResult(BaseModel):
    """Structured outcome of verifying an auth token."""

    valid: bool
    expired: bool
    age_s: float = 0.0
    ttl_remaining_s: float = 0.0
    claims: dict[str, Any] = Field(default_factory=dict)


class Auth(Protocol):
    """Protocol for token verification boundary."""

    def verify(self, token: str) -> AuthResult: ...


class JwtAuth:
    """HS256 JWT verifier (and helper token issuer for demo login)."""

    def __init__(
        self,
        secret: str,
        *,
        algorithm: str = "HS256",
        clock: Clock | None = None,
    ) -> None:
        self._secret = secret
        self._algorithm = algorithm
        self._clock = clock

    def issue_token(
        self,
        *,
        sub: str,
        role: str = "customer",
        scope: str = "shop",
        ttl_s: float = 900.0,
    ) -> str:
        """Issue an HS256 JWT (non-recorded login helper)."""
        now = self._clock.now() if self._clock is not None else time.time()
        payload = {
            "sub": sub,
            "role": role,
            "scope": scope,
            "iat": now,
            "exp": now + ttl_s,
        }
        return jwt.encode(payload, self._secret, algorithm=self._algorithm)

    def verify(self, token: str) -> AuthResult:
        """Verify HS256 JWT signature and evaluate expiry against current clock."""
        if not token:
            return AuthResult(valid=False, expired=False)
        try:
            payload = jwt.decode(
                token,
                self._secret,
                algorithms=[self._algorithm],
                options={"verify_exp": False},
            )
        except jwt.InvalidTokenError:
            return AuthResult(valid=False, expired=False)

        now = self._clock.now() if self._clock is not None else time.time()
        iat = float(payload.get("iat", now))
        exp = float(payload.get("exp", now))
        age_s = max(0.0, now - iat)
        ttl_remaining_s = exp - now
        expired = now >= exp
        claims = {
            "sub": str(payload.get("sub", "")),
            "role": str(payload.get("role", "customer")),
            "scope": str(payload.get("scope", "shop")),
        }
        return AuthResult(
            valid=not expired,
            expired=expired,
            age_s=age_s,
            ttl_remaining_s=ttl_remaining_s,
            claims=claims,
        )


class RecordingAuth:
    """Recording wrapper around Auth that never stores raw tokens or secrets."""

    def __init__(
        self,
        inner: Auth,
        *,
        get_mode: Callable[[], str],
        on_recorder_error: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._get_mode = get_mode
        self._on_recorder_error = on_recorder_error

    def verify(self, token: str) -> AuthResult:
        has_token = bool(token)

        def _capture_result(res: AuthResult) -> tuple[dict[str, Any], bool]:
            sub_raw = str(res.claims.get("sub", ""))
            redacted_claims = {
                "sub": pseudo_id(sub_raw) if sub_raw else "",
                "role": res.claims.get("role"),
                "scope": res.claims.get("scope"),
            }
            return {
                "valid": res.valid,
                "expired": res.expired,
                "age_s": round(res.age_s, 6),
                "ttl_remaining_s": round(res.ttl_remaining_s, 6),
                "claims": redacted_claims,
            }, False

        return record_sync(
            mode=self._get_mode(),
            kind="auth",
            op="verify",
            fn=lambda: self._inner.verify(token),
            capture_args=lambda: ({"has_token": has_token}, False),
            capture_result=_capture_result,
            on_recorder_error=self._on_recorder_error,
        )
