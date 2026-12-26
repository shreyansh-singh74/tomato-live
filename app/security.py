import base64
import hashlib
import hmac
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Annotated

import jwt
from fastapi import Depends, Header, status

from app.config import get_settings
from app.errors import AppError
from app.models import UserRole

_SCRYPT_N = 2**14
_SCRYPT_R = 8
_SCRYPT_P = 1


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
    )
    salt_b64 = base64.b64encode(salt).decode("ascii")
    digest_b64 = base64.b64encode(digest).decode("ascii")
    return f"scrypt${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}${salt_b64}${digest_b64}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        scheme, n_str, r_str, p_str, salt_b64, digest_b64 = stored_hash.split("$")
        if scheme != "scrypt":
            return False
        salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(digest_b64)
        computed = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt,
            n=int(n_str),
            r=int(r_str),
            p=int(p_str),
        )
        return hmac.compare_digest(computed, expected)
    except Exception:
        return False


@dataclass(frozen=True, slots=True)
class AuthPrincipal:
    user_id: str
    role: UserRole
    email: str | None = None
    rider_id: str | None = None
    restaurant_id: str | None = None


def create_access_token(
    *,
    user_id: str,
    role: UserRole | str,
    email: str | None = None,
    rider_id: str | None = None,
    restaurant_id: str | None = None,
    expires_minutes: int | None = None,
) -> str:
    settings = get_settings()
    now = datetime.now(UTC)
    expire = now + timedelta(minutes=expires_minutes or settings.jwt_expire_minutes)
    payload: dict[str, object] = {
        "sub": user_id,
        "role": str(role),
        "iat": int(now.timestamp()),
        "exp": int(expire.timestamp()),
    }
    if email:
        payload["email"] = email
    if rider_id:
        payload["rider_id"] = rider_id
    if restaurant_id:
        payload["restaurant_id"] = restaurant_id
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> AuthPrincipal:
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
        return AuthPrincipal(
            user_id=str(payload["sub"]),
            role=UserRole(str(payload["role"])),
            email=payload.get("email"),
            rider_id=payload.get("rider_id"),
            restaurant_id=payload.get("restaurant_id"),
        )
    except (jwt.PyJWTError, ValueError) as exc:
        raise AppError(
            code="INVALID_TOKEN",
            message="Invalid or expired authentication token",
            status_code=status.HTTP_401_UNAUTHORIZED,
        ) from exc


def extract_bearer_token(authorization: str | None) -> str:
    if not authorization:
        raise AppError(
            code="MISSING_TOKEN",
            message="Authorization header with Bearer token is required",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )
    parts = authorization.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AppError(
            code="INVALID_AUTH_HEADER",
            message="Authorization header must use format: Bearer <token>",
            status_code=status.HTTP_401_UNAUTHORIZED,
        )
    return parts[1].strip()


def get_current_user(
    authorization: Annotated[str | None, Header()] = None,
) -> AuthPrincipal:
    token = extract_bearer_token(authorization)
    return decode_access_token(token)


CurrentUserDep = Annotated[AuthPrincipal, Depends(get_current_user)]


def require_roles(*allowed_roles: UserRole) -> Callable[[CurrentUserDep], AuthPrincipal]:
    allowed_set = set(allowed_roles)

    def _checker(user: CurrentUserDep) -> AuthPrincipal:
        if user.role not in allowed_set:
            raise AppError(
                code="FORBIDDEN",
                message=f"Role '{user.role}' is not permitted to perform this action",
                status_code=status.HTTP_403_FORBIDDEN,
            )
        return user

    return _checker
