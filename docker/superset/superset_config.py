import os
from urllib.parse import quote_plus


def _required_secret(name: str, minimum_length: int) -> str:
    value = os.environ.get(name, "")
    if not value.strip():
        raise RuntimeError(f"{name} must be configured")
    if len(value) < minimum_length:
        raise RuntimeError(
            f"{name} must contain at least {minimum_length} characters"
        )
    normalized = value.lower()
    if any(
        marker in normalized
        for marker in ("change-this", "replace-with", "your_", "example")
    ):
        raise RuntimeError(f"{name} must not contain a placeholder value")
    if len(set(value)) < 8:
        raise RuntimeError(f"{name} must contain at least 8 distinct characters")
    return value


SECRET_KEY = _required_secret("SUPERSET_SECRET_KEY", 32)
_metadata_user = _required_secret("SUPERSET_DB_USER", 1)
_metadata_password = _required_secret("SUPERSET_DB_PASSWORD", 24)
_metadata_name = _required_secret("SUPERSET_DB_NAME", 1)
_metadata_host = os.getenv("SUPERSET_DB_HOST", "superset-db")
_metadata_port = os.getenv("SUPERSET_DB_PORT", "5432")
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://"
    f"{quote_plus(_metadata_user)}:{quote_plus(_metadata_password)}"
    f"@{_metadata_host}:{_metadata_port}/{quote_plus(_metadata_name)}"
)

REDIS_HOST = os.getenv("REDIS_HOST", "superset-redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
REDIS_URL = f"redis://{REDIS_HOST}:{REDIS_PORT}/{REDIS_DB}"
RATELIMIT_STORAGE_URI = REDIS_URL

CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "atmosync:",
    "CACHE_REDIS_URL": REDIS_URL,
}

DATA_CACHE_CONFIG = CACHE_CONFIG

SQL_MAX_ROW = 50000
ROW_LIMIT = 50000
TALISMAN_ENABLED = True
TALISMAN_CONFIG = {
    "force_https": False,
    "session_cookie_secure": False,
    "content_security_policy": {
        "default-src": ["'self'"],
        "img-src": ["'self'", "data:", "blob:"],
        "worker-src": ["'self'", "blob:"],
        "connect-src": ["'self'"],
        "object-src": ["'none'"],
    },
    "content_security_policy_nonce_in": ["script-src"],
}
WTF_CSRF_ENABLED = True
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
