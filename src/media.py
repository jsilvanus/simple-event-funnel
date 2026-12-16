import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

from .database import db_manager
from .models import MediaAsset

logger = logging.getLogger("simple-event-funnel.media")

ALLOWED_IMAGE_TYPES = {
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
}
MAX_IMAGE_BYTES = 10 * 1024 * 1024  # 10 MB

_memory_media_bytes: Dict[str, bytes] = {}


def _media_dir() -> Optional[Path]:
    raw = os.getenv("MEDIA_DIR", "").strip()
    if not raw:
        return None
    p = Path(raw)
    p.mkdir(parents=True, exist_ok=True)
    return p


async def save_uploaded_image(
    tenant_id: str,
    event_id: Optional[str],
    filename: str,
    content_type: str,
    data: bytes,
    created_by: Optional[str],
    public_base_url: str,
) -> MediaAsset:
    if content_type not in ALLOWED_IMAGE_TYPES:
        raise ValueError(f"Unsupported image content_type '{content_type}'. Allowed: {', '.join(ALLOWED_IMAGE_TYPES)}")
    if not data or len(data) > MAX_IMAGE_BYTES:
        raise ValueError("Image must be between 1 byte and 10 MB.")

    asset_id = uuid.uuid4().hex[:16]
    ext = ALLOWED_IMAGE_TYPES[content_type]
    storage_key = f"{tenant_id}/{asset_id}{ext}"
    backend = "memory"

    s3_endpoint = os.getenv("S3_ENDPOINT", "").strip()
    s3_bucket = os.getenv("S3_BUCKET", "").strip()
    s3_access = os.getenv("S3_ACCESS_KEY", "").strip()
    s3_secret = os.getenv("S3_SECRET_KEY", "").strip()

    if s3_endpoint and s3_bucket and s3_access and s3_secret:
        try:
            import boto3  # type: ignore

            client = boto3.client(
                "s3",
                endpoint_url=s3_endpoint,
                aws_access_key_id=s3_access,
                aws_secret_access_key=s3_secret,
            )
            client.put_object(Bucket=s3_bucket, Key=storage_key, Body=data, ContentType=content_type)
            backend = "s3"
        except Exception as exc:
            logger.warning("S3 upload failed (%s); falling back to local/memory storage.", exc)

    if backend != "s3":
        mdir = _media_dir()
        if mdir is not None:
            target_path = mdir / f"{asset_id}{ext}"
            target_path.write_bytes(data)
            backend = "local"
        else:
            _memory_media_bytes[asset_id] = data
            backend = "memory"

    base = public_base_url.rstrip("/")
    asset = MediaAsset(
        id=asset_id,
        tenant_id=tenant_id,
        event_id=event_id,
        filename=filename or f"upload{ext}",
        content_type=content_type,
        size_bytes=len(data),
        storage_backend=backend,  # type: ignore[arg-type]
        storage_key=storage_key,
        public_url=f"{base}/api/v1/media/{asset_id}",
        created_by=created_by,
        created_at=datetime.now(timezone.utc).isoformat(),
    )
    return await db_manager.save_media_asset(asset)


async def read_media_bytes(asset: MediaAsset) -> Optional[bytes]:
    if asset.storage_backend == "memory":
        return _memory_media_bytes.get(asset.id)
    if asset.storage_backend == "local":
        mdir = _media_dir()
        if mdir is not None:
            ext = ALLOWED_IMAGE_TYPES.get(asset.content_type, "")
            p = mdir / f"{asset.id}{ext}"
            if p.exists():
                return p.read_bytes()
    if asset.storage_backend == "s3":
        s3_endpoint = os.getenv("S3_ENDPOINT", "").strip()
        s3_bucket = os.getenv("S3_BUCKET", "").strip()
        s3_access = os.getenv("S3_ACCESS_KEY", "").strip()
        s3_secret = os.getenv("S3_SECRET_KEY", "").strip()
        if s3_endpoint and s3_bucket and s3_access and s3_secret:
            import boto3  # type: ignore

            client = boto3.client(
                "s3",
                endpoint_url=s3_endpoint,
                aws_access_key_id=s3_access,
                aws_secret_access_key=s3_secret,
            )
            obj = client.get_object(Bucket=s3_bucket, Key=asset.storage_key)
            return obj["Body"].read()
    return None
