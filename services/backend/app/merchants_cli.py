"""Merchant reference commands (from services/backend, DATABASE_URL set).

    python -m app.merchants_cli load --source ..\\..\\data\\merchants.json
    python -m app.merchants_cli export --destination s3://lake/bronze/reference/merchants.json
    python -m app.merchants_cli export --destination merchants_export.json
"""

import argparse
from pathlib import Path

from app.config import Settings
from app.db import init_schema, make_engine, make_session_factory
from app.services import merchants as service


def upload_to_s3(text: str, destination: str, settings: Settings, client=None) -> None:
    """Upload to s3://bucket/key on MinIO (S3 API, boto3)."""

    bucket, _, key = destination.removeprefix("s3://").partition("/")
    if not bucket or not key:
        raise ValueError("Destination must look like s3://bucket/key")

    if client is None:
        import boto3

        client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            aws_access_key_id=settings.minio_root_user,
            aws_secret_access_key=settings.minio_root_password,
            region_name="us-east-1",
        )
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=text.encode("utf-8"),
        ContentType="application/json",
    )


def write_export(text: str, destination: str, settings: Settings) -> None:
    if destination.startswith("s3://"):
        upload_to_s3(text, destination, settings)
    else:
        Path(destination).write_text(text, encoding="utf-8", newline="\n")


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    load = commands.add_parser("load", help="Load merchants.json (idempotent)")
    load.add_argument("--source", type=Path, help="Default: MERCHANTS_SOURCE_PATH")

    export = commands.add_parser("export", help="Export the reference")
    export.add_argument(
        "--destination", required=True,
        help="Local file or s3://bucket/key (MinIO)",
    )

    args = parser.parse_args(argv)
    settings = Settings()
    engine = make_engine(settings.database_url)
    init_schema(engine)

    with make_session_factory(engine)() as session:
        if args.command == "load":
            source = args.source or settings.merchants_source_path
            if source is None:
                parser.error("--source or MERCHANTS_SOURCE_PATH is required")
            total = service.load_merchants_file(session, source)
            print(f"Merchants in database: {total}")
        else:
            merchants = service.export_merchants(session)
            write_export(
                service.to_merchants_json(merchants), args.destination, settings
            )
            print(f"Exported {len(merchants)} merchants to {args.destination}")

    engine.dispose()


if __name__ == "__main__":
    main()
