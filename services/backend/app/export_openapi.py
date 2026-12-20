"""Generate the versioned OpenAPI contract from the code.

    python -m app.export_openapi      (from services/backend)
"""

import json
from pathlib import Path

from app.main import create_app


CONTRACT_PATH = (
    Path(__file__).resolve().parents[2] / "contracts" / "openapi.json"
)


def render_openapi() -> str:
    """OpenAPI document as stable, diff-friendly JSON text."""

    schema = create_app().openapi()
    return json.dumps(schema, indent=2, ensure_ascii=False) + "\n"


def main() -> None:
    CONTRACT_PATH.write_text(render_openapi(), encoding="utf-8", newline="\n")
    print(f"OpenAPI contract written to {CONTRACT_PATH}")


if __name__ == "__main__":
    main()
