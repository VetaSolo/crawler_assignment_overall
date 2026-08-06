#!/usr/bin/env python3
from __future__ import annotations
import sys
from pathlib import Path
_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(_ROOT / "src"))
from main import cli_main
if __name__ == "__main__":
    cli_main()
