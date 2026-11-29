"""Make tests/fake_rio.py importable."""

import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))
