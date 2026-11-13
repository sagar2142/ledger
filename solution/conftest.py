import sys
from pathlib import Path

# make `import ledger` work regardless of where pytest is launched from
sys.path.insert(0, str(Path(__file__).resolve().parent))
