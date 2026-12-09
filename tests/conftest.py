import sys
from pathlib import Path

# Make `include`, `data_generator` and `dags` importable when pytest runs
# from anywhere (host or inside the airflow container).
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
