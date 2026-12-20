import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
# Mesmo sys.path que o Airflow monta: plugins/ é onde vive o pacote medalhao.
sys.path.insert(0, str(RAIZ / "plugins"))
