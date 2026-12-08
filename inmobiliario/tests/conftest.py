import csv
import random
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
FIXTURES = Path(__file__).parent / "fixtures"

from inmointel.config import load_config  # noqa: E402


@pytest.fixture
def cfg(tmp_path):
    return load_config({"general": {"database": str(tmp_path / "db.sqlite"), "import_dir": str(tmp_path / "import"),
                                    "export_dir": str(tmp_path / "export"), "backup_dir": str(tmp_path / "bk"),
                                    "log_file": str(tmp_path / "log.txt")},
                        "sources": {"idealista_api": {"enabled": False}}})


def write_synthetic_csv(path: Path, seed: int = 1, n_per: int = 12):
    """Datos SINTÉTICOS solo para pruebas (dominio .invalid): no son anuncios reales."""
    random.seed(seed)
    munis = [("Toledo", 39.8559, -4.0243, 1700, 8.5), ("Bargas", 39.939, -4.020, 1300, 7.0),
             ("Illescas", 40.125, -3.849, 1500, 8.0)]
    rows, i = [], 0
    for op in ("venta", "alquiler"):
        for m, lat, lon, pm2, rm2 in munis:
            for k in range(n_per):
                i += 1
                s = random.randint(55, 130)
                price = round(s * (pm2 if op == "venta" else rm2) * random.uniform(0.8, 1.2), 0)
                desc = "Piso en buen estado."
                if op == "venta" and k == 0:
                    desc = "Piso ocupado, a reformar, se vende sin posesión."
                rows.append(dict(fuente="test", id_anuncio=f"T{i}", url=f"https://ejemplo.invalid/{i}", operacion=op,
                                 tipo="piso", titulo=f"Piso prueba {i}", descripcion=desc, precio=price,
                                 superficie_construida=s, habitaciones=max(1, min(4, s // 30)), banos=1, estado="",
                                 municipio=m, provincia="Toledo", lat=lat + random.uniform(-.01, .01),
                                 lon=lon + random.uniform(-.01, .01)))
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    return rows
