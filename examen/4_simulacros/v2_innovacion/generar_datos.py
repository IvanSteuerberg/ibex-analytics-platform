"""Genera los datos del simulacro v2 (simula el fichero que se descargaría del Moodle el día del examen).

    python examen/4_simulacros/v2_innovacion/generar_datos.py

Crea en examen/4_simulacros/v2_innovacion/datos/:
  - innovacion_empresas.json   JSON Lines (un objeto por línea), años 2019-2024, con defectos reales
  - innovacion_2025.json       carga nueva: año 2025 de todas las empresas + correcciones de 2024

Es determinista (semilla fija): siempre genera exactamente los mismos ficheros.
"""
import json
import random
from datetime import date, timedelta
from pathlib import Path

SEED = 2026
N_EMPRESAS = 150
ANIOS = list(range(2019, 2025))
DESTINO = Path(__file__).resolve().parent / "datos"

# Perfiles de empresa (de aquí salen los grupos que debería encontrar el clustering)
PERFILES = {
    "gran_tecnologica": dict(peso=0.20, sectores=["Tecnologia"], ingresos=(3000, 8000), ratio_id=(0.05, 0.09),
                             empleados=(8000, 20000), patentes=(80, 200)),
    "industrial": dict(peso=0.30, sectores=["Industria", "Energia"], ingresos=(2000, 6000), ratio_id=(0.01, 0.025),
                       empleados=(5000, 15000), patentes=(10, 40)),
    "startup": dict(peso=0.30, sectores=["Tecnologia", "Salud", "Consumo"], ingresos=(5, 60), ratio_id=(0.3, 0.7),
                    empleados=(20, 300), patentes=(0, 8)),
    "biotech": dict(peso=0.20, sectores=["Salud"], ingresos=(150, 600), ratio_id=(0.2, 0.35),
                    empleados=(300, 2000), patentes=(20, 60)),
}
CIUDADES = {"España": ["Madrid", "Barcelona", "Valencia", "Bilbao", "Sevilla"],
            "Portugal": ["Lisboa", "Oporto"], "Francia": ["París", "Lyon"], "Alemania": ["Berlín", "Múnich"]}
TECNOLOGIAS = ["IA", "Cloud", "IoT", "Blockchain", "Big Data", "Robotica", "Biotecnologia", "Ciberseguridad", "5G"]
PREFIJOS = ["Nova", "Inno", "Tec", "Bio", "Data", "Indus", "Ener", "Green", "Quantum", "Smart", "Neo", "Alpha"]
SUFIJOS = ["Labs", "Systems", "Group", "Solutions", "Tech", "Corp", "Analytics", "Works", "Dynamics", "Health"]


def sector_sucio(sector: str, rnd: random.Random) -> str:
    """El sector llega escrito de formas distintas: mayúsculas, minúsculas y espacios."""
    forma = rnd.random()
    if forma < 0.55:
        return sector
    if forma < 0.70:
        return sector.upper()
    if forma < 0.85:
        return sector.lower()
    return f"  {sector} "


def crear_empresas(rnd: random.Random) -> list:
    # Nombres únicos: todas las combinaciones prefijo+sufijo (120), barajadas, y un número si se acaban
    combinaciones = [f"{a}{b}" for a in PREFIJOS for b in SUFIJOS]
    rnd.shuffle(combinaciones)
    empresas = []
    perfiles = list(PERFILES)
    pesos = [PERFILES[p]["peso"] for p in perfiles]
    for i in range(1, N_EMPRESAS + 1):
        perfil = rnd.choices(perfiles, weights=pesos)[0]
        p = PERFILES[perfil]
        base = combinaciones[(i - 1) % len(combinaciones)]
        nombre = base if i <= len(combinaciones) else f"{base} {i // len(combinaciones) + 1}"
        pais = rnd.choices(list(CIUDADES), weights=[0.6, 0.15, 0.15, 0.1])[0]
        empresas.append(dict(
            empresa_id=f"E{i:03d}",
            nombre=nombre,
            sector=rnd.choice(p["sectores"]),
            pais=pais,
            ciudad=rnd.choice(CIUDADES[pais]),
            fecha_alta=date(2005, 1, 1) + timedelta(days=rnd.randint(0, 365 * 15)),
            tecnologias=rnd.sample(TECNOLOGIAS, rnd.randint(1, 4)),
            ingresos_base=rnd.uniform(*p["ingresos"]),
            ratio_id=rnd.uniform(*p["ratio_id"]),
            empleados_base=rnd.randint(*p["empleados"]),
            patentes_base=rnd.randint(*p["patentes"]),
            crecimiento=rnd.uniform(-0.03, 0.12),
        ))
    return empresas


def fila(emp: dict, anio: int, rnd: random.Random, con_defectos: bool = True) -> dict:
    t = anio - 2019
    ingresos = emp["ingresos_base"] * (1 + emp["crecimiento"]) ** t * rnd.uniform(0.95, 1.05)
    inversion = ingresos * emp["ratio_id"] * rnd.uniform(0.9, 1.1)
    empleados = int(emp["empleados_base"] * (1 + emp["crecimiento"] / 2) ** t * rnd.uniform(0.97, 1.03))
    patentes = max(0, int(emp["patentes_base"] * rnd.uniform(0.7, 1.3)))

    inversion = round(inversion, 2)
    patentes_valor = patentes
    if con_defectos:
        if rnd.random() < 0.02:
            inversion = 100.0  # justo en el límite de la regla del ejercicio
        if rnd.random() < 0.05:
            inversion = None   # dato no reportado
        if rnd.random() < 0.03:
            patentes_valor = None

    return {
        "empresa_id": emp["empresa_id"],
        "nombre": emp["nombre"],
        "sector": sector_sucio(emp["sector"], rnd) if con_defectos else emp["sector"],
        "sede": {"pais": emp["pais"], "ciudad": emp["ciudad"]},
        "fecha_alta": emp["fecha_alta"].strftime("%d/%m/%Y"),
        "anio": anio,
        "ingresos": round(ingresos, 2),
        "inversion_innovacion": inversion,
        "empleados": empleados,
        "patentes": patentes_valor,
        "tecnologias": emp["tecnologias"],
    }


def escribir_jsonl(filas: list, ruta: Path):
    with ruta.open("w", encoding="utf-8") as f:
        for r in filas:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def main():
    rnd = random.Random(SEED)
    DESTINO.mkdir(parents=True, exist_ok=True)
    empresas = crear_empresas(rnd)

    filas = [fila(emp, anio, rnd) for emp in empresas for anio in ANIOS]
    duplicadas = rnd.sample(filas, 18)          # filas repetidas tal cual (carga duplicada)
    filas = filas + duplicadas
    rnd.shuffle(filas)
    escribir_jsonl(filas, DESTINO / "innovacion_empresas.json")

    # Carga nueva: 2025 completo + 12 filas de 2024 corregidas (inversión revisada al alza)
    nuevas = [fila(emp, 2025, rnd, con_defectos=False) for emp in empresas]
    corregidas = []
    for emp in rnd.sample(empresas, 12):
        r = fila(emp, 2024, rnd, con_defectos=False)
        r["inversion_innovacion"] = round(r["inversion_innovacion"] * 1.25, 2)
        corregidas.append(r)
    escribir_jsonl(nuevas + corregidas, DESTINO / "innovacion_2025.json")

    print(f"innovacion_empresas.json: {len(filas)} filas | innovacion_2025.json: {len(nuevas) + len(corregidas)} filas")


if __name__ == "__main__":
    main()
