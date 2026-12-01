"""Generador reproducible (semilla fija) de los datasets sintéticos sucios para los 3 exámenes.

Ejecución:
    python examen/4_simulacros/antiguos_2h_con_mvc/datos/generar_datos.py
"""
from __future__ import annotations

import csv
import json
import random
import shutil
from datetime import date, timedelta
from pathlib import Path

SEED = 42
DATOS_DIR = Path(__file__).resolve().parent
REPO_ROOT = DATOS_DIR.parents[3]
RAW_IBEX_DIR = REPO_ROOT / "data" / "raw"


def generar_examen1(rng: random.Random) -> None:
    """Examen 1 (fácil): IBEX reducido (sentimiento real + companies.json + precios sintéticos de 5 tickers)."""
    out_dir = DATOS_DIR / "examen1"
    out_dir.mkdir(parents=True, exist_ok=True)

    # Copiar ficheros reales del repositorio
    for fname in ("sentimiento_ibex.csv", "companies.json"):
        src = RAW_IBEX_DIR / fname
        if not src.exists():
            raise FileNotFoundError(f"No se encontró {src}")
        shutil.copy2(src, out_dir / fname)

    tickers_meta = [
        ("BBVA.MC", "Financial Services", 11.20),
        ("SAN.MC", "Financial Services", 5.40),
        ("IBE.MC", "Utilities", 13.50),
        ("REP.MC", "Energy", 12.10),
        ("ITX.MC", "Consumer Cyclical", 48.50),
    ]

    # Días laborables del 2025-01-02 al 2025-09-30
    fechas = []
    cur = date(2025, 1, 2)
    fin = date(2025, 9, 30)
    while cur <= fin:
        if cur.weekday() < 5:
            fechas.append(cur)
        cur += timedelta(days=1)

    filas = []
    for ticker, sector, precio_base in tickers_meta:
        precio = precio_base
        for idx, d in enumerate(fechas):
            # 3 regímenes claros para que el clustering (especialmente en BBVA.MC) tenga estructura nítida
            regimen = idx % 3
            if regimen == 0:
                # Sesión tranquila: variación pequeña, rango estrecho, volumen bajo
                open_p = round(precio * (1 + rng.uniform(-0.004, 0.004)), 2)
                close_p = round(open_p * (1 + rng.uniform(-0.005, 0.006)), 2)
                high_p = round(max(open_p, close_p) * (1 + rng.uniform(0.002, 0.006)), 2)
                low_p = round(min(open_p, close_p) * (1 - rng.uniform(0.002, 0.006)), 2)
                vol = rng.randint(1_800_000, 3_200_000)
            elif regimen == 1:
                # Sesión alcista fuerte: subida clara, rango medio, volumen medio-alto
                open_p = round(precio * (1 + rng.uniform(0.002, 0.008)), 2)
                close_p = round(open_p * (1 + rng.uniform(0.018, 0.032)), 2)
                high_p = round(close_p * (1 + rng.uniform(0.004, 0.010)), 2)
                low_p = round(open_p * (1 - rng.uniform(0.002, 0.006)), 2)
                vol = rng.randint(6_500_000, 9_500_000)
            else:
                # Sesión bajista volátil: caída, rango muy amplio, volumen muy alto
                open_p = round(precio * (1 + rng.uniform(-0.003, 0.005)), 2)
                close_p = round(open_p * (1 - rng.uniform(0.016, 0.030)), 2)
                high_p = round(open_p * (1 + rng.uniform(0.012, 0.022)), 2)
                low_p = round(close_p * (1 - rng.uniform(0.012, 0.022)), 2)
                vol = rng.randint(12_000_000, 17_500_000)

            # Tendencia suave con reversión a la media para evitar deriva extrema
            precio = max(precio_base * 0.75, min(precio_base * 1.35, close_p * 0.85 + precio_base * 0.15))

            filas.append({
                "Date": d.isoformat(),
                "Ticker": ticker,
                "Sector": sector,
                "Open": f"{open_p:.2f}",
                "High": f"{high_p:.2f}",
                "Low": f"{low_p:.2f}",
                "Close": f"{close_p:.2f}",
                "Volume": str(vol),
            })

    # Inyectar defectos leves y controlados:
    # 1) 5 nulos en Close (filas inválidas que deberán eliminarse en silver)
    for pos in (15, 140, 310, 520, 790):
        filas[pos]["Close"] = ""
    # 2) 6 nulos en Volume (permitidos en silver; NO deben descartarse)
    for pos in (22, 188, 355, 490, 630, 845):
        filas[pos]["Volume"] = ""
    # 3) 8 filas duplicadas exactas
    duplicadas = [dict(filas[i]) for i in (5, 42, 111, 250, 405, 580, 710, 900)]
    filas.extend(duplicadas)

    ruta_csv = out_dir / "precios_ibex_sintetico.csv"
    with ruta_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["Date", "Ticker", "Sector", "Open", "High", "Low", "Close", "Volume"],
            delimiter=";",
        )
        writer.writeheader()
        writer.writerows(filas)

    print(f"[Examen 1] Generado {ruta_csv.name}: {len(filas)} filas (+ sentimiento_ibex.csv y companies.json)")


def _formatear_numero(valor: float, usar_coma: bool) -> str:
    txt = f"{valor:.2f}"
    return txt.replace(".", ",") if usar_coma else txt


def generar_examen2(rng: random.Random) -> None:
    """Examen 2 (medio): Consumo eléctrico por CCAA (CSV ancho -> unpivot, JSON sucio, actualización MERGE)."""
    out_dir = DATOS_DIR / "examen2"
    out_dir.mkdir(parents=True, exist_ok=True)

    # Metadatos de las 8 CCAA con nombres deliberadamente inconsistentes en el JSON
    ccaa_defs = [
        # (col_csv, codigo, nombre_sucio_json, zona, poblacion_miles, cap_renovable_mw, consumo_base_mwh)
        ("Andalucia", "ES-AN", "  ANDALUCÍA ", "Sur", 8584.0, 11200.0, 112000.0),
        ("Cataluna", "ES-CT", "cataluña", "Este", 7901.0, 6200.0, 126000.0),
        ("Madrid", "ES-MD", "  Madrid", "Centro", 6859.0, 1400.0, 108000.0),
        ("Valencia", "ES-VC", "C. Valenciana", "Este", 5216.0, 4800.0, 76000.0),
        ("Galicia", "ES-GA", "GALICIA ", "Norte", 2699.0, 7900.0, 46000.0),
        ("Castilla_y_Leon", "ES-CL", "Castilla y León", "Centro", 2383.0, 13400.0, 39000.0),
        ("Pais_Vasco", "ES-PV", "País Vasco", "Norte", 2216.0, 1650.0, 52000.0),
        ("Aragon", "ES-AR", " aragón ", "Norte", 1341.0, 8900.0, 29000.0),
    ]

    ccaa_json = [
        {
            "codigo_ccaa": cod,
            "nombre_ccaa": nombre_sucio,
            "zona": zona,
            "poblacion_miles": pob,
            "capacidad_renovable_mw": ren,
        }
        for _, cod, nombre_sucio, zona, pob, ren, _ in ccaa_defs
    ]
    ruta_json = out_dir / "ccaa_info.json"
    with ruta_json.open("w", encoding="utf-8") as f:
        json.dump(ccaa_json, f, ensure_ascii=False, indent=2)

    cols = ["Fecha"] + [c[0] for c in ccaa_defs]

    # Generar consumos limpios del 2025-01-01 al 2025-06-10 (161 días)
    valores_por_fecha: dict[date, dict[str, float]] = {}
    cur = date(2025, 1, 1)
    fin_total = date(2025, 6, 10)
    while cur <= fin_total:
        es_finde = cur.weekday() >= 5
        factor_finde = 0.82 if es_finde else 1.0
        # Estacionalidad suave (invierno más consumo, primavera algo menos)
        factor_mes = {1: 1.12, 2: 1.08, 3: 1.00, 4: 0.94, 5: 0.96, 6: 1.05}[cur.month]
        valores_por_fecha[cur] = {}
        for col, _, _, _, _, _, base in ccaa_defs:
            ruido = rng.gauss(1.0, 0.035)
            valores_por_fecha[cur][col] = round(base * factor_finde * factor_mes * ruido, 2)
        cur += timedelta(days=1)

    # 1) Fichero base: 2025-01-01 a 2025-05-31 (151 días)
    filas_base = []
    cur = date(2025, 1, 1)
    fin_base = date(2025, 5, 31)
    while cur <= fin_base:
        fecha_str = cur.strftime("%d/%m/%Y") if rng.random() < 0.30 else cur.isoformat()
        fila = {"Fecha": fecha_str}
        for col, *_ in ccaa_defs:
            fila[col] = _formatear_numero(valores_por_fecha[cur][col], usar_coma=(rng.random() < 0.25))
        filas_base.append(fila)
        cur += timedelta(days=1)

    # Inyectar valores inválidos ("N/A" y "") en 10 celdas controladas (no en las fechas de actualización)
    celdas_malas = [
        (4, "Andalucia", "N/A"),
        (12, "Cataluna", ""),
        (25, "Madrid", "N/A"),
        (38, "Valencia", ""),
        (51, "Galicia", "N/A"),
        (67, "Castilla_y_Leon", ""),
        (82, "Pais_Vasco", "N/A"),
        (95, "Aragon", ""),
        (110, "Andalucia", ""),
        (124, "Madrid", "N/A"),
    ]
    for idx_fila, col_nombre, valor_malo in celdas_malas:
        filas_base[idx_fila][col_nombre] = valor_malo

    # Inyectar 6 filas duplicadas exactas
    for idx_dup in (3, 20, 45, 70, 100, 130):
        filas_base.append(dict(filas_base[idx_dup]))

    ruta_base = out_dir / "consumo_ccaa_ancho.csv"
    with ruta_base.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=cols, delimiter=";")
        writer.writeheader()
        writer.writerows(filas_base)

    # 2) Fichero de actualización incremental:
    #    - 2025-05-22..2025-05-26: 5 días repetidos idénticos
    #    - 2025-05-27..2025-05-31: 5 días corregidos (+5% consolidado)
    #    - 2025-06-01..2025-06-10: 10 días nuevos
    filas_act = []
    cur = date(2025, 5, 22)
    while cur <= fin_total:
        fecha_str = cur.strftime("%d/%m/%Y") if rng.random() < 0.35 else cur.isoformat()
        fila = {"Fecha": fecha_str}
        factor_corr = 1.05 if date(2025, 5, 27) <= cur <= date(2025, 5, 31) else 1.0
        for col, *_ in ccaa_defs:
            val = round(valores_por_fecha[cur][col] * factor_corr, 2)
            fila[col] = _formatear_numero(val, usar_coma=(rng.random() < 0.25))
        filas_act.append(fila)
        cur += timedelta(days=1)

    ruta_act = out_dir / "consumo_ccaa_actualizacion.csv"
    with ruta_act.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=cols, delimiter=";")
        writer.writeheader()
        writer.writerows(filas_act)

    print(
        f"[Examen 2] Generados {ruta_base.name} ({len(filas_base)} filas), "
        f"{ruta_act.name} ({len(filas_act)} filas) y {ruta_json.name} ({len(ccaa_json)} CCAA)"
    )


def generar_examen3(rng: random.Random) -> None:
    """Examen 3 (difícil): Sensores IoT urbanos (3 fuentes, mergeSchema, huérfanos, ventanas, clustering)."""
    out_dir = DATOS_DIR / "examen3"
    out_dir.mkdir(parents=True, exist_ok=True)

    # Fuente 3: zonas_ciudad.csv (con zona_id sucio: espacios y minúsculas)
    zonas = [
        {"zona_id": " z01 ", "nombre_zona": "Centro Histórico", "tipo_zona": "Tráfico intenso", "superficie_km2": "4.2", "poblacion": "68000"},
        {"zona_id": "Z02", "nombre_zona": "Ensanche Norte", "tipo_zona": "Mixta", "superficie_km2": "7.5", "poblacion": "54000"},
        {"zona_id": "z03 ", "nombre_zona": "Polígono Industrial", "tipo_zona": "Industrial", "superficie_km2": "9.8", "poblacion": "14000"},
        {"zona_id": " Z04", "nombre_zona": "Parque Ribera", "tipo_zona": "Residencial", "superficie_km2": "6.1", "poblacion": "32000"},
    ]
    ruta_zonas = out_dir / "zonas_ciudad.csv"
    with ruta_zonas.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["zona_id", "nombre_zona", "tipo_zona", "superficie_km2", "poblacion"],
            delimiter=";",
        )
        writer.writeheader()
        writer.writerows(zonas)

    # Fuente 2: catalogo_sensores.json (8 activos con lecturas + 3 en mantenimiento sin lecturas)
    catalogo = [
        {"sensor_id": "SENS-01", "modelo": "AirSense-X2", "zona_id": "Z01", "anio_instalacion": 2022, "estado": "Activo"},
        {"sensor_id": "SENS-02", "modelo": "AirSense-X2", "zona_id": "Z01", "anio_instalacion": 2023, "estado": "Activo"},
        {"sensor_id": "SENS-03", "modelo": "UrbanNode-M1", "zona_id": "Z02", "anio_instalacion": 2021, "estado": "Activo"},
        {"sensor_id": "SENS-04", "modelo": "UrbanNode-M1", "zona_id": "Z02", "anio_instalacion": 2022, "estado": "Activo"},
        {"sensor_id": "SENS-05", "modelo": "InduAir-Pro", "zona_id": "Z03", "anio_instalacion": 2020, "estado": "Activo"},
        {"sensor_id": "SENS-06", "modelo": "InduAir-Pro", "zona_id": "Z03", "anio_instalacion": 2023, "estado": "Activo"},
        {"sensor_id": "SENS-07", "modelo": "EcoStat-Lite", "zona_id": "Z04", "anio_instalacion": 2022, "estado": "Activo"},
        {"sensor_id": "SENS-08", "modelo": "EcoStat-Lite", "zona_id": "Z04", "anio_instalacion": 2024, "estado": "Activo"},
        # 3 sensores en catálogo sin lecturas (para detectar con anti-join)
        {"sensor_id": "SENS-11", "modelo": "AirSense-X2", "zona_id": "Z01", "anio_instalacion": 2024, "estado": "Mantenimiento"},
        {"sensor_id": "SENS-12", "modelo": "UrbanNode-M1", "zona_id": "Z02", "anio_instalacion": 2024, "estado": "Mantenimiento"},
        {"sensor_id": "SENS-13", "modelo": "EcoStat-Lite", "zona_id": "Z04", "anio_instalacion": 2024, "estado": "Mantenimiento"},
    ]
    ruta_cat = out_dir / "catalogo_sensores.json"
    with ruta_cat.open("w", encoding="utf-8") as f:
        json.dump(catalogo, f, ensure_ascii=False, indent=2)

    # Perfiles de emisión bien diferenciados en 3 clústeres naturales:
    # - Perfil alto (Z01 / Z03): alta contaminación y tráfico/ruido
    # - Perfil medio (Z02 / huérfanos): valores intermedios
    # - Perfil bajo (Z04): residencial tranquilo
    perfiles = {
        "SENS-01": (44.0, 62.0, 74.0, 14500),
        "SENS-02": (41.0, 58.0, 72.0, 13800),
        "SENS-03": (24.0, 36.0, 61.0, 7600),
        "SENS-04": (26.0, 38.0, 63.0, 8100),
        "SENS-05": (49.0, 68.0, 76.0, 12900),
        "SENS-06": (46.0, 65.0, 75.0, 12200),
        "SENS-07": (10.5, 16.0, 47.0, 2100),
        "SENS-08": (11.5, 18.0, 49.0, 2400),
        # 2 sensores huérfanos (aparecen en lecturas Q1 pero NO en catalogo_sensores.json)
        "SENS-98": (25.0, 35.0, 60.0, 7200),
        "SENS-99": (12.0, 19.0, 50.0, 2600),
    }

    def generar_lectura(d: date, sensor_id: str, con_temp: bool = False) -> dict[str, str]:
        pm_m, no2_m, ruido_m, flujo_m = perfiles[sensor_id]
        # Ligera variación por fin de semana
        f_wk = 0.85 if d.weekday() >= 5 else 1.0
        pm25 = max(2.0, round(rng.gauss(pm_m * f_wk, 3.2), 2))
        no2 = max(3.0, round(rng.gauss(no2_m * f_wk, 4.5), 2))
        ruido = max(35.0, round(rng.gauss(ruido_m * (0.94 if d.weekday() >= 5 else 1.0), 2.2), 2))
        flujo = max(300, int(rng.gauss(flujo_m * f_wk, 650)))

        pm_txt = _formatear_numero(pm25, usar_coma=(rng.random() < 0.10))
        fila = {
            "fecha": d.isoformat(),
            "sensor_id": sensor_id,
            "pm25": pm_txt,
            "no2": f"{no2:.2f}",
            "ruido_db": f"{ruido:.2f}",
            "flujo_vehiculos": str(flujo),
        }
        if con_temp:
            # Abril: 14-21 °C
            temp = round(rng.gauss(17.5, 2.8), 1)
            fila["temperatura_c"] = f"{temp:.1f}"
        return fila

    # Fuente 1a: Q1 (2025-01-01 a 2025-03-31, 90 días)
    filas_q1 = []
    cur = date(2025, 1, 1)
    fin_q1 = date(2025, 3, 31)
    sensores_reg = [f"SENS-0{i}" for i in range(1, 9)]
    while cur <= fin_q1:
        for sid in sensores_reg:
            filas_q1.append(generar_lectura(cur, sid, con_temp=False))
        # Los huérfanos emiten solo durante enero (31 días)
        if cur.month == 1:
            filas_q1.append(generar_lectura(cur, "SENS-98", con_temp=False))
            filas_q1.append(generar_lectura(cur, "SENS-99", con_temp=False))
        cur += timedelta(days=1)

    # Inyectar defectos en Q1:
    # 1) 8 valores imposibles (negativos)
    for pos in (18, 95, 180, 275, 360, 445, 550, 680):
        if pos % 2 == 0:
            filas_q1[pos]["pm25"] = "-9.50"
        else:
            filas_q1[pos]["flujo_vehiculos"] = "-150"
    # 2) 6 nulos en pm25 o no2
    for pos in (33, 127, 240, 390, 512, 620):
        if pos % 2 == 0:
            filas_q1[pos]["pm25"] = ""
        else:
            filas_q1[pos]["no2"] = ""
    # 3) 10 duplicados exactos
    for pos in (10, 75, 150, 210, 300, 380, 460, 540, 610, 700):
        filas_q1.append(dict(filas_q1[pos]))

    ruta_q1 = out_dir / "lecturas_sensores_q1.csv"
    with ruta_q1.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["fecha", "sensor_id", "pm25", "no2", "ruido_db", "flujo_vehiculos"],
            delimiter=",",
        )
        writer.writeheader()
        writer.writerows(filas_q1)

    # Fuente 1b: Q2 con esquema evolucionado (+ temperatura_c), 2025-04-01 a 2025-04-30 (30 días)
    filas_q2 = []
    cur = date(2025, 4, 1)
    fin_q2 = date(2025, 4, 30)
    while cur <= fin_q2:
        for sid in sensores_reg:
            filas_q2.append(generar_lectura(cur, sid, con_temp=True))
        cur += timedelta(days=1)

    ruta_q2 = out_dir / "lecturas_sensores_q2_nuevo_esquema.csv"
    with ruta_q2.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["fecha", "sensor_id", "pm25", "no2", "ruido_db", "flujo_vehiculos", "temperatura_c"],
            delimiter=",",
        )
        writer.writeheader()
        writer.writerows(filas_q2)

    print(
        f"[Examen 3] Generados {ruta_q1.name} ({len(filas_q1)} filas), "
        f"{ruta_q2.name} ({len(filas_q2)} filas), {ruta_cat.name} ({len(catalogo)} sensores) "
        f"y {ruta_zonas.name} ({len(zonas)} zonas)"
    )


def main() -> None:
    rng = random.Random(SEED)
    generar_examen1(rng)
    generar_examen2(rng)
    generar_examen3(rng)
    print("Todos los datasets se han generado correctamente con SEED =", SEED)


if __name__ == "__main__":
    main()
