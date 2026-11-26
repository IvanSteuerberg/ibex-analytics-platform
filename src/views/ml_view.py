"""Vista de la Práctica 3: formateo y presentación por consola de resultados ML y MLflow."""
import math
import statistics


class MLView:
    """Vista de la Práctica 3: resultados de clustering, correlaciones y MLflow por consola."""

    @staticmethod
    def mostrar_resultados_k(resultados: dict, mejor_k: int):
        """Muestra la puntuación Silhouette para cada k probado y el k óptimo en Ej1.

        Parámetros:
            resultados (dict): mapa ``{k: silhouette}``.
            mejor_k (int): valor de ``k`` con mayor Silhouette.
        """
        # Recorremos cada valor de k e imprimimos su métrica Silhouette con 4 decimales
        for k, sil in resultados.items():
            print(f"k={k}  silhouette={sil:.4f}")
        print(f"Número de agrupaciones correcto (mayor silhouette): {mejor_k}")

    @staticmethod
    def mostrar_k_hyperopt(k: int):
        """Muestra el número de clusters seleccionado por Hyperopt en Ej2.

        Parámetros:
            k (int | float): mejor ``k`` devuelto por ``space_eval``.
        """
        # Convertimos k a entero por si viene como float de hp.quniform
        print(f"Número de agrupaciones seleccionado por Hyperopt: {int(k)}")

    @staticmethod
    def mostrar_explicacion_seeds():
        """Imprime la explicación de qué fuente de azar fija cada semilla en Ej2."""
        print("seed_modelo (KMeans seed): fija la inicialización de los centroides; mismo dato + misma seed = mismo modelo.")
        print("seed_hyperopt (rstate): fija qué valores de k propone TPE en cada intento; mismo espacio + misma seed = misma búsqueda.")

    @staticmethod
    def mostrar_runs(runs, metrica: str):
        """Imprime cada run de MLflow ordenada con sus parámetros y el valor de la métrica.

        Parámetros:
            runs (pandas.DataFrame | None): DataFrame devuelto por ``ExperimentTrackerModel.runs_ordenadas``.
            metrica (str): nombre de la métrica principal a imprimir, p. ej. ``"davies_bouldin"``.
        """
        # Si el experimento no existe o no tiene ejecuciones, avisamos sin fallar
        if runs is None or runs.empty:
            print("Sin runs")
            return
        # Detectamos todas las columnas de parámetros registradas en MLflow (prefijo "params.")
        cols_params = sorted(c for c in runs.columns if c.startswith("params."))
        # Iteramos fila a fila respetando el orden ya calculado por el tracker
        for _, r in runs.iterrows():
            params_txt = " | ".join(f"{c.removeprefix('params.')}={r[c]}" for c in cols_params)
            val_metrica = r.get(f"metrics.{metrica}")
            metrica_txt = f"{val_metrica:.4f}" if val_metrica is not None else "n/a"
            print(f"Run ID: {r['run_id']} | {params_txt} | {metrica}={metrica_txt}")

    @staticmethod
    def mostrar_reproducibilidad(
        k: int,
        asignaciones_iguales: bool,
        metrica_orig: float,
        metrica_reent: float,
        metrica_nombre: str,
        version: int,
    ):
        """Muestra la comprobación de determinismo entre el modelo original y el reentrenado (Ej4).

        Parámetros:
            k (int): número de clusters recuperado de la mejor run.
            asignaciones_iguales (bool): indica si todos los días reciben el mismo cluster.
            metrica_orig (float): métrica del entrenamiento sobre los datos actuales.
            metrica_reent (float): métrica del reentrenamiento desde el Feature Store.
            metrica_nombre (str): nombre de la métrica comparada.
            version (int): versión leída del Feature Store.
        """
        # Comparamos con tolerancia numérica para evitar falsos negativos de coma flotante
        misma_metrica = abs(metrica_orig - metrica_reent) < 1e-9
        print(f"Reentrenamiento con k={k} (mejor run de MLflow) sobre feature store v{version}:")
        print(
            f"Asignaciones idénticas: {asignaciones_iguales} | "
            f"Misma métrica ({metrica_nombre}: {metrica_orig:.4f} vs {metrica_reent:.4f}): {misma_metrica}"
        )

    @staticmethod
    def mostrar_justificacion_reproducibilidad():
        """Imprime la justificación de por qué el Feature Store + seed fija garantizan reproducibilidad."""
        print(
            "Guardar las features con su versión congela exactamente los datos de entrada; con la seed fija "
            "el entrenamiento es determinista y el modelo se puede recrear y auditar en el futuro, "
            "aunque cambie el código que calcula las features o la gold."
        )

    @staticmethod
    def mostrar_experimentos(experimentos: list, mejores: dict, metrica: str):
        """Muestra los experimentos disponibles en MLflow y la mejor run de cada uno (Ej5).

        Parámetros:
            experimentos (list[str]): nombres de experimentos filtrados.
            mejores (dict): mapa ``{nombre_experimento: Series_mejor_run}``.
            metrica (str): nombre de la métrica de comparación.
        """
        print(f"Experimentos disponibles: {experimentos}")
        for nombre in experimentos:
            r = mejores[nombre]
            if r is None:
                print(f"{nombre}: sin runs")
            else:
                print(f"{nombre}: mejor run {r['run_id']} | k={r['params.k']} | {metrica}={r[f'metrics.{metrica}']:.4f}")

    @staticmethod
    def mostrar_justificacion_experimentos():
        """Imprime la reflexión sobre por qué separar experimentos por algoritmo y dato."""
        print(
            "Un experimento por algoritmo y dato permite comparar el mismo algoritmo (KMeans) sobre datos "
            "distintos con las mismas métricas y ver, para cada empresa, qué k y qué configuración funciona mejor."
        )

    # --- Clase 2 (Ej6 - Ej9) ---

    @staticmethod
    def mostrar_matriz_correlacion(matriz, columnas: list, n_filas: int):
        """Imprime de forma tabular y legible la matriz de correlación de Pearson (Ej6).

        Parámetros:
            matriz (np.ndarray): matriz cuadrada de correlaciones en ``[-1, 1]``.
            columnas (list[str]): nombres de las variables en el orden de filas y columnas.
            n_filas (int): número de filas válidas (sin nulos) usadas para calcularla.
        """
        print(f"Filas válidas usadas (descartando nulos en Sentimiento/variables): {n_filas}")
        # Ancho fijo de 12 caracteres por columna para alinear "Sentimiento" (11 chars) sin solapes
        ancho = 12
        cabecera = "".ljust(ancho) + "".join(col.rjust(ancho) for col in columnas)
        print(cabecera)
        # Imprimimos cada fila con su etiqueta seguida de sus coeficientes redondeados a 3 decimales
        for i, nombre_fila in enumerate(columnas):
            valores = "".join(f"{matriz[i, j]:{ancho}.3f}" for j in range(len(columnas)))
            print(f"{nombre_fila.ljust(ancho)}{valores}")

    @staticmethod
    def mostrar_comentario_correlacion(matriz, columnas: list):
        """Analiza e imprime conclusiones sobre redundancias, baja correlación y selección de features (Ej6).

        Parámetros:
            matriz (np.ndarray): matriz de correlación de Pearson calculada.
            columnas (list[str]): nombres de las columnas correspondientes.
        """
        # Identificamos pares distintos con correlación muy alta (|r| >= 0.90) para detectar redundancias
        pares_redundantes = []
        for i in range(len(columnas)):
            for j in range(i + 1, len(columnas)):
                r = float(matriz[i, j])
                if abs(r) >= 0.90:
                    pares_redundantes.append(f"{columnas[i]}-{columnas[j]} ({r:.3f})")

        # Para cada variable calculamos su máxima |r| con cualquier otra distinta de sí misma
        debilmente_correladas = []
        for i, col in enumerate(columnas):
            max_abs_r = max(abs(float(matriz[i, j])) for j in range(len(columnas)) if j != i)
            if max_abs_r < 0.25:
                debilmente_correladas.append(f"{col} (max |r|={max_abs_r:.3f})")

        print("Comentario Ej6:")
        print(f"- Variables redundantes (|r| >= 0.90): {', '.join(pares_redundantes) if pares_redundantes else 'ninguna'}.")
        print(
            "- Open, High, Low y Close miden casi exactamente lo mismo (el nivel absoluto de precio de cada acción), "
            "y RangeLow y RangeOpen son prácticamente equivalentes (ambas normalizan la amplitud High-Low)."
        )
        print(
            f"- Variables que apenas correlacionan linealmente con el resto: "
            f"{', '.join(debilmente_correladas) if debilmente_correladas else 'ninguna por debajo de 0.25'}."
        )
        print(
            "- Selección para clustering: descartaría Open/High/Low/Close (para no agrupar por precio absoluto), "
            "elegiría solo una medida de amplitud (RangeOpen), junto con Return (dirección intradía) y Volume "
            "normalizado respecto a la media de cada empresa (para comparar actividad sin sesgo de tamaño)."
        )

    @staticmethod
    def mostrar_correlacion_diaria(r: float, n_usadas: int, n_total: int):
        """Muestra la correlación diaria entre Sentimiento y Return y su interpretación (Ej7).

        Parámetros:
            r (float): coeficiente de Pearson obtenido a nivel empresa-día.
            n_usadas (int): filas válidas usadas tras descartar nulos.
            n_total (int): filas totales en la tabla gold.
        """
        descartadas = n_total - n_usadas
        print(f"Filas usadas: {n_usadas} de {n_total} (se descartan {descartadas} filas con Sentimiento nulo)")
        print(f"Correlación de Pearson diaria (Sentimiento vs Return): {r:.4f}")
        # Interpretamos la fuerza lineal según la magnitud real observada
        fuerza = "prácticamente nula" if abs(r) < 0.05 else ("débil" if abs(r) < 0.25 else "moderada o apreciable")
        print(
            f"Comentario Ej7: la correlación lineal diaria es {fuerza} (r={r:.4f}). "
            "A nivel empresa-día sin agrupar, el sentimiento del sector no explica de forma lineal directa "
            "el retorno intradía de cada acción concreta debido al ruido diario propio de cada empresa."
        )

    @staticmethod
    def mostrar_correlacion_mensual(stats: dict, r_diario: float):
        """Muestra las correlaciones mensuales por sector (mismo mes y mes siguiente) y las compara (Ej8).

        Parámetros:
            stats (dict): diccionario devuelto por ``MarketFeaturesModel.correlacion_mensual_sector``.
            r_diario (float): correlación diaria obtenida en Ej7 para comparar escalas.
        """
        r_mismo = stats["r_mismo_mes"]
        r_sig = stats["r_mes_siguiente"]
        print(
            f"Correlación mensual mismo mes (SentMedioMes vs RetMedioMes, n={stats['n_mismo_mes']}): "
            f"{r_mismo:.4f} (frente a diaria Ej7: {r_diario:.4f})"
        )
        print(
            f"Correlación predictiva mes siguiente (SentMedioMes_t vs RetMedioMes_t+1, n={stats['n_mes_siguiente']}): "
            f"{r_sig:.4f}"
        )
        # Comparamos la fuerza de agregación mensual frente a la diaria y coincidencia vs predicción
        cambio_escala = (
            "aumenta en magnitud respecto a la diaria"
            if abs(r_mismo) > abs(r_diario)
            else "sigue siendo muy baja incluso tras agregar"
        )
        relacion_temporal = (
            "coincide más con el retorno del mismo mes que con el del mes siguiente"
            if abs(r_mismo) >= abs(r_sig)
            else "muestra mayor asociación con el retorno del mes siguiente que con el del mismo mes"
        )
        print(
            f"Comentario Ej8: al agregar por Sector y mes la correlación ({r_mismo:.4f}) {cambio_escala} "
            f"(diaria={r_diario:.4f}) porque se promedia el ruido diario de las empresas. "
            f"Comparando mismo mes (|r|={abs(r_mismo):.4f}) frente a mes siguiente (|r|={abs(r_sig):.4f}), "
            f"el sentimiento {relacion_temporal}."
        )

    @staticmethod
    def mostrar_objetivo_ej9(columnas: list, n_filas: int):
        """Imprime la justificación de features, objetivo y utilidad práctica de Ej9.

        Parámetros:
            columnas (list[str]): features no redundantes seleccionadas para el clustering.
            n_filas (int): número total de filas empresa-día usadas (toda la capa gold válida).
        """
        print(f"Dataset mercado completo: {n_filas} filas empresa-día | Features: {columnas}")
        print(
            "Selección de features: Return=(Close-Open)/Open, RangeOpen=(High-Low)/Open y "
            "LogVolumeRel=log1p(Volume/media_empresa). Se excluyen Open/High/Low/Close (miden nivel de precio "
            "y son redundantes), se elige una sola amplitud (RangeOpen) y se normaliza Volume por la media "
            "de cada empresa con log1p para evitar sesgos de tamaño y outliers."
        )
        print(
            "Objetivo A (días tranquilos frente a días volátiles): utilidad práctica en gestión de riesgo, "
            "detección de regímenes de alta volatilidad/actividad anómala y ajuste de tamaño de posición o stop-loss."
        )

    @staticmethod
    def mostrar_resultados_mercado(
        algoritmo: str,
        evaluaciones: dict,
        mejor_k: int,
        resumen: list,
        pesos: list,
    ):
        """Muestra métricas por k, mejor k por Davies-Bouldin, tamaños, medias y pesos GMM (Ej9).

        Parámetros:
            algoritmo (str): ``"kmeans"`` o ``"gmm"``.
            evaluaciones (dict): mapa ``{k: (modelo, silhouette, davies_bouldin)}``.
            mejor_k (int): valor de ``k`` con menor Davies-Bouldin.
            resumen (list[dict]): tamaño y media de cada feature por cluster para ``mejor_k``.
            pesos (list[float]): pesos de mezcla de ``GaussianMixtureModel`` (vacío si es KMeans).
        """
        print(f"--- Algoritmo: {algoritmo.upper()} ---")
        # Mostramos todas las k evaluadas con ambas métricas para trazabilidad
        for k, (_, sil, db) in sorted(evaluaciones.items()):
            sil_txt = f"{sil:.4f}" if not math.isnan(sil) else "n/a"
            print(f"k={k} | davies_bouldin={db:.4f} | silhouette={sil_txt}")
        print(f"Mejor k por Davies-Bouldin ({algoritmo}): {mejor_k} (db={evaluaciones[mejor_k][2]:.4f})")

        # Si es GMM, imprimimos los pesos a priori de cada componente gaussiana
        if pesos:
            pesos_txt = ", ".join(f"cluster {idx}={w:.4f}" for idx, w in enumerate(pesos))
            print(f"Pesos GMM (model.weights): {pesos_txt}")

        # Imprimimos tamaño y media de cada feature por cluster para poder interpretarlos
        for fila in resumen:
            cid = fila["prediction"]
            cnt = fila["count"]
            medias = ", ".join(
                f"{col}={fila[col]:.4f}"
                for col in fila
                if col not in ("prediction", "count")
            )
            print(f"Cluster {cid} (n={cnt}): {medias}")

    @staticmethod
    def _etiquetar_nivel(valor: float, mediana: float) -> str:
        """Clasifica el valor medio de una feature respecto a la mediana de los clusters."""
        # Usamos tolerancia mínima para evitar diferencias espurias en comparaciones flotantes
        if abs(valor - mediana) <= 1e-12:
            return "medio"
        return "alto" if valor > mediana else "bajo"

    @staticmethod
    def _describir_clusters(resumen: list) -> list:
        """Genera una etiqueta descriptiva para cada cluster a partir de sus medias reales.

        Parámetros:
            resumen (list[dict]): lista de resúmenes de clusters con ``prediction``, ``count``,
                ``Return``, ``RangeOpen`` y ``LogVolumeRel``.

        Devuelve:
            list[str]: líneas descriptivas formateadas, una por cluster.
        """
        # Calculamos las medianas entre clusters para calificar rango y volumen como alto/medio/bajo
        mediana_range = statistics.median(c["RangeOpen"] for c in resumen)
        mediana_vol = statistics.median(c["LogVolumeRel"] for c in resumen)
        # Marcamos los extremos de volatilidad intradía (menor y mayor RangeOpen medio)
        id_tranquilo = min(resumen, key=lambda c: c["RangeOpen"])["prediction"]
        id_volatil = max(resumen, key=lambda c: c["RangeOpen"])["prediction"]

        descripciones = []
        for c in resumen:
            cid = c["prediction"]
            # Dirección intradía según Return medio (umbral +/-0.003 distingue plano de alcista/bajista)
            ret = c["Return"]
            if ret > 0.003:
                dir_txt = "alcista"
            elif ret < -0.003:
                dir_txt = "bajista"
            else:
                dir_txt = "neutro"
            rango_txt = MLView._etiquetar_nivel(c["RangeOpen"], mediana_range)
            vol_txt = MLView._etiquetar_nivel(c["LogVolumeRel"], mediana_vol)
            extremo = ""
            if cid == id_tranquilo:
                extremo = " [más tranquilo]"
            elif cid == id_volatil:
                extremo = " [más volátil]"
            descripciones.append(
                f"  Cluster {cid} (n={c['count']}){extremo}: {dir_txt}, rango {rango_txt} "
                f"(RangeOpen={c['RangeOpen']:.4f}), volumen {vol_txt} "
                f"(LogVolumeRel={c['LogVolumeRel']:.4f}, Return={ret:.4f})"
            )
        return descripciones

    @staticmethod
    def mostrar_interpretacion_ej9(
        mejor_k_km: int,
        resumen_km: list,
        mejor_k_gmm: int,
        resumen_gmm: list,
        comparativa: dict,
    ):
        """Interpreta todos los clusters de KMeans y GMM y evalúa su acuerdo con ARI (Ej9).

        Parámetros:
            mejor_k_km (int): mejor ``k`` para KMeans según Davies-Bouldin.
            resumen_km (list[dict]): medias y tamaños por cluster de KMeans.
            mejor_k_gmm (int): mejor ``k`` para GaussianMixture según Davies-Bouldin.
            resumen_gmm (list[dict]): medias y tamaños por cluster de GMM.
            comparativa (dict): diccionario con ``ari`` y ``coincidencia_volatil_pct``.
        """
        ari = comparativa["ari"]
        acuerdo_volatil = comparativa["coincidencia_volatil_pct"]
        acuerdo_k = "mismo k óptimo" if mejor_k_km == mejor_k_gmm else f"distinto k óptimo ({mejor_k_km} vs {mejor_k_gmm})"

        # Calculamos el rango real de tamaños observados en cada modelo para comentarlo sin suposiciones
        min_km = min(c["count"] for c in resumen_km)
        max_km = max(c["count"] for c in resumen_km)
        min_gmm = min(c["count"] for c in resumen_gmm)
        max_gmm = max(c["count"] for c in resumen_gmm)

        # Interpretación estándar de la magnitud del Adjusted Rand Index (simétrico y corregido por azar)
        nivel_ari = "alto" if ari >= 0.65 else ("moderado" if ari >= 0.35 else "bajo")

        print("Comentario final Ej9:")
        print(f"- Descripción de clusters KMeans (k={mejor_k_km}):")
        for linea in MLView._describir_clusters(resumen_km):
            print(linea)
        print(f"- Descripción de clusters GMM (k={mejor_k_gmm}):")
        for linea in MLView._describir_clusters(resumen_gmm):
            print(linea)
        print(
            f"- Comparativa KMeans vs GMM: eligen {acuerdo_k}; Adjusted Rand Index (ARI)={ari:.4f} "
            f"(acuerdo {nivel_ari}; 1=particiones idénticas, ~0=como al azar) y coinciden en el "
            f"{acuerdo_volatil:.2f}% de las filas al clasificar un día como volátil frente a no volátil."
        )
        print(
            f"- Diferencia estructural observada: KMeans asigna cada punto al centroide más cercano por "
            f"distancia euclídea (tamaños entre {min_km} y {max_km} filas), mientras que GaussianMixture estima "
            f"probabilidades de pertenencia con covarianza propia por componente y pesos de mezcla "
            f"(tamaños entre {min_gmm} y {max_gmm} filas)."
        )
