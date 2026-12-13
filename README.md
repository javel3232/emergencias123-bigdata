# Emergencias 123 – Pipeline de Big Data con PySpark

Proyecto final · Herramientas de Big Data · Maestría en Ingeniería de Software, Universidad de La Sabana · Jagler David Velásquez

Pipeline de extremo a extremo (ingesta → procesamiento optimizado en PySpark → dashboard) sobre las llamadas de urgencias de la Línea 123 de Bogotá. Procesa 23 meses (nov 2024 – sep 2026, el máximo disponible en el portal): 234.357 registros válidos, 0 errores de memoria.

## Arquitectura

```
Portal datos abiertos (API CKAN)
        │  descarga paralela + validación
        ▼
   RAW (CSV sin modificar, MD5)  →  PROCESSED (Parquet por año/mes)  →  CURATED (Delta Lake)  →  Dashboard (Plotly + ipywidgets)
                                      limpieza · tipos · broadcast joins    cubo · resumen · perfil hora/día
```

## Estructura del repositorio

```
├── README.md
├── requirements.txt
├── notebooks/Proyecto_Final_Emergencias123.ipynb
├── docs/Informe_Final_Proyecto_Emergencias123.docx
├── resultados/        (metricas_finales.json, reporte_final_metricas.xlsx, pipeline.log, dashboard_snapshot.html)
└── img/databricks_ok.png
```

## Despliegue

### Opción A – Google Colab (con Google Drive)
1. Sube el notebook a Colab y ejecuta **Entorno de ejecución → Ejecutar todo** (≈10 min).
2. Acepta el montaje de Drive. Se crea `MyDrive/BigData_Emergencias_123/` con `descargas_portal/` (caché de los CSV) y `proyecto_final/` (resultados).
3. Si el portal no responde, descarga los CSV mensuales a mano y súbelos a `descargas_portal/` como `AAAA-MM.csv`.
4. Para una prueba rápida, ejecuta con la variable de entorno `PF_MODO_RAPIDO=1`.

### Opción B – Databricks Free Edition (serverless)
1. Crea un Volume `emergencias123` en `workspace.default`.
2. Sube `emergencias_24_meses.csv` (generado en Colab en `proyecto_final/resultados`).
3. Importa el notebook (Workspace → Import), conéctalo a **Serverless** y ejecuta **Run all**.
4. El notebook detecta el entorno, lee el CSV del Volume y omite `cache()` y `sparkContext`.

### Instalación de librerías y ejecución local
```bash
git clone https://github.com/javel3232/emergencias123-bigdata.git
cd emergencias123-bigdata
pip install -r requirements.txt      # pyspark, delta-spark, pandas, polars, plotly, ipywidgets, etc.
jupyter notebook notebooks/Proyecto_Final_Emergencias123.ipynb
```
Requiere Java 17 o superior para Spark. En Colab y Databricks no hace falta instalar nada a mano: el notebook instala lo que le falte.

## Justificación técnica de las optimizaciones (medidas, 2,34 M filas)

**Por qué broadcast:** cada llamada se cruza con dos tablas de referencia diminutas (20 localidades y 47 tipos de incidente). Con un join normal Spark reparte (shuffle) la tabla grande por la red; con `broadcast` copia la tabla pequeña a cada ejecutor y el join se resuelve localmente, sin mover la tabla grande. El plan de ejecución lo confirma (`BroadcastHashJoin` frente a `SortMergeJoin`).

**Cómo se particionó:** los datos procesados se guardan en Parquet particionado por `anio` y `mes`, porque las consultas del dashboard filtran por periodo y así Spark lee solo las carpetas necesarias. Se descartó particionar también por localidad (459 archivos de 16 KB, 2,5× más lento). En memoria se usan 6 particiones de shuffle (3× los núcleos) en lugar de las 200 por defecto.


| Técnica | Antes | Después | Decisión |
|---|---|---|---|
| Broadcast join (tablas de 20 y 47 filas) | 1,70 s | 0,59 s | Adoptada: evita el shuffle de la tabla grande |
| Proyección de columnas | 1,37 s (17 col.) | 0,55 s (9 col.) | Adoptada: Parquet es columnar |
| Particiones de shuffle | 1,58 s (200) | 0,71 s (6 = 3× núcleos) | Adoptada: las 200 por defecto son excesivas |
| Caché | 2,39 s | 6,09 s | Descartada para este volumen (materializar cuesta más); se omite en Databricks serverless |
| Partición Parquet | – | año/mes: 23 archivos de ≈194 KB | Adoptada: año/mes/localidad genera 459 archivos de 16 KB y es 2,5× más lenta |

## Benchmark y escalabilidad

| Filas | Pandas | Polars | PySpark |
|---|---|---|---|
| 234.357 (real) | 0,29 s | 0,12 s | 1,88 s |
| 2.343.570 (×10) | 1,91 s | 0,92 s | 6,95 s |
| 4.687.140 (×20) | 4,26 s | 0,92 s | 12,47 s |

Con el volumen actual, Polars/Pandas son más rápidos; Spark mantiene la memoria prácticamente plana (+0,2 puntos a 4,7 M de filas frente a +7,3 de Pandas) y es la opción que escala cuando el volumen supere la memoria de una máquina. Detalle y proyecciones a 1, 2, 5 y 10 años en el informe.

## Calidad de datos

11 validaciones en OK (esquema, rango de fechas, meses con datos, localidades, nulos, conteos). Problemas del portal detectados y resueltos: archivo de octubre 2024 duplicado de noviembre, fechas mal formadas en jul–ago 2025 y codificaciones mixtas.

## Evidencia: validación en Databricks

Ejecución en Databricks Free Edition (serverless): **14 etapas OK, 0 fallidas, 0 errores**. La descarga y la copia a Raw no aplican allí porque parte del CSV consolidado. Resultados publicados en `/Volumes/workspace/default/emergencias123/proyecto_final`.

![Captura de la ejecución exitosa en Databricks](img/databricks_ok.png)

Si la imagen no se visualiza, la captura también está disponible en [este enlace de Drive](https://drive.google.com/file/d/1Bxwo4-uSJki-EeouUUuuP1oNh4oqD78Z/view?usp=drive_link).

## Reproducir los resultados
`resultados/metricas_finales.json` y `reporte_final_metricas.xlsx` contienen todas las cifras de este README.
