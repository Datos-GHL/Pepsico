import os
import logging
import traceback
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, expr, trim, regexp_replace, row_number,
    year, month, dayofmonth
)
from pyspark.sql.functions import col, year, month, dayofmonth, to_timestamp
from pyspark.sql.functions import col, regexp_replace, length, when, lit
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window
from time import sleep
import re
from pyspark.sql.functions import udf
from pyspark.sql.functions import trim, regexp_replace
from difflib import SequenceMatcher

# == Configuración general ==
opensearch_host = "192.168.0.8"
opensearch_user = "admin"
opensearch_pass = "Ghl2060099***"
output_dir = "C:/datos/pbi_packaging_fcc"
os.makedirs(output_dir, exist_ok=True)
export_paths = {
    "envasadora": os.path.join(output_dir, "envasadora"),
    "receta": os.path.join(output_dir, "receta.parquet"),
    "falla": os.path.join(output_dir, "falla.parquet"),
    "linea": os.path.join(output_dir, "linea.parquet"),
    "pesadora": os.path.join(output_dir, "pesadora"),
    "tiempo": os.path.join(output_dir, "tiempo.parquet"),
    "maquina": os.path.join(output_dir, "maquina.parquet"),
    "turno": os.path.join(output_dir, "turno.parquet"),
    "merma": os.path.join(output_dir, "merma.parquet"),
    "merma_diaria": os.path.join(output_dir, "merma_diaria.parquet"),
    "tiempo_merma": os.path.join(output_dir, "tiempo_merma.parquet"),
    "tiempo_falla": os.path.join(output_dir, "tiempo_falla.parquet"),
    "falla_diaria": os.path.join(output_dir, "falla_diaria.parquet"),
    "receta_pesadora": os.path.join(output_dir, "receta_pesadora.parquet"),
}
logging.basicConfig(
    filename=os.path.join(output_dir, "errores_parquet.log"),
    level=logging.ERROR,
    format="%(asctime)s [%(levelname)s] %(message)s"
)


# == Funciones auxiliares ==
def limpiar_archivos_auxiliares(path):
    extensiones_no_deseadas = ['.crc']
    nombres_no_deseados = ['SUCCESS', '_committed', 'started']
    for root, dirs, files in os.walk(path):
        for f in files:
            full_path = os.path.join(root, f)
            try:
                if any(f.endswith(ext) for ext in extensiones_no_deseadas) or any(
                        nd in f for nd in nombres_no_deseados):
                    os.remove(full_path)
                    print(f"[Limpieza] Eliminado archivo auxiliar: {full_path}")
            except Exception as ex:
                print(f"[Error] No pudo eliminar {full_path}: {ex}")


# ------------------ FUNCIONES DE NORMALIZACIÓN ------------------

# ------------------ FUNCIONES DE NORMALIZACIÓN ------------------
def normalizar_texto(texto):
    if texto is None:
        return ""

    # eliminar control chars (incluye \u0000)
    texto = re.sub(r"[\x00-\x1F\x7F]", "", texto)

    texto = re.sub(r"[.,\-/+*\"'’]", " ", texto)
    texto = re.sub(r"\s+", " ", texto).strip()

    # Quitar caracteres no ASCII (evita símbolos corruptos)
    texto = texto.encode("ascii", "ignore").decode()

    # corregido: quitar caracteres raros
    texto = re.sub(r"[^A-Za-z0-9\s]", "", texto)
    return texto.strip()


def corregir_errores(texto):
    if not texto:
        return ""

    reemplazos = {
        "HZCITISOQ": "CHIZITOS",
        "HCZITISOQ": "CHIZITOS",
        "HCZITI OUQSE": "CHIZITOS QUESO",
        "EUOS": "QUESO",
        "SUQSE": "QUESO",
        "CHETOOS": "CHEETOS",
        "CHETOSS": "CHEETOS",
        "CHEETOSS": "CHEETOS",
        "HCEEOT": "CHEETOS",
        "CHIZITOSS": "CHIZITOS",
        "SOBILUQSE": "BOLIQUESO",
        "SOHNRAEOD": "HORNEADOS",
        "HORQUESO": "HORNEADOS",
        "OIP": "PIC"
    }
    for mal, bien in reemplazos.items():
        texto = texto.replace(mal, bien)
    return texto


def tokenizar_ordenado(texto):
    texto = normalizar_texto(corregir_errores(texto))
    return " ".join(sorted(texto.split()))


# Lista de SKUs válidos
sku_validos = [
    "CHEETOS BOLIQUESO X 35GR", "CHEETOS BOLIQUESO X 110GR", "CHEETOS HORNEADOS X 21GR",
    "CHEETOS HORNEADOS X 34GR", "CHEETOS HORNEADOS X 90GR", "CHEETOS HORNEADOS X 200GR",
    "CHEETOS HORNEADOS X 180GR", "CHEETOS QUESO PIC X 21GR", "CHEETOS QUESO PIC X 34GR",
    "CHEETOS QUESO PIC X 90GR", "CHEETOS QUESO PIC X 180GR", "CHIZITOS QUESO X 18GR",
    "CHIZITOS QUESO X 35GR", "CHIZITOS QUESO X 190GR", "CHIZITOS QUESO X 150GR",
    "CHEETOS GARRITAS X 32GR", "CHEETOS GARRITAS X 34GR", "CHEETOS GARRITAS X 90GR",
    "CUATES SAL X 43GR", "CUATES SAL X 100GR", "CUATES PIC X 42GR", "CUATES PIC X 100GR",
    "CUATES TWIST X 38GR", "TORTEES SAL X 71GR", "TORTEES SAL X 138GR",
    "TORTEES PIC X 71GR", "TORTEES PIC X 138GR"
]

sku_ordenados = {tokenizar_ordenado(s): s for s in sku_validos}


def encontrar_mejor_sku(texto):
    if not texto:
        return ""
    entrada = tokenizar_ordenado(texto)
    mejor_sku, mejor_score = "", 0.0
    for sku_ord, sku_original in sku_ordenados.items():
        score = SequenceMatcher(None, entrada, sku_ord).ratio()
        if score > mejor_score:
            mejor_score = score
            mejor_sku = sku_original
    return mejor_sku if mejor_score >= 0.50 else normalizar_texto(texto)


encontrar_mejor_sku_udf = udf(encontrar_mejor_sku, StringType())


# ------------------------------------------------------------
# 🔥 FUNCIÓN PRINCIPAL CORREGIDA
# ------------------------------------------------------------
def transformar_receta(df, columna_origen="recipe"):
    cols = df.columns
    # 1. Asegurar que la columna existe y renombrarla a 'receta'
    if columna_origen in cols:
        df = df.withColumnRenamed(columna_origen, "receta")
    elif "receta" not in cols:
        # Si no existe ninguna de las dos, crearla vacía para evitar errores de esquema
        df = df.withColumn("receta", lit("SIN_RECETA"))

    # 2. Limpieza de caracteres invisibles
    df = df.withColumn("receta", regexp_replace(col("receta"), "[\\x00-\\x1F\\x7F]", ""))

    # 3. Aplicar UDF de match de SKU
    df = df.withColumn("receta", encontrar_mejor_sku_udf(col("receta")))

    # 4. Finalizar con limpieza de vacíos
    df = df.withColumn("receta",
                       when(col("receta").isNull() | (length(col("receta")) == 0), lit("DESCONOCIDO"))
                       .otherwise(col("receta")))

    return df


def write_parquet(df, path, partition_by=None, mode="overwrite"):
    try:
        # CÓDIGO CORREGIDO: usar .count() es más estable para evitar el socket error
        if df.count() == 0:
            print(f"[WARN] DataFrame vacío, no se escribe Parquet en {path}")
            return

        if partition_by:  # tablas particionadas
            writer = df.write.mode(mode).option("compression", "snappy").partitionBy(*partition_by)
            writer.parquet(path)
            # Renombrar archivos dentro de cada carpeta de partición
            for root, dirs, files in os.walk(path):
                for f in files:
                    if f.startswith("part-") and f.endswith(".parquet"):
                        fecha = ""
                        for p in partition_by:
                            if f"{p}=" in root:
                                fecha += root.split(f"{p}=")[-1].split(os.sep)[0]
                        new_name = f"{os.path.basename(path)}.{fecha}.snappy.parquet"
                        old_file = os.path.join(root, f)
                        new_file = os.path.join(root, new_name)
                        os.rename(old_file, new_file)
        else:  # tablas no particionadas
            single_file_path = os.path.join(path, f"{os.path.basename(path)}.snappy.parquet")
            df.coalesce(1).write.mode(mode).option("compression", "snappy").parquet(path)
            # mover/renombrar el único archivo generado
            for f in os.listdir(path):
                if f.startswith("part-") and f.endswith(".parquet"):
                    os.rename(os.path.join(path, f), single_file_path)

        print(f"[OK] Escrito Parquet: {path} (particionado por: {partition_by})")
        limpiar_archivos_auxiliares(path)

    except Exception as e:
        logging.error(f"Error escribiendo parquet {path}: {e}\n{traceback.format_exc()}")
        print(f"[ERROR] escribiendo parquet {path}: {e}")


# Primero definimos las columnas de partición
partition_columns = {
    "envasadora": ["anio", "mes", "dia"],
    "pesadora": ["anio", "mes", "dia"],
    "merma_diaria": ["anio", "mes", "dia"],
    "tiempo_merma": ["anio", "mes", "dia"],
    "tiempo_falla": ["anio", "mes", "dia"],
    "tiempo": ["anio", "mes", "dia"],
    "falla_diaria": ["anio", "mes", "dia"],
    "receta": None,
    "falla": None,
    "linea": None,
    "maquina": None,
    "turno": None,
    "merma": None,
    "receta_pesadora": None,
}


def safe_export(name, df_func):
    try:
        df = df_func()
        count = df.count()
        print(f"[INFO] Tabla '{name}' tiene {count} filas")
        if count > 0:
            cols = df.columns
            if all(c in cols for c in ["anio", "mes", "dia"]):
                print(f"[INFO] Conteo por año, mes y día para '{name}':")
                df.groupBy("anio", "mes", "dia") \
                    .count().orderBy("anio", "mes", "dia") \
                    .show(50)

            partitions = partition_columns.get(name)  # puede ser None
            if partitions:  # si hay partición
                write_parquet(df, export_paths[name], partition_by=partitions)
            else:  # si no hay partición
                write_parquet(df, export_paths[name], partition_by=None)
        else:
            print(f"[WARN] Tabla '{name}' está vacía, no se exporta")
    except Exception as e:
        logging.error(f"Error exportando {name}: {e}\n{traceback.format_exc()}")
        print(f"[ERROR] Error exportando {name}: {e}")


spark = (
    SparkSession.builder
    .appName("ExportarOpenSearchToParquet")
    .config("spark.jars", "file:///C:/spark/jars/opensearch-spark-30_2.12-2.11.0.jar")
    .config("spark.sql.shuffle.partitions", "64")
    .config("spark.driver.memory", "8g")
    .config("spark.executor.memory", "8g")
    # 🔥 CONFIGURACIONES OBLIGATORIAS para OpenSearch
    .config("spark.opensearch.nodes", opensearch_host)
    .config("spark.opensearch.port", "9200")
    .config("spark.opensearch.net.ssl", "false")
    .config("spark.opensearch.net.http.auth.user", opensearch_user)
    .config("spark.opensearch.net.http.auth.pass", opensearch_pass)

    .config("spark.opensearch.version", "2.11.0")  # ← VERSIÓN EXPLÍCITA
    .config("spark.opensearch.index.read.missing.as.empty", "true")
    .config("spark.opensearch.scroll.size", "5000")
    .config("spark.opensearch.scroll.keepalive", "10m")
    .config("spark.opensearch.request.timeout", "120s")
    .config("spark.opensearch.socket.timeout", "120s")
    # Configuraciones Spark generales
    .config("spark.sql.parquet.compression.codec", "snappy")
    .config("spark.network.timeout", "3400s")
    .config("spark.task.maxFailures", "6")
    .getOrCreate()
)

def get_opensearch_reader(index_name):
    """🔥 Configuración FINAL que FUNCIONA"""
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", "192.168.0.8")
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", "admin")
        .option("opensearch.net.http.auth.pass", "Ghl2060099***")
        .option("opensearch.resource", index_name)
        .option("opensearch.nodes.wan.only", "true")      # ← CLAVE 1
        .option("opensearch.nodes.discovery", "false")    # ← CLAVE 2
        .option("opensearch.version", "2.11.0")           # ← CLAVE 3
        .option("opensearch.scroll.size", "5000")
        .option("opensearch.scroll.keepalive", "5m")
        .option("opensearch.net.ssl", "false")            # ← CLAVE 4
    )



def cargar_envasadora():
    df_base = (
        get_opensearch_reader("analytic_packaging")
        .option("opensearch.read.field.include",
            "create_at,theoretical,line,recipe,efficiency_ccw,hour,bpm,real_increment,"
            "efficiency_minute,length,real,minute,id_machine,width")
        .load()  # ← SIN .load() doble
        .filter("line LIKE '%FCC%' AND minute BETWEEN 50 AND 59")
        .withColumn("anio", year(col("create_at")))
        .withColumn("mes", month(col("create_at")))
        .withColumn("dia", dayofmonth(col("create_at")))
    )

    # 1. Calcular la MODA de real_increment por máquina y hora
    df_mode = (
        df_base.filter("real_increment > 0")
        .groupBy("id_machine", "hour", "real_increment")
        .agg(F.count("*").alias("count"))
        .withColumn(
            "rank",
            F.row_number().over(
                Window.partitionBy("id_machine", "hour")
                .orderBy(F.desc("count"), F.desc("real_increment"))
            )
        )
        .filter("rank = 1")
        .select("id_machine", "hour", F.col("real_increment").alias("mod_real_incr"))
    )

    # 2. Quedarse solo con los minutos 50–59
    df_filtered = df_base.filter("minute BETWEEN 50 AND 59")

    # 3. Último minuto disponible por hora
    df_max = (
        df_filtered.groupBy("anio", "mes", "dia", "hour", "id_machine")
        .agg(F.max("minute").alias("max_minute"))
    )

    # 4. Filtrar los registros del último minuto
    df_final = (
        df_filtered.join(
            df_max,
            (df_filtered.anio == df_max.anio)
            & (df_filtered.mes == df_max.mes)
            & (df_filtered.dia == df_max.dia)
            & (df_filtered.hour == df_max.hour)
            & (df_filtered.id_machine == df_max.id_machine)
            & (df_filtered.minute == df_max.max_minute),
            "inner"
        )
        .drop(df_max.anio).drop(df_max.mes).drop(df_max.dia)
        .drop(df_max.hour).drop(df_max.id_machine).drop("max_minute")
    )

    # 5. Unir la moda
    df_final = df_final.join(df_mode, on=["id_machine", "hour"], how="left")

    # 6. Transformar receta (normalización de SKUs)
    # Importante: llamar a transformar_receta pasándole explícitamente "recipe"
    df_final = transformar_receta(df_final, "recipe")

    # 7. 🔥 PASO FINAL: FORZADO DE ESQUEMA ESTRICTO 🔥
    # Esto garantiza que Power BI vea siempre los mismos tipos de datos
    df_final_estructurado = df_final.select(
        col("line").cast("string"),
        col("create_at"),
        col("receta").cast("string"),
        col("hour").cast("int"),
        col("minute").cast("int"),
        col("real").cast("double"),
        col("theoretical").cast("double"),
        col("id_machine").cast("string"),
        col("mod_real_incr").cast("double"),
        col("bpm").cast("double"),  # <--- Agregado
        col("efficiency_ccw").cast("double"),  # <--- Agregado
        col("efficiency_minute").cast("double"),  # <--- Agregado
        col("width").cast("double"),  # <--- Agregado
        col("length").cast("double"),  # <--- Agregado
        col("anio").cast("int"),
        col("mes").cast("int"),
        col("dia").cast("int")
    ).coalesce(1).persist()

    return df_final_estructurado


def cargar_receta():
    return (
        cargar_envasadora()
        .select("receta")
        .dropDuplicates(["receta"])
        .transform(transformar_receta)  # 👈 seguridad extra
    )


def cargar_falla():
    return (
        get_opensearch_reader("failures")
        .load()
                       # ← SIN nada más
        .filter("line LIKE '%FCC%'")
        .select("failure_name")
        .dropDuplicates(["failure_name"])
    )


def cargar_linea():
    return cargar_envasadora().select("line").dropDuplicates(["line"])


def cargar_maquina():
    return cargar_envasadora().select("id_machine").dropna().dropDuplicates(["id_machine"])


def cargar_turno():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .load("analytic_packaging")
        .filter("minute = 59 AND line LIKE '%FCC%'")
        .select("turn_name")
        .dropna(subset=["turn_name"])
        .withColumn("turn_name", trim(regexp_replace(col("turn_name"), r"[.,;:]+$", "")))
        .dropDuplicates(["turn_name"])
        .orderBy("turn_name")
        .withColumn("id_turno", row_number().over(Window.orderBy("turn_name")))
    )
    return df.select("id_turno", "turn_name")


def cargar_pesadora():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.http.timeout", "30m")
        .option("opensearch.scroll.size", "80000")
        .load("analytic_weighing")
        .filter("line LIKE '%FCC%' AND real_weight > 0 AND theoretical_weight > 0")
        .select("line", "create_at", "real_weight", "recipe", "hour", "minute", "theoretical_weight", "id_machine")
    )

    # Aplicamos transformación
    df = transformar_receta(df, "recipe")

    # 🔥 EL PASO CLAVE: Forzar tipos y nombres idénticos al incremental
    df_final = df.withColumn("anio", year(col("create_at"))) \
        .withColumn("mes", month(col("create_at"))) \
        .withColumn("dia", dayofmonth(col("create_at"))) \
        .select(
        col("line").cast("string"),
        col("create_at"),
        col("real_weight").cast("double"),
        col("receta").cast("string"),  # Siempre string
        col("hour").cast("int"),
        col("minute").cast("int"),
        col("theoretical_weight").cast("double"),
        col("id_machine").cast("string"),
        "anio", "mes", "dia"
    )
    return df_final


def cargar_tiempo():
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.http.timeout", "18m")  # espera hasta 5 minutos
        .option("opensearch.scroll.keepalive", "18m")
        .option("opensearch.read.field.include", "create_at,hour,minute,line")  # <<--- aquí
        .option("opensearch.scroll.size", "10000")
        .load("analytic_packaging")
        .filter("minute = 59 AND line LIKE '%FCC%'")
        .withColumn("anio", year(col("create_at")))
        .withColumn("mes", month(col("create_at")))
        .withColumn("dia", dayofmonth(col("create_at")))
    )


def cargar_merma():
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .load("losses")
        .filter("line LIKE '%FCC%'")
        .select("loss_name")
        .dropna(subset=["loss_name"])
        .dropDuplicates(["loss_name"])
    )


def cargar_merma_diaria():
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .load("losses")
        .filter("line LIKE '%FCC%'")
        .select("date", "machine_name", "total", "turn", "loss_name")
        .dropna(subset=["date", "machine_name", "total", "turn", "loss_name"])
        .withColumn("anio", year(col("date")))
        .withColumn("mes", month(col("date")))
        .withColumn("dia", dayofmonth(col("date")))
        .withColumn("machine_name", trim(regexp_replace(col("machine_name"), r"[.,;:]+$", "")))
        .withColumn("machine_name", regexp_replace(col("machine_name"), "Maquina", "Máquina"))
        .withColumn("loss_name", trim(regexp_replace(col("loss_name"), r"[.,;:]+$", "")))
        .dropDuplicates()
    )


def cargar_tiempo_merma():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .load("losses")
        .filter("line LIKE '%FCC%'")
        .select(col("turn").alias("turno"), col("date").alias("fecha"))
        .dropna(subset=["turno", "fecha"])
        .withColumn("fecha_eficiencia", when(col("turno") == 1, col("fecha")).otherwise(expr("date_sub(fecha, 1)")))
        .withColumn("anio", year(col("fecha_eficiencia")))
        .withColumn("mes", month(col("fecha_eficiencia")))
        .withColumn("dia", dayofmonth(col("fecha_eficiencia")))
        .select("fecha_eficiencia", "anio", "mes", "dia")
        .dropDuplicates()
        .orderBy("fecha_eficiencia")
    )
    return df


def cargar_tiempo_falla():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .load("failures")
        .filter("line LIKE '%FCC%'")
        .select(col("turn_date").alias("fecha"), col("hour").alias("hora"))
        .dropna(subset=["fecha", "hora"])
        .withColumn("fecha_eficiencia", col("fecha"))
        .withColumn("anio", year(col("fecha_eficiencia")))
        .withColumn("mes", month(col("fecha_eficiencia")))
        .withColumn("dia", dayofmonth(col("fecha_eficiencia")))
        .select("fecha_eficiencia", "anio", "mes", "dia")
        .dropDuplicates()
        .orderBy("fecha_eficiencia")
    )
    return df


def cargar_falla_diaria():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .option("opensearch.http.timeout", "10m")  # espera hasta 5 minutos
        .option("opensearch.scroll.keepalive", "10m")
        .option("opensearch.read.metadata", "false")
        .option("opensearch.mapping.date.rich", "false")
        .load("failures")
        .filter("line LIKE '%FCC%'")
        .select(
            col("create_at").alias("create_at_ts"),
            col("failure_name"),
            col("machine_name"),
            col("start_time").cast(StringType()).alias("hora_inicio"),
            col("duration_formatted"),
            col("end_time").alias("end_time_str")
        )
    )

    # Crear columnas de partición basadas en create_at
    df = df.withColumn("anio", year(col("create_at_ts"))) \
        .withColumn("mes", month(col("create_at_ts"))) \
        .withColumn("dia", dayofmonth(col("create_at_ts")))

    return df


def cargar_receta_pesadora():
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.http.timeout", "20m")  # espera hasta 5 minutos
        .option("opensearch.scroll.keepalive", "20m")
        .option("opensearch.scroll.size", "10000")
        .load("analytic_weighing")
        .filter("line LIKE '%FCC%'")
        .select("recipe")
        .dropna(subset=["recipe"])
        .dropDuplicates(["recipe"])
        .transform(transformar_receta)  # 👈 normaliza aquí
    )


# == Exportaciones ==
safe_export("envasadora", cargar_envasadora)
safe_export("receta", cargar_receta)
safe_export("falla", cargar_falla)
safe_export("linea", cargar_linea)
safe_export("pesadora", cargar_pesadora)
safe_export("tiempo", cargar_tiempo)
safe_export("maquina", cargar_maquina)
safe_export("turno", cargar_turno)
safe_export("merma", cargar_merma)
safe_export("merma_diaria", cargar_merma_diaria)
safe_export("tiempo_merma", cargar_tiempo_merma)
safe_export("tiempo_falla", cargar_tiempo_falla)
safe_export("falla_diaria", cargar_falla_diaria)
safe_export("receta_pesadora", cargar_receta_pesadora)
sleep(3)
spark.stop()
print("Proceso terminado. Revisa:", output_dir)