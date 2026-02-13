import os
import logging
import traceback
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, max as spark_max
from pyspark.sql.functions import when, expr
from pyspark.sql.functions import col, year, month, dayofmonth, max as spark_max,length, when, expr
from pyspark.sql import functions as F
from pyspark.sql.functions import to_date
from pyspark.sql.types import StringType, DoubleType, IntegerType
from pyspark.sql.window import Window
import glob
import shutil
from pyspark.sql.functions import udf
from pyspark.sql.functions import trim, regexp_replace
from difflib import SequenceMatcher
import re

# == Configuración ==
opensearch_host = "192.168.0.8"
opensearch_user = "admin"
opensearch_pass = "Ghl2060099***"
# Carpeta base de salida
base_dir = "C:/datos/pbi_packaging_PC26"
# Logging
logging.basicConfig(
    filename=os.path.join(base_dir, "errores_incremental.log"),
    level=logging.ERROR,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
# Spark
# Spark con tus configuraciones de red originales para estabilidad
spark = (
    SparkSession.builder
    .appName("ExportarIncrementalCompleto")
    .config("spark.jars", "file:///C:/spark/jars/opensearch-spark-30_2.12-1.2.0.jar")
    .config("spark.sql.shuffle.partitions", "32")
    .config("spark.driver.memory", "4g")
    .config("spark.executor.memory", "4g")
    .config("spark.network.timeout", "3400s")
    .config("spark.executor.heartbeatInterval", "300s")
    .config("spark.sql.parquet.compression.codec", "snappy")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

# 🔑 Configuración para no borrar histórico
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

# == Funciones auxiliares ==
def limpiar_archivos_auxiliares(path):
    extensiones_no_deseadas = ['.crc']
    nombres_no_deseados = ['SUCCESS', '_committed', 'started']
    for root, dirs, files in os.walk(path):
        for f in files:
            full_path = os.path.join(root, f)
            try:
                if any(f.endswith(ext) for ext in extensiones_no_deseadas) or any(nd in f for nd in nombres_no_deseados):
                    os.remove(full_path)
                    print(f"[Limpieza] Eliminado archivo auxiliar: {full_path}")
            except Exception as ex:
                print(f"[Error] No pudo eliminar {full_path}: {ex}")

# ------------------ FUNCIONES DE NORMALIZACIÓN ------------------
def normalizar_texto(texto):
    if texto is None: return ""
    texto = re.sub(r"[\x00-\x1F\x7F]", "", texto)
    texto = re.sub(r"[.,\-/+*\"'’]", " ", texto)
    texto = re.sub(r"\s+", " ", texto).strip()
    texto = texto.encode("ascii", "ignore").decode()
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
        "CHICHARRON 24GR": "CHICHARRON SAL 24GR",
        "FREE PAPAS LIZA 25GR": "FREE PAPAS LISA SAL 25GR",
        "EXPORTACION BO 85GR": "LAYS CLASICAS 85GR",
        "EXPORTACION PICANTE 17 G": "LAYS CLASICAS 17GR",
        "LAYS AL HILO 40 GR": "LAYS AL HILO SAL 40GR",
        "LAYS AL HILO 40GR": "LAYS AL HILO SAL 40GR",
        "LAYS AL HILO 44 GR": "LAYS AL HILO SAL 44GR",
        "LAYS AL HILO 44GR": "LAYS AL HILO SAL 44GR",
        "LAYS CLASICA 115 GR": "LAYS CLASICAS 115GR",
        "LAYS CLASICA 150 GR": "LAYS CLASICAS 150GR",
        "LAYS CLASICA 17 GR": "LAYS CLASICAS 17GR",
        "LAYS CLASICA 39 GR": "LAYS CLASICAS 39GR",
        "LAYS CLASICA 45 GR": "LAYS CLASICAS 45GR",
        "LAYS CLASICA 70 GR": "LAYS CLASICAS 70GR",
        "LAYS CLASICA 85 GR": "LAYS CLASICAS 85GR",
        "LAYS HILO 155 GR": "LAYS AL HILO SAL 155GR",
        "LAYS ONDA PIC 34": "LAYS ONDAS PIC 34GR",
        "LAYS ONDAS PIC 34 G": "LAYS ONDAS PIC 34GR",
        "NATUSHIPS CAMOTE 135 GR": "NATUCHIPS CAMOTE 135GR",
        "ONDA JALAP BBQ 37GR": "LAYS ONDAS JALAPENOS 37GR",
        "ONDA JALAPENO 37 GR": "LAYS ONDAS JALAPENOS 37GR",
        "ONDA JALAPENO 130 GR": "LAYS ONDAS JALAPEÑOS 130GR",
        "ONDA SWEET BBQ 130 GR": "LAYS ONDAS SWEET BBQ 130GR",
        "ONDA SWEET BBQ 37 GR": "LAYS ONDAS SWEET BBQ 37GR",
        "ONDA SWEET BBQ 37GR": "LAYS ONDAS SWEET BBQ 37GR",
        "PLLO A LA BRASA 37 GR": "LAYS POLLO A LA BRASA 37GR",
        "PLLO A LA BRASA 37GR": "LAYS POLLO A LA BRASA 37GR",
        "POLLO A LA BRASA 37 GR": "LAYS POLLO A LA BRASA 37GR",
        "POLLO A LA BRASA 37GR": "LAYS POLLO A LA BRASA 37GR",
        "POLLO A LA BRASA 37GRS": "LAYS POLLO A LA BRASA 37GR",
        "PLLO A LA BRASA 41 GR": "LAYS POLLO A LA BRASA 41GR",
        "POLLO A LA BRASA 41 GR": "LAYS POLLO A LA BRASA 41GR",
        "POLLO A LA BRASA 41GR": "LAYS POLLO A LA BRASA 41GR",
        "POLLO A LA BRASA 34 GR": "LAYS POLLO A LA BRASA 34GR",
        "POLLO ALA BRASA 34G": "LAYS POLLO A LA BRASA 34GR",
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
    "LAYS CLASICAS 17GR", "LAYS CLASICAS 36GR", "LAYS CLASICAS 39GR", "LAYS CLASICAS 45GR",
    "LAYS CLASICAS 70GR", "LAYS CLASICAS 85GR", "LAYS CLASICAS 115GR", "LAYS CLASICAS 140GR", "LAYS CLASICAS 150GR",
    "LAYS CLASICAS 210GR", "FREE PAPAS MAYO 20GR", "FREE PAPAS LISA SAL 25GR", "LAYS POLLO A LA BRASA 34GR",
    "LAYS POLLO A LA BRASA 37GR", "LAYS POLLO A LA BRASA 41GR", "LAYS AL HILO SAL 40GR", "LAYS AL HILO SAL 44GR",
    "LAYS AL HILO SAL 155GR", "NATUCHIPS CAMOTE 36GR", "NATUCHIPS CAMOTE 135GR", "CHICHARRON SAL 24GR",
    "LAYS ONDAS SAL 34GR",
    "LAYS ONDAS SAL 37GR", "LAYS ONDAS SAL 41GR", "LAYS ONDAS SAL 130GR", "LAYS ONDAS SAL 140GR",
    "LAYS ONDAS PIC 17GR", "LAYS ONDAS PIC 34GR", "LAYS ONDAS PIC 37GR", "LAYS ONDAS PIC 41GR", "LAYS ONDAS PIC 70GR"
    , "LAYS ONDAS PIC 85GR", "LAYS ONDAS PIC 105GR", "LAYS ONDAS PIC 130GR", "LAYS ONDAS PIC 140GR",
    "FREE PAPAS PIC ONDAS 15GR"
    , "LAYS ONDAS MAYO 34GR", "LAYS ONDAS MAYO 37GR", "LAYS ONDAS MAYO 41GR", "LAYS ONDAS MAYO 130GR",
    "LAYS ONDAS MAYO 140GR",
    "LAYS ONDAS JALAPEÑOS 37GR", "LAYS ONDAS JALAPEÑOS 130GR", "LAYS ONDAS SWEET BBQ 37GR", "LAYS ONDAS SWEET BBQ 130GR"
]
sku_ordenados = {tokenizar_ordenado(s): s for s in sku_validos}

def encontrar_mejor_sku(texto):
    if not texto:
        return "SIN_RECETA"
    entrada = tokenizar_ordenado(texto)
    mejor_sku, mejor_score = "", 0.0
    for sku_ord, sku_original in sku_ordenados.items():
        score = SequenceMatcher(None, entrada, sku_ord).ratio()
        if score > mejor_score:
            mejor_score = score
            mejor_sku = sku_original
    # Retorna solo SKU válido o vacío (no el texto normalizado) cuando no hay match claro
    return mejor_sku if mejor_score >= 0.50 else ""

encontrar_mejor_sku_udf = udf(encontrar_mejor_sku, StringType())




# ------------------------------------------------------------
# 🔥 FUNCIÓN PRINCIPAL CORREGIDA
# ------------------------------------------------------------
def transformar_receta(df, columna_origen="recipe"):
    if columna_origen in df.columns:
        df = df.withColumnRenamed(columna_origen, "receta")
    df = df.withColumn("receta", regexp_replace(col("receta"), "[\\x00-\\x1F\\x7F]", ""))
    df = df.withColumn("receta", encontrar_mejor_sku_udf(col("receta")))
    df = df.withColumn("receta", when(col("receta").isNull() | (col("receta") == ""), lit("DESCONOCIDO")).otherwise(col("receta")))
    return df



# == Fechas Hoy ==
today = datetime.today()
anio, mes, dia = today.year, today.month, today.day
start_day = f"{anio:04d}-{mes:02d}-{dia:02d}T00:00:00Z"
end_day = f"{anio:04d}-{mes:02d}-{dia:02d}T23:59:59Z"


def write_parquet(df, path, partition_by=None):
    today = datetime.today()
    year = today.strftime("%Y")
    month = str(int(today.strftime("%m")))  # mes sin ceros
    day = str(int(today.strftime("%d")))    # día sin ceros
    # Carpeta destino (llega hasta .parquet)
    output_dir = os.path.join(path, f"anio={year}", f"mes={month}", f"dia={day}")
    os.makedirs(output_dir, exist_ok=True)
    # Nombre final: indice.yyyymmdd.snappy.parquet
    indice = os.path.basename(path).replace(".parquet", "")
    filename = f"{indice}.{year}{month}{day}.snappy.parquet"
    output_path = os.path.join(output_dir, filename)
    # Limpiar archivos anteriores si existen
    if os.path.exists(output_path):
        os.remove(output_path)
    writer = df.coalesce(1).write.mode("append")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(output_dir)
    # Buscar archivo generado .parquet
    tmp_file = [f for f in os.listdir(output_dir) if f.endswith(".parquet")][0]
    os.rename(os.path.join(output_dir, tmp_file), output_path)
    # Borrar archivos basura (_SUCCESS, .crc, etc.)
    for f in os.listdir(output_dir):
        if f != filename:  # deja solo el archivo final
            os.remove(os.path.join(output_dir, f))
    print(f"{indice} exportado en {output_path}")



def cargar_envasadora_hoy():
    # 1. Carga desde OpenSearch (Mantenemos tus opciones originales)
    df_all = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("pushdown", "true")
        .option(
            "opensearch.read.field.include",
            "create_at,theoretical,line,recipe,efficiency_ccw,hour,bpm,real_increment,efficiency_minute,length,real,minute,id_machine,width"
        )
        .load("analytic_packaging")
        .filter(f"create_at >= '{start_day}' AND create_at <= '{end_day}'")
        .filter("line LIKE '%PC26%' AND minute BETWEEN 50 AND 59")
        # Quitamos el withColumnRenamed de aquí porque transformar_receta lo hará mejor
    )

    # 2. Calcular la MODA (Igual a tu lógica)
    df_mode = (
        df_all.filter("real_increment > 0")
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

    # 3. Filtrar último minuto (Igual a tu lógica)
    df_max = (
        df_all.groupBy("id_machine", "hour")
        .agg(F.max("minute").alias("max_minute"))
    )

    df_final = (
        df_all.join(
            df_max,
            (df_all.id_machine == df_max.id_machine)
            & (df_all.hour == df_max.hour)
            & (df_all.minute == df_max.max_minute),
            "inner"
        )
        .drop(df_max.id_machine)
        .drop(df_max.hour)
        .drop("max_minute")
    )

    # 4. Unir con la moda
    df_final = df_final.join(df_mode, on=["id_machine", "hour"], how="left")

    # 5. Normalizar Receta (Usamos la función que limpia el texto)
    df_final = transformar_receta(df_final, "recipe")

    # 6. 🔥 EL PASO CLAVE (AQUÍ ESTÁ EL TRUCO PARA LOS NULLS) 🔥
    # Forzamos que los nombres y TIPOS DE DATOS sean siempre los mismos
    df_ordenado = df_final.select(
        col("bpm").cast(DoubleType()),
        col("create_at"),
        col("efficiency_ccw").cast(DoubleType()),
        col("efficiency_minute").cast(DoubleType()),
        col("hour").cast(IntegerType()),
        col("id_machine").cast(StringType()),
        col("length").cast(DoubleType()),
        col("line").cast(StringType()),
        col("minute").cast(IntegerType()),
        col("real").cast(DoubleType()),
        col("receta").cast(StringType()), # <--- Aseguramos que sea receta y texto
        col("theoretical").cast(DoubleType()),
        col("width").cast(DoubleType()),
        col("mod_real_incr").cast(DoubleType())
    )

    return df_ordenado



def cargar_pesadora_hoy():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("pushdown", "true")
        .load("analytic_weighing")
        .filter(f"create_at >= '{start_day}' AND create_at <= '{end_day}'")
        .filter("line LIKE '%PC26%' AND real_weight > 0 AND theoretical_weight > 0")
        .select("line", "create_at", "real_weight", "recipe", "hour", "minute", "theoretical_weight", "id_machine")
        .withColumnRenamed("recipe", "receta")
        .withColumn("anio", lit(anio))
        .withColumn("mes", lit(mes))
        .withColumn("dia", lit(dia))
    )
    # 👉 aplicar la normalización de receta al final
    return transformar_receta(df, "receta")

def cargar_merma_diaria_hoy():
    fecha_hoy = f"{anio:04d}-{mes:02d}-{dia:02d}"  # aseguramos ceros a la izquierda
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("pushdown", "true")
        .load("losses")
        # 👉 convertimos siempre a fecha limpia
        .withColumn("fecha_limpia", to_date(col("date")))
        .filter(col("fecha_limpia") == lit(fecha_hoy))
        .filter("line LIKE '%PC26%'")
        .withColumn("anio", lit(anio))
        .withColumn("mes", lit(mes))
        .withColumn("dia", lit(dia))
    )

def cargar_tiempo():
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.read.field.include", "create_at,hour,minute,line")
        .option("opensearch.scroll.size", "10000")
        .load("analytic_packaging")
        .filter("minute = 59 AND line LIKE '%PC26%'")
        .select("create_at", "hour", "line")
        .withColumn("anio", year(col("create_at")))
        .withColumn("mes", month(col("create_at")))
        .withColumn("dia", dayofmonth(col("create_at")))
    )

def cargar_merma_hoy():
    fecha_hoy = f"{anio:04d}-{mes:02d}-{dia:02d}"  # aseguramos ceros a la izquierda
    return (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("pushdown", "true")
        .load("losses")
        # 👉 convertimos siempre a fecha limpia
        .withColumn("fecha_limpia", to_date(col("date")))
        .filter(col("fecha_limpia") == lit(fecha_hoy))
        .filter("line LIKE '%PC26%'")
        .withColumn("anio", lit(anio))
        .withColumn("mes", lit(mes))
        .withColumn("dia", lit(dia))
    )

def cargar_tiempo_merma_hoy():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .load("losses")
        .filter("line LIKE '%PC26%'")
        .select(col("turn").alias("turno"), col("turn_date").alias("fecha"))
        .dropna(subset=["turno", "fecha"])
        # 🔎 Convertir string a date
        .withColumn("fecha", to_date(col("fecha"), "yyyy-MM-dd"))
        .filter(col("fecha") == lit(f"{anio}-{mes}-{dia}"))  # solo hoy
        .withColumn(
            "fecha_eficiencia",
            when(col("turno") == 1, col("fecha"))
            .otherwise(expr("date_sub(fecha, 1)"))
        )
        .withColumn("anio", year(col("fecha_eficiencia")))
        .withColumn("mes", month(col("fecha_eficiencia")))
        .withColumn("dia", dayofmonth(col("fecha_eficiencia")))
        .select("fecha_eficiencia", "anio", "mes", "dia")
        .dropDuplicates()
        .orderBy("fecha_eficiencia")
    )
    return df

def cargar_tiempo_falla_hoy(linea="PC26"):
    query = f"""
    {{
      "query": {{
        "bool": {{
          "must": [
            {{ "match": {{ "line": "{linea}" }} }},
            {{ "range": {{ "date": {{ 
                  "gte": "{anio}-{mes:02d}-{dia:02d}", 
                  "lte": "{anio}-{mes:02d}-{dia:02d}" 
            }} }} }}
          ]
        }}
      }}
    }}
    """
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.query", query)
        .load("failures")
        .select(col("turn_date").alias("fecha"), col("hour").alias("hora"))
        .dropna(subset=["fecha", "hora"])
        .withColumn("fecha_eficiencia", col("fecha"))
        .withColumn("anio", year(col("fecha_eficiencia")))
        .withColumn("mes", month(col("fecha_eficiencia")))
        .withColumn("dia", dayofmonth(col("fecha_eficiencia")))
        .select("fecha_eficiencia", "anio", "mes", "dia")
        .dropDuplicates()
    )
    return df

def cargar_falla_hoy():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .option("opensearch.read.metadata", "false")
        .option("opensearch.mapping.date.rich", "false")
        .load("failures")
        .filter("line LIKE '%PC26%'")
        .select(
            col("create_at").alias("create_at_ts"),
            col("failure_name")
        )
    )
    return df

def cargar_falla_diaria_hoy():
    df = (
        spark.read.format("org.opensearch.spark.sql")
        .option("opensearch.nodes", opensearch_host)
        .option("opensearch.port", "9200")
        .option("opensearch.net.http.auth.user", opensearch_user)
        .option("opensearch.net.http.auth.pass", opensearch_pass)
        .option("opensearch.nodes.wan.only", "true")
        .option("opensearch.scroll.size", "10000")
        .option("opensearch.read.metadata", "false")
        .option("opensearch.mapping.date.rich", "false")
        .load("failures")
        .filter("line LIKE '%PC26%'")
        .select(
            col("create_at").alias("create_at_ts"),
            col("failure_name"),
            col("machine_name"),
            col("start_time").cast(StringType()).alias("hora_inicio"),
            col("duration_formatted"),
            col("end_time").alias("end_time_str")
        )
    )
    return df

# == Rutas específicas (todas carpetas) ==
paths = {
    "envasadora": os.path.join(base_dir, "envasadora"),
    "pesadora": os.path.join(base_dir, "pesadora"),
    "merma": os.path.join(base_dir, "merma.parquet"),
    "merma_diaria": os.path.join(base_dir, "merma_diaria.parquet"),
    "tiempo_merma": os.path.join(base_dir, "tiempo_merma.parquet"),
    "tiempo_falla": os.path.join(base_dir, "tiempo_falla.parquet"),
    "tiempo": os.path.join(base_dir, "tiempo.parquet"),  # 👈 nueva ruta
    "falla": os.path.join(base_dir, "falla.parquet"),  # 👈 nueva ruta
    "falla_diaria": os.path.join(base_dir, "falla_diaria.parquet"),
}

# Exportar tablas
write_parquet(cargar_envasadora_hoy(), paths["envasadora"])
write_parquet(cargar_pesadora_hoy(), paths["pesadora"])
write_parquet(cargar_merma_diaria_hoy(), paths["merma_diaria"])
write_parquet(cargar_tiempo(), paths["tiempo"])
write_parquet(cargar_merma_hoy(), paths["merma"])
write_parquet(cargar_tiempo_merma_hoy(), paths["tiempo_merma"])
write_parquet(cargar_tiempo_falla_hoy(), paths["tiempo_falla"])
write_parquet(cargar_falla_hoy(), paths["falla"])
write_parquet(cargar_falla_diaria_hoy(), paths["falla_diaria"])

spark.stop()
print("Exportacion incremental terminada")