"""
Transformation Silver -- Delta Bronze (temps réel) -> Delta Silver.

Rôle : dédoublonner et typer les perturbations SNCF. Bronze contient des
doublons (une même perturbation vue à plusieurs cycles d'ingestion) et ne
stocke que du texte brut (raw_payload = JSON en chaîne). Silver produit
un enregistrement propre par perturbation, avec des colonnes typées.

Décision retenue : garder les perturbations "active" ET "past" dans la
même table (colonne status), plutôt que de filtrer dès Silver -- la
profondeur historique est déjà couverte par la source régularité, donc
Silver temps réel n'a pas besoin de trancher ce choix à la place de la
couche Gold / Power BI, qui pourra filtrer sur status si besoin.

Incrémental : lecture en flux de Bronze (trigger availableNow, checkpoint),
puis MERGE par perturbation dans Silver. Le job reste lancé en batch par le
planificateur, mais ne traite que les lignes arrivées depuis le dernier cycle.
Le premier passage (checkpoint neuf) relit tout Bronze une fois.

Usage :
    python -m src.streaming.silver_transform
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    desc,
    from_json,
    get,
    lit,
    row_number,
    to_timestamp,
    to_utc_timestamp,
)
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

from src.ingestion import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# Format des dates SNCF/Navitia observé en direct : "20260811T083332"
SNCF_TIMESTAMP_FORMAT = "yyyyMMdd'T'HHmmss"

# Les heures de l'API sont locales (France), sans fuseau : on les convertit en UTC.
# Constaté sur Bronze : 0 mise à jour postérieure à l'appel en heure de Paris,
# contre 17 % si on les lisait comme de l'UTC.
SNCF_TIMEZONE = "Europe/Paris"


def parse_sncf_timestamp(colonne):
    """Heure locale SNCF (chaîne) vers horodatage UTC ; session Spark en UTC."""
    horodatage = to_timestamp(colonne, SNCF_TIMESTAMP_FORMAT)
    return to_utc_timestamp(horodatage, SNCF_TIMEZONE)


# Schéma explicite du JSON raw_payload -- une seule passe de parsing
# (from_json), reflète la structure réelle observée dans les données SNCF.
_SEVERITY_SCHEMA = StructType([
    StructField("name", StringType()),
    StructField("effect", StringType()),
    StructField("priority", IntegerType()),
])
_MESSAGE_SCHEMA = StructType([StructField("text", StringType())])
_APPLICATION_PERIOD_SCHEMA = StructType([
    StructField("begin", StringType()),
    StructField("end", StringType()),
])
_STOP_POINT_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("name", StringType()),
])
_IMPACTED_STOP_SCHEMA = StructType([
    StructField("stop_point", _STOP_POINT_SCHEMA),
    StructField("base_arrival_time", StringType()),
    StructField("base_departure_time", StringType()),
    StructField("amended_arrival_time", StringType()),
    StructField("amended_departure_time", StringType()),
    StructField("cause", StringType()),
    StructField("stop_time_effect", StringType()),
])
_PT_OBJECT_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("name", StringType()),
])
_IMPACTED_OBJECT_SCHEMA = StructType([
    StructField("pt_object", _PT_OBJECT_SCHEMA),
    StructField("impacted_stops", ArrayType(_IMPACTED_STOP_SCHEMA)),
])

DISRUPTION_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("status", StringType()),
    StructField("updated_at", StringType()),
    StructField("cause", StringType()),
    StructField("severity", _SEVERITY_SCHEMA),
    StructField("messages", ArrayType(_MESSAGE_SCHEMA)),
    StructField("application_periods", ArrayType(_APPLICATION_PERIOD_SCHEMA)),
    StructField("impacted_objects", ArrayType(_IMPACTED_OBJECT_SCHEMA)),
    StructField("contributor", StringType()),
])


def build_spark_session() -> SparkSession:
    from src.streaming.bronze_ingestion import build_spark_session as _build

    return _build("sncf-silver-transform")


def flatten_bronze(bronze_df):
    """Parse raw_payload (JSON) et aplatit les champs utiles de la perturbation.

    get() et non [0] : Spark 4 est en mode ANSI par défaut, un tableau vide
    (messages ou application_periods) ferait échouer tout le job au lieu de
    donner null.
    """
    parsed_df = bronze_df.withColumn(
        "disruption", from_json(col("raw_payload"), DISRUPTION_SCHEMA)
    )

    return parsed_df.select(
        col("disruption.id").alias("disruption_id"),
        col("disruption.status").alias("status"),
        parse_sncf_timestamp(col("disruption.updated_at")).alias("updated_at"),
        col("disruption.cause").alias("cause"),
        col("disruption.severity.name").alias("severity_name"),
        col("disruption.severity.effect").alias("severity_effect"),
        get(col("disruption.messages"), lit(0))["text"].alias("message_text"),
        parse_sncf_timestamp(get(col("disruption.application_periods"), lit(0))["begin"]).alias("period_begin"),
        parse_sncf_timestamp(get(col("disruption.application_periods"), lit(0))["end"]).alias("period_end"),
        col("disruption.impacted_objects").alias("impacted_objects"),
        col("disruption.contributor").alias("contributor"),
        col("source"),
        col("kafka_key"),
        col("offset"),
        col("bronze_ingested_at"),
    )


def split_valid_reject(flat_df):
    """Reject zone : JSON non parsable ou id absent -- jamais ignoré en silence."""
    reject_df = flat_df.filter(col("disruption_id").isNull())
    valid_df = flat_df.filter(col("disruption_id").isNotNull())
    return valid_df, reject_df


def deduplicate_latest(valid_df):
    """Une ligne par perturbation : la plus récente (updated_at, puis offset Kafka en cas d'égalité)."""
    window = Window.partitionBy("disruption_id").orderBy(desc("updated_at"), desc("offset"))
    return (
        valid_df.withColumn("rn", row_number().over(window))
        .filter(col("rn") == 1)
        .drop("rn")
        .withColumn("silver_processed_at", current_timestamp())
    )


def merge_batch_into_silver(batch_df, batch_id: int) -> None:
    """Traite un lot Bronze : parse, dédoublonne, puis MERGE par perturbation dans Silver."""
    from delta.tables import DeltaTable

    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession
    flat_df = flatten_bronze(batch_df).persist()
    try:
        valid_df, reject_df = split_valid_reject(flat_df)
        deduped_df = deduplicate_latest(valid_df).persist()
        try:
            bronze_count = flat_df.count()
            deduped_count = deduped_df.count()
            reject_count = reject_df.count()

            if DeltaTable.isDeltaTable(spark, config.DELTA_SILVER_PATH):
                (
                    DeltaTable.forPath(spark, config.DELTA_SILVER_PATH)
                    .alias("t")
                    .merge(deduped_df.alias("s"), "t.disruption_id = s.disruption_id")
                    .whenMatchedUpdateAll(condition="s.updated_at >= t.updated_at")
                    .whenNotMatchedInsertAll()
                    .execute()
                )
            else:
                deduped_df.write.format("delta").save(config.DELTA_SILVER_PATH)

            if reject_count > 0:
                reject_df.write.format("delta").mode("append").save(config.DELTA_SILVER_REJECT_PATH)

            logger.info(
                "Silver incrémental -- lot %d : %d lignes Bronze -> %d perturbations (%d rejetées) -> '%s'",
                batch_id, bronze_count, deduped_count, reject_count, config.DELTA_SILVER_PATH,
            )
        finally:
            deduped_df.unpersist()
    finally:
        flat_df.unpersist()


def run_silver_transform() -> None:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    bronze_stream = spark.readStream.format("delta").load(config.DELTA_BRONZE_PATH)

    query = (
        bronze_stream.writeStream.foreachBatch(merge_batch_into_silver)
        .option("checkpointLocation", config.CHECKPOINT_SILVER_PATH)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    logger.info("Silver incrémental -- terminé (checkpoint '%s')", config.CHECKPOINT_SILVER_PATH)


if __name__ == "__main__":
    run_silver_transform()
