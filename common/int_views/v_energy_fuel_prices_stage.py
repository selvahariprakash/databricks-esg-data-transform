from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DecimalType
from pyspark.sql.window import Window


def v_energy_fuel_prices_stage(spark: SparkSession, raw_schema: str = "esg_dev_esg.raw") -> DataFrame:
    """Replaces INT.V_ENERGY_FUEL_PRICES_STAGE SQL View: filters to latest asofdate and casts types."""
    raw_df = spark.table(f"{raw_schema}.energy_fuel_prices_stage")

    # Replicates your Snowflake MAX_ASOFDATE CTE + INNER JOIN without a separate .collect() call
    w_max = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)

    latest_raw_df = (
        raw_df
        .withColumn("_max_asofdate", F.max("asofdate").over(w_max))
        .filter(F.col("asofdate") == F.col("_max_asofdate"))
        .drop("_max_asofdate")
    )

    return latest_raw_df.select(
        F.col("year")                                                 .cast(DecimalType(4, 0))  .alias("year"),
        F.nullif(F.col("motor_spirit_super_unleaded_ppl"), F.lit("")) .cast(DecimalType(10, 4)) .alias("petrol"),
        F.nullif(F.col("derv_diesel_ulsd_ppl"),            F.lit("")) .cast(DecimalType(10, 4)) .alias("diesel"),
        F.nullif(F.col("standard_burning_oil_ppl"),        F.lit("")) .cast(DecimalType(10, 4)) .alias("kerosene"),
        F.nullif(F.col("gas_oil_ppl"),                     F.lit("")) .cast(DecimalType(10, 4)) .alias("red_diesel"),
        F.col("asofdate")                                             .cast("date")             .alias("asofdate")
    )
