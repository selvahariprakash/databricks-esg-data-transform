from pyspark.sql import DataFrame, SparkSession, functions as F

def v_energy_fuel_prices(spark: SparkSession, int_schema: str = "esg_dev_esg.int") -> DataFrame:
    """Replaces PRS.V_ENERGY_FUEL_PRICES SQL View: active SCD2 records with dynamic prior month-end asofdate."""
    return (
        spark.table(f"{int_schema}.energy_fuel_prices")
        .filter(F.col("current_record") == 1)
        .select(
            F.col("energy_fuel_prices_id"),
            F.col("year"),
            F.col("petrol"),
            F.col("diesel"),
            F.col("kerosene"),
            F.col("red_diesel"),
            F.last_day(F.add_months(F.current_date(), -1)).alias("asofdate")
        )
        .orderBy("year")
    )