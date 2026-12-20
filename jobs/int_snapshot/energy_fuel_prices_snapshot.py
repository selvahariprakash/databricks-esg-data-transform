from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType
from pyspark.sql.window import Window

from common.int_views.v_energy_fuel_prices_stage import v_energy_fuel_prices_stage


def main():
    spark = SparkSession.builder.enableHiveSupport().getOrCreate()

    raw_schema   = "esg_dev_esg.raw"
    int_schema   = "esg_dev_esg.int"
    snapshot_tbl = f"{int_schema}.energy_fuel_prices"

    # 1. Query the INT view on the fly (gets only the latest asofdate batch)
    incoming_df = v_energy_fuel_prices_stage(spark, raw_schema=raw_schema)

    # 2. First-Time Initial Load (creates table with year-boundary timestamps)
    if not spark.catalog.tableExists(snapshot_tbl):
        w_seq = Window.orderBy("year")

        initial_df = (
            incoming_df
            .withColumn("energy_fuel_prices_id",  F.row_number().over(w_seq).cast(DecimalType(38, 0)))
            .withColumn("current_record",         F.lit(1).cast(DecimalType(1, 0)))
            .withColumn("valid_start_timestamp",  F.to_timestamp(F.concat(F.col("year").cast("string"), F.lit("-01-01 00:00:00.000000"))))
            .withColumn("valid_end_timestamp",    F.to_timestamp(F.concat(F.col("year").cast("string"), F.lit("-12-31 23:59:59.999999"))))
            .withColumn("created_timestamp",      F.current_timestamp())
            .withColumn("last_updated_timestamp", F.lit(None).cast("timestamp"))
            .select(
                "energy_fuel_prices_id",
                "year",
                "petrol",
                "diesel",
                "kerosene",
                "red_diesel",
                "asofdate",
                "current_record",
                "valid_start_timestamp",
                "valid_end_timestamp",
                "created_timestamp",
                "last_updated_timestamp"
            )
        )

        initial_df.write.format("delta").mode("overwrite").saveAsTable(snapshot_tbl)
        print(f"Initial load complete: created {snapshot_tbl} with {initial_df.count()} rows.")

    # 3. Subsequent Runs: Incremental SCD Type 2 MERGE
    else:
        target_table  = DeltaTable.forName(spark, snapshot_tbl)
        active_target = spark.table(snapshot_tbl).filter(F.col("current_record") == 1)

        # Continue surrogate key sequence from current max ID
        max_id = (
            spark.table(snapshot_tbl)
            .agg(F.coalesce(F.max("energy_fuel_prices_id"), F.lit(0)))
            .collect()[0][0]
        )

        # Detect new years OR changed fuel prices (NULL-safe via eqNullSafe)
        changed_or_new_df = (
            incoming_df.alias("src")
            .join(active_target.alias("tgt"), on="year", how="left")
            .filter(
                F.col("tgt.year").isNull() |
                (~F.col("src.petrol")    .eqNullSafe(F.col("tgt.petrol"))) |
                (~F.col("src.diesel")    .eqNullSafe(F.col("tgt.diesel"))) |
                (~F.col("src.kerosene")  .eqNullSafe(F.col("tgt.kerosene"))) |
                (~F.col("src.red_diesel").eqNullSafe(F.col("tgt.red_diesel")))
            )
            .select("src.*")
            .withColumn("new_id", (F.row_number().over(Window.orderBy("year")) + F.lit(max_id)).cast(DecimalType(38, 0)))
        )

        # Stage rows:
        # - mergeKey = year  -> Matches active target row to EXPIRE it
        # - mergeKey = NULL  -> Triggers INSERT of the new active version
        staged_updates = (
            changed_or_new_df.withColumn("mergeKey", F.col("year"))
            .unionByName(
                changed_or_new_df.withColumn("mergeKey", F.lit(None).cast(DecimalType(4, 0)))
            )
        )

        (
            target_table.alias("tgt")
            .merge(staged_updates.alias("src"), "tgt.year = src.mergeKey AND tgt.current_record = 1")
            .whenMatchedUpdate(set={
                "current_record":         F.lit(0).cast(DecimalType(1, 0)),
                "valid_end_timestamp":    F.current_timestamp(),
                "last_updated_timestamp": F.current_timestamp()
            })
            .whenNotMatchedInsert(
                condition="src.mergeKey IS NULL",
                values={
                    "energy_fuel_prices_id":  "src.new_id",
                    "year":                   "src.year",
                    "petrol":                 "src.petrol",
                    "diesel":                 "src.diesel",
                    "kerosene":               "src.kerosene",
                    "red_diesel":             "src.red_diesel",
                    "asofdate":               "src.asofdate",
                    "current_record":         F.lit(1).cast(DecimalType(1, 0)),
                    "valid_start_timestamp":  F.current_timestamp(),
                    "valid_end_timestamp":    F.to_timestamp(F.concat(F.col("src.year").cast("string"), F.lit("-12-31 23:59:59.999999"))),
                    "created_timestamp":      F.current_timestamp(),
                    "last_updated_timestamp": F.lit(None).cast("timestamp")
                }
            )
            .execute()
        )
        print(f"SCD Type 2 MERGE complete for {snapshot_tbl}.")

    # Preview latest rows in logs
    spark.table(snapshot_tbl).orderBy(F.desc("year"), F.desc("current_record")).show(10, truncate=False)


if __name__ == "__main__":
    main()
