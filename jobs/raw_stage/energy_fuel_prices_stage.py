import os
from pyspark.sql import SparkSession, functions as F

def main():
    spark = SparkSession.builder.enableHiveSupport().getOrCreate()

    file_path    = "/Volumes/esg_dev_esg/raw/landing_files/uk_road_fuel_prices.csv"
    target_table = "esg_dev_esg.raw.energy_fuel_prices_stage"

    # 1. Check strictly for this exact file before running Spark
    if not os.path.exists(file_path):
        print(f"File not found: {file_path}. Exiting cleanly.")
        return

    # 2. Read only uk_road_fuel_prices.csv
    raw_csv_df = (
        spark.read
        .option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(file_path)
    )

    cols = raw_csv_df.columns

    raw_df = (
        raw_csv_df.select(
            F.trim(F.col(cols[0]))                        .cast("string") .alias("year"),
            F.trim(F.col(cols[1]))                        .cast("string") .alias("motor_spirit_4star_lrp_ppl"),
            F.trim(F.col(cols[2]))                        .cast("string") .alias("motor_spirit_super_unleaded_ppl"),
            F.trim(F.col(cols[3]))                        .cast("string") .alias("motor_spirit_premium_ulsp_ppl"),
            F.trim(F.col(cols[4]))                        .cast("string") .alias("derv_diesel_ulsd_ppl"),
            F.trim(F.col(cols[5]))                        .cast("string") .alias("standard_burning_oil_ppl"),
            F.trim(F.col(cols[6]))                        .cast("string") .alias("gas_oil_ppl"),
            F.trim(F.col(cols[7]))                        .cast("string") .alias("crude_oil_index_2025_100"),
            F.trim(F.col(cols[8]))                        .cast("string") .alias("ulsp_to_ulsd_diff_ppl"),
            F.trim(F.col(cols[9]))                        .cast("string") .alias("crude_oil_index_2010_100"),
            F.trim(F.col(cols[10]))                       .cast("string") .alias("crude_oil_index_2005_100"),
            F.trim(F.col(cols[11]))                       .cast("string") .alias("crude_oil_index_2000_100"),
            F.trim(F.col(cols[12]))                       .cast("string") .alias("crude_oil_index_1995_100"),
            F.last_day(F.add_months(F.current_date(), -1))                .alias("asofdate"),
            F.current_user()                              .cast("string") .alias("updated_by"),
            F.current_timestamp()                                         .alias("updated_at"),
            F.col("_metadata.file_path")                                  .alias("source_file")
        )
        .filter(F.col("year").rlike("^[0-9]{4}$"))
    )

    # 3. Append batch to RAW Delta table
    (
        raw_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )
    print(f"Successfully appended {file_path} into {target_table}.")

    # 4. Delete only uk_road_fuel_prices.csv after successful load
    os.remove(file_path)
    print(f"Removed processed file: {file_path}")

if __name__ == "__main__":
    main()
