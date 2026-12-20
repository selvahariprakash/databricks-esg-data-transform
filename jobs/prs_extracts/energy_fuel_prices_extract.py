import os
import shutil
from pyspark.sql import SparkSession

from common.prs_views.v_energy_fuel_prices import v_energy_fuel_prices

def main():
    spark = SparkSession.builder.enableHiveSupport().getOrCreate()

    int_schema = "esg_dev_esg.int"
    base_dir   = "/Volumes/esg_dev_esg/prs/extracts/energy_fuel_prices"

    # 1. Query the PRS view on the fly (active records only)
    prs_df = v_energy_fuel_prices(spark, int_schema=int_schema)

    # 2. Get the current reporting asofdate (e.g., "2026-11-30")
    dt = str(prs_df.select("asofdate").first()["asofdate"])
    part_folder = os.path.join(base_dir, f"asofdate={dt}")
    target_file = os.path.join(part_folder, f"energy_fuel_prices_{dt}.parquet")

    # 3. Write directly into ONLY that month's partition folder (drop redundant asofdate col inside file)
    (
        prs_df.drop("asofdate")
        .coalesce(1)
        .write
        .mode("overwrite")
        .parquet(part_folder)
    )

    # 4. Rename part-*.parquet to energy_fuel_prices_<asofdate>.parquet & clean marker files
    for fname in os.listdir(part_folder):
        if fname.startswith("part-") and fname.endswith(".parquet"):
            shutil.move(os.path.join(part_folder, fname), target_file)
        elif fname.startswith("_"):
            os.remove(os.path.join(part_folder, fname))

    print(f"Generated Parquet extract: {target_file}")

if __name__ == "__main__":
    main()
