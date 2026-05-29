import dlt
from pyspark.sql.functions import *

@dlt.view(
    name = "customers_gold_view"
)
def customers_gold_view():
    df = spark.readStream.option("readChangeFeed", "true").table("customers_silver")

    return df.filter(col("_change_type")!="update_preimage")


dlt.create_streaming_table(name="dim_customers")

dlt.create_auto_cdc_flow(
    source= "customers_gold_view",
    target= "dim_customers",
    keys= ["customer_id"],
    sequence_by= col("processDate"),
    stored_as_scd_type=1,
    except_column_list= ["processDate", "_change_type", "_commit_version", "_commit_timestamp"]
)