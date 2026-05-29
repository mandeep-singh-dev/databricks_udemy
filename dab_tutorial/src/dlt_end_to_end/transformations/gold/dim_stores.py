import dlt
from pyspark.sql.functions import *

@dlt.view(
    name = "stores_gold_view"
)
def stores_gold_view():
    df = spark.readStream.option("readChangeFeed", "true").table("stores_silver")

    return df.filter(col("_change_type")!="update_preimage")


dlt.create_streaming_table(name="dim_stores")

dlt.create_auto_cdc_flow(
    source= "stores_gold_view",
    target= "dim_stores",
    keys= ["store_id"],
    sequence_by= col("processDate"),
    stored_as_scd_type=1,
    except_column_list= ["processDate", "_change_type", "_commit_version", "_commit_timestamp"]
)