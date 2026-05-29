import dlt
from pyspark.sql.functions import *

@dlt.view(
    name = "products_gold_view"
)
def products_gold_view():
    df = spark.readStream.option("readChangeFeed", "true").table("products_silver")

    return df.filter(col("_change_type")!="update_preimage")


dlt.create_streaming_table(name="dim_products")

dlt.create_auto_cdc_flow(
    source= "products_gold_view",
    target= "dim_products",
    keys= ["product_id"],
    sequence_by= col("processDate"),
    stored_as_scd_type=1,
    except_column_list= ["processDate", "_change_type", "_commit_version", "_commit_timestamp"]
)