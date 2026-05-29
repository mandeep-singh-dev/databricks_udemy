import dlt
from pyspark.sql.functions import *

@dlt.view(
    name = "sales_gold_view"
)
def sales_gold_view():
    df = spark.readStream.option("readChangeFeed", "true").table("sales_silver")

    return df.filter(col("_change_type")!="update_preimage")


dlt.create_streaming_table(name="fact_sales")

dlt.create_auto_cdc_flow(
    source= "sales_gold_view",
    target= "fact_sales",
    keys= ["sales_id"],
    sequence_by= col("processDate"),
    stored_as_scd_type=1,
    except_column_list= ["processDate", "_change_type", "_commit_version", "_commit_timestamp"]
)