import dlt
from pyspark.sql.functions import *

# streaming view
@dlt.view(
    name="stores_silver_view"
)
def stores_silver_view():
    df_stores = spark.readStream.table("stores_bronze")
    df_stores = df_stores.withColumns(
            {
            "store_name": regexp_replace(col("store_name"),"_",""),
            "processDate": current_timestamp()
            }
        )
    return df_stores

#stores silver with upsert

dlt.create_streaming_table(
    name= "stores_silver",
    table_properties = {
        "delta.enableChangeDataFeed": "true"
        }
    )

dlt.create_auto_cdc_flow(
    target= "stores_silver",
    source= "stores_silver_view",
    keys = ["store_id"],
    sequence_by= col("processDate"),
    stored_as_scd_type=1
)



