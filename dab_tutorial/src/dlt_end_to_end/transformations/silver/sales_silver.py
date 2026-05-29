import dlt
from pyspark.sql.functions import *

# streaming view
@dlt.view(
    name="sales_silver_view"
)
def sales_silver_view():
    df_sales = spark.readStream.table("sales_bronze")
    df_sales = df_sales.withColumns(
            {
            "pricePerSales": round(col("total_amount")/ col("quantity"),2),
            "processDate": current_timestamp()
            }
        )
    return df_sales

#sales silver with upsert

dlt.create_streaming_table(
    name= "sales_silver",
    table_properties = {
        "delta.enableChangeDataFeed": "true"
        }
    )

dlt.create_auto_cdc_flow(
    target= "sales_silver",
    source= "sales_silver_view",
    keys = ["sales_id"],
    sequence_by= col("processDate"),
    stored_as_scd_type=1
)



