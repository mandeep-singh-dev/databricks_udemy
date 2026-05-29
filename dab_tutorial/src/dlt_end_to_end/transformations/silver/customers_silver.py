import dlt
from pyspark.sql.functions import *

# streaming view
@dlt.view(
    name="customers_silver_view"
)
def customers_silver_view():
    df_customers = spark.readStream.table("customers_bronze")
    df_customers = df_customers.withColumns(
            {
            "name": upper(col("name")),
            "domain": split(col("email"), "@")[1],
            "processDate": current_timestamp()
            }
        )
    return df_customers

#customers silver with upsert

dlt.create_streaming_table(
    name= "customers_silver",
    table_properties = {
        "delta.enableChangeDataFeed": "true"
        }
    )

dlt.create_auto_cdc_flow(
    target= "customers_silver",
    source= "customers_silver_view",
    keys = ["customer_id"],
    sequence_by= col("processDate"),
    stored_as_scd_type=1
)



