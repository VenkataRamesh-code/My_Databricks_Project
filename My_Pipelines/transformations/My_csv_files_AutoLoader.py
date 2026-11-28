from pyspark import pipelines as pipe
from pyspark.sql.functions import current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    TimestampType
)

source_path = '/Volumes/pyspark_cata/storage_src/csv_files/BigMart Sales.csv'
schema_chkpoint = '/Volumes/pyspark_cata/storage_src/checkpoint/_schemas/'
chkpoint_location = '/Volumes/pyspark_cata/storage_src/checkpoint/fileprocess/'

wal_health_schema = StructType([
    StructField("Item_ID",StringType(),True),
    StructField('Item_Weight',DoubleType(),True),
    StructField('Item_Fat_Content',StringType(),True),
    StructField('Item_Visibility',DoubleType(),True),
    StructField('Item_Type',StringType(),True),
    StructField('Item_MRP',DoubleType(),True),
    StructField('Outlet_Identifier',StringType(),True),
    StructField('Outlet_Establishment_Year',TimestampType(),True),
    StructField('Outlet_Size',StringType(),True),
    StructField('Outlet_Location_Type',StringType(),True),
    StructField('Outlet_Type',StringType(),True),
    StructField('Item_Outlet_Sales',DoubleType(),True)
]
)

@pipe.table(
    name = "silver_tbl1",
    comment="Raw orders ingested from CSV using Auto Loader" 
)

def silver_tbl1():
    return(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format",'csv')
        .option("cloudFiles.schemaEvolutionMode",None)
        .option("delimeter",",")
        .option("mode","PERMISSIVE")
        .option("cloudFiles.schemaLocation",schema_chkpoint)
        .option("checkpointLocation","chkpoint_location")
        .option("header",True)
        .schema(wal_health_schema)
        .load(source_path)
        .withColumn("ingestedTime",current_timestamp())
    )