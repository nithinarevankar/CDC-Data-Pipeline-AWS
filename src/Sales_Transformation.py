import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit, to_date, row_number, max as spark_max
from pyspark.sql.window import Window
from awsglue.dynamicframe import DynamicFrame
import boto3
from boto3.dynamodb.conditions import Key
from glue_module.cleaning.transform import clean_table
from glue_module.cleaning.config import TABLES
from glue_module.dq.config import build_ruleset
import uuid
from datetime import datetime, timezone
from awsgluedq.transforms import EvaluateDataQuality
from glue_module.validate.config import EXPECTED_COLUMNS
from glue_module.validate.validate import validate_columns
## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME','bronze','silver'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

table_index =['salesorderdetail','salesorderheader','salesterritory']
db_table = boto3.resource("dynamodb", region_name="ap-southeast-2").Table("watermark_log")
dq_cols = ["DataQualityRulesPass", "DataQualityRulesFail",
           "DataQualityRulesSkip", "DataQualityEvaluationResult"]

def db_log_get(pipeline: str):
    resp = db_table.query(
    KeyConditionExpression=Key("pipeline").eq(pipeline),
    ScanIndexForward=False, 
    Limit=1,
    )
    items = resp.get("Items", [])
    last_loaded = items[0]["last_loaded_time"] if items else "1970-01-01"
    return last_loaded
    
def reading(table: str):
    try:
        last_loaded = db_log_get(table)
        source = f"aw.sales.{table}"
        dfc = spark.read.json(f's3://{args['bronze']}/changes/{source}/').filter(col('dt').cast('date') >= to_date(lit(last_loaded)))
        row = dfc.agg(spark_max("dt").alias("max_dt")).collect()[0]
        max_ts = str(row["max_dt"]) if row["max_dt"] is not None else last_loaded
        dfc = dfc.select("value.*")
    except Exception as e:
        print(f"{e}")
        raise e 
    return dfc,max_ts

def cleaning(dfc: DataFrame):
    w = Window.partitionBy("customerid").orderBy(col("__source_lsn").desc())
    latest = (dfc.withColumn("rn", row_number().over(w))
             .filter("rn = 1")
             .drop("rn"))
    drop_cols = ["__deleted", "__op", "__source_lsn", "__source_ts_ms"]
    rules = TABLES.get("customer")
    latest = clean_table(latest,rules)
    upserts = latest.filter(col("__op").isin("c", "u", "r")).drop(*drop_cols)
    deletes = latest.filter(col("__op") == "d").drop(*drop_cols)
    return upserts,deletes
    
def validate(df,table):
    expected = EXPECTED_COLUMNS[table]
    try:
        validate_columns(df,expected,table)
    except Exception as e:
        print(f"{e}")
        raise e

def  dq(df: DataFrame,table: str):    
    ruleset = build_ruleset(table)
    df_dyf = DynamicFrame.fromDF(df,glueContext,'df_dyf')
    tid = str(uuid.uuid4())
    dq = EvaluateDataQuality().process_rows(
        frame=df_dyf,   
        ruleset=ruleset,    
        publishing_options={        
            "dataQualityEvaluationContext": f"{tid}_dyf",        
            "enableDataQualityCloudWatchMetrics": False,       
            "enableDataQualityResultsPublishing": True,    },   
            additional_options={"performanceTuning.caching": "CACHE_NOTHING"},    )    
    rows = dq["rowLevelOutcomes"].toDF()    
    valid_df = rows.filter("dataQualityEvaluationResult = 'Passed'")    
    qurantine = rows.filter("dataQualityEvaluationResult = 'Failed'")
    valid_df = valid_df.drop(*dq_cols)
    qurantine.write.mode("overwrite").parquet(f"s3://{args['silver']}/qurantine/{table}/")
    return valid_df 

def update(upserts: DataFrame,table,pk: list):
    upserts = upserts.localCheckpoint()
    src = f"source_{table}"
    trg = f"glue_catalog.silver.{table}"
    join_cond = " AND ".join(f"target.{k} = source.{k}" for k in pk)
    upserts.createOrReplaceTempView(src)
    merge_sql = f"""
        MERGE INTO {trg} AS target
        USING {src} AS source
        ON {join_cond}
        WHEN MATCHED THEN
          UPDATE SET *
        WHEN NOT MATCHED THEN
          INSERT *
         """
    try:
        spark.sql(merge_sql)
        spark.catalog.clearCache()
    except Exception as e:
        print(f"{e}")
        raise e
        return False
    else:
        return True
    
def deleted(delete,table,pk):
    delete = delete.localCheckpoint()
    src = f"source_{table}"
    trg = f"glue_catalog.silver.{table}"
    join_cond = " AND ".join(f"target.{k} = source.{k}" for k in pk)
    delete.createOrReplaceTempView(src)
    merge_sql = f"""
        MERGE INTO {trg} AS target
        USING {src} AS source
        ON {join_cond}
        WHEN MATCHED THEN DELETE
         """
    try:
        spark.sql(merge_sql)
        spark.catalog.clearCache()
    except Exception as e:
        print(f"{e}")
        raise e
        return False
    else:
        return True

def db_log_put(max_ts,table,result,run_id,run_started_at):
    db_table.put_item(Item={
        "pipeline": table,                 
        "last_loaded_time": max_ts,
        "run_at": run_started_at,
        "job_name": args['JOB_NAME'],
        "run_id": run_id,
        "result": result
    })
    
def main():
    run_id = str(uuid.uuid4())
    run_started_at = datetime.now(timezone.utc).isoformat()
    for table in table_index:
        keys = TABLES[table]["keys"]  
        df1, max_ts=  reading(table)
        if df1.isEmpty():
            break
       
        upserts, deletes = cleaning(df1)
        validate(upserts,table)
        validate(deletes,table)
        upserts = dq(upserts,table)
        deletes = dq(deletes,table)
        if upserts or deletes:
            up = update(upserts,table,keys)
            de = deleted(deletes,table,keys)
        if up and de:
            result='True'
            db_log_put(max_ts,table,result,run_id,run_started_at)
        else:
            result='False'
            db_log_put(max_ts,table,result,run_id,run_started_at)

if __name__ == "__main__":
    main()
    job.commit()
