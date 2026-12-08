import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from glue_module.cleaning.config import TABLES
from glue_module.cleaning.transform import clean_table
from glue_module.validate.validate import validate_columns
from glue_module.validate.config import EXPECTED_COLUMNS
from glue_module.dq.config import build_ruleset
from pyspark.sql import DataFrame, functions as F
from awsglue.dynamicframe import DynamicFrame
from awsgluedq.transforms import EvaluateDataQuality

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME','target_bucket'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)
dq_cols = ["DataQualityRulesPass", "DataQualityRulesFail",
           "DataQualityRulesSkip", "DataQualityEvaluationResult"]

def reading(source: str)-> DataFrame:
    df = spark.read.parquet(source)
    return df
def writing(df: DataFrame,target: str,database: str,qurantine: DataFrame,table: str):
    df.writeTo(database).tableProperty("location", target).tableProperty("write.parquet.compression-codec", "snappy").using("iceberg").createOrReplace()
    qurantine.write.mode("overwrite").parquet(
    f"s3://{args['target_bucket']}/qurantine/{table}/")
 
def  dq(df: DataFrame,table: str):    
    ruleset = build_ruleset(table)
    df_dyf = DynamicFrame.fromDF(df,glueContext,'df_dyf') 
    dq = EvaluateDataQuality().process_rows(
        frame=df_dyf,   
        ruleset=ruleset,    
        publishing_options={        
            "dataQualityEvaluationContext": f"{table}_dyf",        
            "enableDataQualityCloudWatchMetrics": False,       
            "enableDataQualityResultsPublishing": True,    },   
            additional_options={"performanceTuning.caching": "CACHE_NOTHING"},    )    
    rows = dq["rowLevelOutcomes"].toDF()    
    valid_df = rows.filter("dataQualityEvaluationResult = 'Passed'")    
    qurantine = rows.filter("dataQualityEvaluationResult = 'Failed'")
    valid_df = valid_df.drop(*dq_cols)
    return valid_df, qurantine
    
def main():
    failed = []
    for table, rules in TABLES.items() :
        try:
            expected = EXPECTED_COLUMNS[table]
            source= f"s3://cdc-s3-bronze/intial/{table}"
            df = reading(source)
            cleaned = clean_table(df, rules)
            validate_columns(cleaned,expected,table)
            target = f"s3://{args['target_bucket']}/sales/{table}/"
            database = f"glue_catalog.silver.{table}"
            valid_df, qurantine = dq(cleaned,table)
            writing(valid_df,target,database,qurantine,table)
        except Exception as e:
            print(f"FAILED {table}: {e}")
            failed.append(f"{table} : {e}")


    if failed:
        raise RuntimeError(f"Tables failed: {failed}")
    


if __name__ == "__main__":
    main()
    job.commit()


    
    



