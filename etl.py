import os
os.environ["HADOOP_HOME"] = "C:/hadoop"
os.environ["PATH"] += os.pathsep + os.path.join("C:/hadoop", "bin")
os.environ["SPARK_LOCAL_DIRS"] = "C:/tmp/spark"
os.makedirs("C:/tmp/spark", exist_ok=True)
os.makedirs("output", exist_ok=True)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, count, when

spark = SparkSession.builder.appName("DiceGameETL").getOrCreate()

# Load data
sessions_df = spark.read.csv("data/user_play_session.csv", header=True, inferSchema=True)
user_registration_df = spark.read.csv("data/user_registration.csv", header=True, inferSchema=True)
payment_detail_df = spark.read.csv("data/user_payment_detail.csv", header=True, inferSchema=True)
channel_code_df = spark.read.csv("data/channel_code.csv", header=True, inferSchema=True)
plan_payment_frequency_df = spark.read.csv("data/plan_payment_frequency.csv", header=True, inferSchema=True)
plan_df = spark.read.csv("data/plan.csv", header=True, inferSchema=True)
status_code_df = spark.read.csv("data/status_code.csv", header=True, inferSchema=True)
user_plan_df = spark.read.csv("data/user_plan.csv", header=True, inferSchema=True)
user_df = spark.read.csv("data/user.csv", header=True, inferSchema=True)

########## Create Dimensions ############
dim_platform = channel_code_df.withColumnRenamed("play_session_channel_code", "platform_id") \
    .withColumnRenamed("english_description", "platform_name")

dim_status = status_code_df.withColumnRenamed("play_session_status_code", "status_id") \
    .withColumnRenamed("english_description", "status_name")

user_plan_with_cost = user_plan_df.join(plan_df, "plan_id", "left")

dim_plan = user_plan_with_cost.join(plan_payment_frequency_df, "payment_frequency_code", "left") \
    .select(
        "user_registration_id",
        "payment_detail_id",
        "plan_id",
        "payment_frequency_code",
        plan_payment_frequency_df.english_description.alias("payment_frequency_desc"),
        "cost_amount",
        "start_date",
        "end_date"
    )




#dim_plan = user_plan_df.join(plan_payment_frequency_df, "payment_frequency_code", "left") \
 #   .select("plan_id", "payment_frequency_code", "english_description", "cost_amount")
#user_df = user_registration_df.alias("u")
#dim_user = user_registration_df.join(user_df, "user_id", "left") \
 #   .select("user_id", "username", "u.email", "first_name", "last_name", "user_registration_id")

user_df = user_registration_df.alias("u")
dim_user = user_registration_df.alias("r") \
    .join(user_df, col("r.user_id") == col("u.user_id"), "left") \
    .select(
        col("r.user_id"),
        col("r.username"),
        col("u.email").alias("user_email"),
        col("r.first_name"),
        col("r.last_name"),
        col("r.user_registration_id")
    )


####### Creating Facts ########
from pyspark.sql.functions import col, unix_timestamp, sum as _sum, count as _count

fact_play_session = sessions_df \
    .withColumn("session_duration", unix_timestamp("end_datetime") - unix_timestamp("start_datetime")) \
    .withColumnRenamed("channel_code", "platform_id") \
    .withColumnRenamed("status_code", "status_id") \
    .select("play_session_id", "user_id", "platform_id", "status_id", "total_score", "session_duration")

fact_payments = user_plan_df.join(plan_df, "plan_id", "left") \
    .join(payment_detail_df, "payment_detail_id", "left") \
    .select("user_registration_id", "plan_id", "payment_detail_id", "start_date", "end_date")




######### Data warehousing #######
dim_platform.write.mode("overwrite").csv("output/dim_platform")
dim_status.write.mode("overwrite").csv("output/dim_status")
dim_plan.write.mode("overwrite").csv("output/dim_plan")
dim_user.write.mode("overwrite").csv("output/dim_user")
fact_play_session.write.mode("overwrite").csv("output/fact_play_session")
fact_payments.write.mode("overwrite").csv("output/fact_payments")


### Data Quality Test ####
def test_no_null_user_ids():
    assert fact_sessions.filter(col("user_id").isNull()).count() == 0

def test_positive_revenue():
    assert fact_sessions.filter(col("amount") < 0).count() == 0


### insights  ####
sessions_df.groupBy("platform").count().show()

user_df.groupBy("plan_type").count().show()

payment_detail_df.groupBy().agg(_sum("amount")).show()
