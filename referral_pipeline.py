# Import libraries
import pandas as pd
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, upper, initcap, to_timestamp, month
from pyspark.sql.types import BooleanType

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Springer Referral Pipeline") \
    .getOrCreate()

# ----------------------------
# 1. Load Data
# ----------------------------
# PySpark example


spark = SparkSession.builder.appName("SpringerReferralPipeline").getOrCreate()

# Load CSVs
lead_logs = spark.read.csv("lead_log.csv", header=True, inferSchema=True)
paid_transactions = spark.read.csv("paid_transctions.csv", header=True, inferSchema=True)
referral_rewards = spark.read.csv("referral_rewards.csv", header=True, inferSchema=True)
user_logs = spark.read.csv("user_logs.csv", header=True, inferSchema=True)
user_referral_logs = spark.read.csv("user_referrals_log.csv", header=True, inferSchema=True)
user_referral_statuses = spark.read.csv("user_referral_statuses.csv", header=True, inferSchema=True)
user_status = spark.read.csv("user_referrals.csv", header=True, inferSchema=True)  # optional

# Example: convert timestamps
paid_transactions = paid_transactions.withColumn("transaction_at", to_timestamp(col("transaction_at")))
lead_logs = lead_logs.withColumn("created_at", to_timestamp(col("created_at")))


# ----------------------------
# 2. Data Cleaning
# ----------------------------
# Handle nulls and adjust types
user_referrals = user_referrals.na.fill({"referee_name": "Unknown", "referee_phone": "Unknown"})
user_logs = user_logs.na.fill({"homeclub": "Unknown"})
# Convert timestamps to proper datetime
for df in [user_referrals, user_referral_logs, paid_transactions]:
    df = df.withColumn("referral_at", to_timestamp(col("referral_at")))

# ----------------------------
# 3. Data Processing
# ----------------------------
# Join tables to enrich referral data
df = user_referrals.join(user_logs, user_referrals.referrer_id == user_logs.user_id, "left") \
                   .join(user_referral_statuses, user_referrals.user_referral_status_id == user_referral_statuses.id, "left") \
                   .join(referral_rewards, user_referrals.referral_reward_id == referral_rewards.id, "left") \
                   .join(user_referral_logs, user_referrals.referral_id == user_referral_logs.user_referral_id, "left") \
                   .join(paid_transactions, user_referrals.transaction_id == paid_transactions.transaction_id, "left") \
                   .join(lead_logs, user_referrals.referral_source == lit("Lead"), "left")

# Remove duplicates
df = df.dropDuplicates(["referral_id"])

# Apply string formatting
df = df.withColumn("referrer_name", initcap(col("referrer_name")))

# Determine referral_source_category
df = df.withColumn(
    "referral_source_category",
    when(col("referral_source") == "User Sign Up", "Online")
    .when(col("referral_source") == "Draft Transaction", "Offline")
    .when(col("referral_source") == "Lead", col("source_category"))
)

# ----------------------------
# 4. Business Logic: Fraud Detection
# ----------------------------
df = df.withColumn("is_business_logic_valid", when(
    ((col("reward_value") > 0) & (col("description") == "Berhasil") & (col("transaction_id").isNotNull())
     & (col("transaction_status") == "PAID") & (col("transaction_type") == "NEW")
     & (month(col("transaction_at")) == month(col("referral_at")))
     & (col("membership_expired_date").isNotNull()) & (col("is_deleted") == 0)
     & (col("is_reward_granted") == True)),
    True
).otherwise(False).cast(BooleanType()))

# ----------------------------
# 5. Output
# ----------------------------
df.select(
    "referral_id", "referral_source", "referral_source_category", "referral_at",
    "referrer_id", "referrer_name", "referrer_phone", "referrer_homeclub",
    "referee_id", "referee_name", "referee_phone", "description", "transaction_id",
    "transaction_status", "transaction_at", "transaction_location", "transaction_type",
    "updated_at", "reward_granted_at", "is_business_logic_valid"
).coalesce(1).write.csv("output/referral_report.csv", header=True, mode="overwrite")

# Stop Spark session
spark.stop()
