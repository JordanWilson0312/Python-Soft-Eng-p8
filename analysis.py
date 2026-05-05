from functools import reduce
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
import seaborn as sb
import matplotlib.pyplot as plt
import pandas as pd

def _safe_avg(values): #deprecated
    return reduce(lambda a, b: a + b, values) / len(values) if values else 0

def analyze_data(df):
    """gives average max temp on rainy vs not rainy days using pyspark aggregation"""
    result = df.groupBy("RainToday").agg(F.avg("MaxTemp").alias("AvgMaxTemp"))
    rows = {row["RainToday"]: row["AvgMaxTemp"] for row in result.collect()}
    avg_rainy = rows.get("Yes")
    avg_not_rainy = rows.get("No")
    return avg_rainy, avg_not_rainy

def analyze_by_location(df):
    """gives average max temp and total rain for each location using pyspark aggregation"""
    result = (df.groupBy("Location").agg(F.avg("MaxTemp").alias("AvgMaxTemp"), F.sum("Rainfall").alias("TotalRainfall"), F.sum(F.when(F.col("RainToday") == "Yes", 1).otherwise(0)).alias("RainyDays"),).orderBy(F.col("AvgMaxTemp").desc()))
    return result.toPandas()

def analyze_high_wind(df, threshold=60):
    """gives days where wind gust speed > threshold using pyspark filter"""
    return df.filter(F.col("WindGustSpeed").isNotNull() & (F.col("WindGustSpeed") > threshold)).toPandas()

def humidity_summary(df):
    """gives average drop in humidity between 9am and 3pm using pyspark"""
    result = (df.filter(F.col("Humidity9am").isNotNull() & F.col("Humidity3pm").isNotNull()).withColumn("Drop", F.col("Humidity9am") - F.col("Humidity3pm")).agg(F.avg("Drop").alias("AvgDrop")).collect()[0]["AvgDrop"])
    return float(result) if result is not None else 0.0

#Worker functions to run in parallel - deprecated
def _worker_analyze_data(df):
    return analyze_data(df)
 
def _worker_analyze_by_location(df):
    return analyze_by_location(df)
 
def _worker_analyze_high_wind(df):
    return analyze_high_wind(df, threshold=60)
 
def _worker_humidity_summary(df):
    return humidity_summary(df)
 
'''def analyze_parallel(df): #deprecated
    """Runs all four analysis functions in parallel"""
    workers = [_worker_analyze_data, _worker_analyze_by_location, _worker_analyze_high_wind, _worker_humidity_summary]
    with Pool(processes=len(workers)) as pool:
        async_results = [pool.apply_async(fn, (df,)) for fn in workers]
        results = [r.get() for r in async_results]
    return results'''

def plot_temp_distribution(df):
    """Histogram of max temp distribution"""
    pdf = df.select("MaxTemp").dropna().toPandas()
    fig, ax = plt.subplots(figsize=(8, 5))
    sb.histplot(pdf["MaxTemp"], kde=True, ax=ax, color="#2196F3")
    ax.set_title("Distribution of Maximum Temperature")
    ax.set_xlabel("Max Temp (°C)")
    plt.tight_layout()
    plt.show()

def plot_rain_vs_temp(df):
    """Box plot of max temp grouped by rain today"""
    pdf = df.select("RainToday", "MaxTemp").filter(F.col("RainToday").isin("Yes", "No")).dropna().toPandas()
    fig, ax = plt.subplots(figsize=(7, 5))
    sb.boxplot(data=pdf, x="RainToday", y="MaxTemp", hue="RainToday", legend=False, ax=ax, palette=["#FF7043", "#1565C0"])
    ax.set_title("Max Temperature vs Rain Today")
    plt.tight_layout()
    plt.show()

def plot_avg_temp_by_location(df):
    """Horizontal bar chart of average max temp per location (top 15)"""
    loc_stats = analyze_by_location(df).head(15)
    fig, ax = plt.subplots(figsize=(9, 6))
    sb.barplot(data=loc_stats, y="Location", x="AvgMaxTemp", hue="Location", legend=False, ax=ax, palette="YlOrRd", orient="h")
    ax.set_title("Average Max Temperature by Location (Top 15)")
    ax.set_xlabel("Avg Max Temp (°C)")
    plt.tight_layout()
    plt.show()

def plot_rainfall_vs_humidity(df):
    """Scatter plot of 3pm humidity vs rainfall, colored by rain today"""
    pdf = (df.select("Humidity3pm", "Rainfall", "RainToday").dropna().withColumn("Rainfall", F.least(F.col("Rainfall"), F.lit(50.0))).toPandas())
    fig, ax = plt.subplots(figsize=(8, 5))
    sb.scatterplot(data=pdf, x="Humidity3pm", y="Rainfall", hue="RainToday",alpha=0.4, ax=ax, palette={"Yes": "#1565C0", "No": "#FF7043"})
    ax.set_title("Afternoon Humidity vs Rainfall (capped at 50 mm)")
    plt.tight_layout()
    plt.show()

def plot_wind_gust_distribution(df):
    """KDE plot of wind speed on rainy vs not rainy days"""
    rainy = df.filter(F.col("RainToday") == "Yes").select("WindGustSpeed").dropna().toPandas()["WindGustSpeed"]
    not_rainy = df.filter(F.col("RainToday") == "No").select("WindGustSpeed").dropna().toPandas()["WindGustSpeed"]
    fig, ax = plt.subplots(figsize=(8, 5))
    sb.kdeplot(rainy, label="Rainy", fill=True, alpha=0.4, ax=ax, color="#1565C0")
    sb.kdeplot(not_rainy, label="Not Rainy", fill=True, alpha=0.4, ax=ax, color="#FF7043")
    ax.set_title("Wind Gust Speed Distribution: Rainy vs Not Rainy Days")
    ax.set_xlabel("Wind Gust Speed (km/h)")
    ax.legend()
    plt.tight_layout()
    plt.show()
