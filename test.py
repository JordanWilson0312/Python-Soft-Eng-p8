import pytest
import pandas as pd
from pyspark.sql import SparkSession, DataFrame
from data_loader import Loader
#from validate import Validator
from analysis import (analyze_data, analyze_by_location, analyze_high_wind,humidity_summary)

@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("WeatherTests").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()

@pytest.fixture
def sample_df(spark):
    """Sample weather pyspark dataframe for testing"""
    pdf = pd.DataFrame({
        "Location": ["A", "A", "B", "B", "B"],
        "MinTemp": [10, 12, 8, 9, 11],
        "MaxTemp": [20, 25, 30, 22, float("nan")],
        "Rainfall": [0, 5, 10, 0, 2],
        "WindGustSpeed": [40, 70, 55, 80, 30],
        "Humidity9am": [80, 70, 90, 60, 75],
        "Humidity3pm": [50, 40, 60, 30, 55],
        "RainToday": ["No", "Yes", "Yes", "No", "No"]})
    return spark.createDataFrame(pdf)

def test_loader_gives_df(monkeypatch, spark):
    """Test that load_file is giving a pyspark dataframe"""
    monkeypatch.setattr("builtins.input",lambda _: "/content/Weather Training Data.csv",)
    df = Loader(spark).load_file()
    assert isinstance(df, DataFrame)

'''def test_validate_iterator(capsys, sample_df):  #deprecated
    """Test if the iterator is actually iterating through a test df""" 
    v = Validator() 
    i = DFIterator(sample_df) 
    v.validate_iterator(i) 
    captured = capsys.readouterr() #read the output given by validate_iterator 
    assert "A" in captured.out #First row Location
    assert "No" in captured.out #Last row RainToday

def test_validate_generator(capsys, sample_df): #deprecated
    """Test if the generator is actually yielding rows from a test df""" 
    v = Validator() 
    g = Loader() 
    v.validate_generator(g.df_generator(sample_df)) 
    captured = capsys.readouterr() #read the output given by validate_iterator 
    assert "A" in captured.out #First row Location
    assert "No" in captured.out #Last row RainToday

def test_row_count(sample_df): #deprecated
    """Test that validator is getting the right number of rows"""
    v = Validator()
    assert v.row_count(sample_df) == 5'''

def test_analyze_data_returns_tuple(sample_df):
    """test that analyze_data is giving a tuple"""
    result = analyze_data(sample_df)
    assert isinstance(result, tuple) #make sure it's a tuple
    assert len(result) == 2 #should be a 2-tuple

def test_analyze_by_location_single_locations(sample_df):
    """Test that analyze_by_location is giving a single row for each unique location"""
    result = analyze_by_location(sample_df)
    assert set(result["Location"].tolist()) == {"A", "B"} #2 unique locations, 2 rows only A and B

def test_analyze_high_wind_threshold(sample_df):
    """Test that analyze_high_wind(threshold=60) only returns rows with WindGustSpeed > 60."""
    result = analyze_high_wind(sample_df, threshold=60)
    assert len(result) == 2 #rows with 70 and 80

def test_humidity_summary_returns_float(sample_df):
    """Test that humidity summary is returning a float"""
    result = humidity_summary(sample_df)
    assert isinstance(result, float) #Check that it's a float

'''def test_analyze_parallel_matches_sequential(sample_df): #deprecated
    """Test that parallel analysis gives the same results as a sequential analysis"""
    (p_avg_rainy, p_avg_not_rainy), p_loc, p_wind, p_humidity = analyze_parallel(sample_df) #get the parallel analysis
    s_avg_rainy, s_avg_not_rainy = analyze_data(sample_df) #get the sequential analysis
    s_loc = analyze_by_location(sample_df)
    s_wind = analyze_high_wind(sample_df, threshold=60)
    s_humidity = humidity_summary(sample_df)
    assert p_avg_rainy == s_avg_rainy #check the parallel and sequential are the same
    assert p_avg_not_rainy == s_avg_not_rainy
    assert p_loc.reset_index(drop=True).equals(s_loc.reset_index(drop=True))
    assert len(p_wind) == len(s_wind)
    assert p_humidity == s_humidity'''