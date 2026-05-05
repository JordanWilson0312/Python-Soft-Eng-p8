import pandas as pd
import logging
from pyspark.sql import SparkSession, DataFrame

logger = logging.getLogger(__name__)

class Loader:
    """Data loader for reading a given .csv file into a pyspark dataframe object"""
    def __init__(self, spark):
        self.spark = spark
            
    def load_file(self):
        """loads a given .csv file and returns a pyspark dataframe"""
        file_path = input("Enter the file path of your dataset: ")
        logger.info(f"Loading file {file_path}")
        df = (self.spark.read.option("header", "true").option("inferSchema", "true").csv(file_path))
        logger.info("File loaded successfully")
        return df

    def df_generator(self, df): #deprecated
        """generator to iterate through a pandas df"""
        logger.info("Generator called")
        for _, row in df.iterrows(): #Iterate through the given df
            yield row #return the row on each iteration

class DFIterator(): #deprecated
    """Iterator class for a dataframe given by pandas"""
    def __init__(self, df):
        self.df = df #dataframe passed during creation
        self.index = 0 #Maintain internal state here
    
    def __iter__(self):
        return self
    
    def __next__(self):
        logger.info("Iterator called")
        if self.index >= len(self.df): #Check if we've reached the end of the dataframe
            raise StopIteration #If yes, stop iterating
        row = self.df.iloc[self.index] #If no, iterate to the next row
        self.index += 1 #Increase index by one for the next iteration cycle
        return row #return the row on each iteration