[readme.md](https://github.com/user-attachments/files/27383693/readme.md)
# Phase 8 reqs
To migrate this project over to a pyspark cluster I had to reconfigure the data_loader to give a pyspark dataframe rather than a pandas one,
I updated the analyze functions in analysis.py to work for pyspark rather than pandas, 
as well as the plot constructors to first turn the pyspark dataframe back into a pandas dataframe so that seaborn would work

# main.py
Asynchronously loads a file
Runs four analysis functions on the data in parallel
## Phase 8 changes
No changes

# validate.py
Contains Validator class
Validator has a single method, validate, which takes a dataframe object
validate prints the number of rows the dataframe has, prints a random row, then prints a summary of the dataframe
Also iterates and prints the first 2 rows of the dataframe using an iterator and a generator
## Phase 8 changes
Class is deprecated, will discard if not necessary for the next phase

# data_loader.py
Contains Loader and DFIterator classes
## Phase 8 changes
Changed how data_loader works to give a pyspark dataframe rather than a pandas one
Removed the async data loader as well since it is no longer necessary
## Loader class
Uses pandas to read through a file given through input
Can load a file sequentially or asynchronously using load_file or load_file_async
Returns a dataframe object
Also has a generator method to iterate through the dataframe
## DFIterator class
Iterator class for the dataframe
Has __next__ and __iter__ implemented properly to allow iteration of a given dataframe object
Class is deprecated, will discard if not necessary for the next phase

# analysis.py
Contains analysis functions and plot creation functions
## Phase 8 changes
Updated the analysis functions to analyze the data using pyspark methods
Parallel analysis functions are now deprecated
Updated the plot builders to convert the given pyspark dataframe back into a pandas one for seaborn
## _safe_avg
private helper function that gets the average of a list if its not empty, gives a safeguard against empty lists for reduce
## analyze_data
gives average max temp on rainy vs not rainy days using pyspark aggregation
## analyze_by_location
gives average max temp and total rain for each location using pyspark aggregation
## analyze_high_wind
gives days where wind gust speed > threshold using pyspark filter
## humidity_summary
gives average drop in humidity between 9am and 3pm using pyspark
## analyze_parallel
Runs the four analysis functions in parallel
deprecated, will discard if not necessary for the next phase
## plot_temp_distribution
Histogram of max temp distribution
## plot_rain_vs_temp
Box plot of max temp grouped by rain today
## plot_avg_temp_by_location
Horizontal bar chart of average max temp per location (top 15)
## plot_rainfall_vs_humidity
Scatter plot of 3pm humidity vs rain fall, colored by rain today
## plot_wind_gust_distribution
KDE plot of wind speed on rainy vs not rainy days

# test.py
Contains unit tests for the project
## Phase 8 changes
updated test_loader_gives_df to work with a pyspark dataframe
#### New test cases
none

# p8.ipynb
notebook for google colab

# How to run
Upload p8.ipynb notebook to google colab
Run each cell starting at the top

# Required packages
requires pandas
requires logging
requires pytest
requires Australia_Weather_Dataset for unit tests
requires seaborn
