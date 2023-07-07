
# Welcome to Analysing Wildfire Data Using Chained Hadoop MapReduce JobsTutorial

The main aim of this project is to use Chained Hadoop MapReduce jobs to analyse historical weather and wildfire activities data in Australia. We explore the impact of temperature on the strength of wildfires and the extent of burnt areas. By leveraging the power of Hadoop MapReduce, we can efficiently process large-scale datasets and gain insights into this critical issue.

## Data and Research Question
Wildfires are uncontrollable fires that occur in green vegetation and wild areas, such as forests and farms. They have been affecting green areas worldwide for many years, causing significant harm to humans, trees, and animals. This project focuses on analyzing historical weather and wildfire activities data collected in Australia between 2005 and 2021. 

### Dataset
The project utilizes two datasets from the IBM wildfire data repository (IBM, 2022):

**Historical Wildfires:** This dataset contains estimated measures for wildfire activities. The data was collected and processed by NASA's Earth Science Data and Information System (ESDIS) using satellite data. Each record represents a wildfire event, labeled by date and aggregated to a daily level. The dataset includes variables such as fire area and fire brightness.

**Historical Weather:** This dataset consists of measures collected from hourly ERAS climate reanalysis and processed using IBM PAIRS Geoscope. The data is aggregated to a daily level for each region and includes weather conditions such as temperature, wind speed, radiation, and humidity.

Both datasets cover seven regions in Australia: New South Wales (NSW), Northern Territory (NT), Queensland (QL), South Australia (SA), Tasmania (TA), Victoria (VI), and Western Australia (WA).

## Methodology
By studying the factors that contribute to the initiation, spread, and intensity of wildfires, we aim to answer the following research question:
<ul>
<li>Do higher temperatures make wildfires stronger and cause larger burnt areas in any particular region?</li>
</ul>.

To answer this question, we need to:
<ul>
  <li> Find the correlation between the maximum temperature and the burnt area, and the correlation between the maximum temperature and the fire brightness (this is one of the measurements to determine the fire strength). </li>
<li> See how the fire strength and burnt area change with time to determine if they increase during the times when the temperatures are the highest. </li>
</ul>


## MapReduce Design and Implementation
 The design of the project consists of four chained MapReduce jobs as is shown in figure <a href="#Project design">Figure 1</a>. The first two jobs are multi-step MapReduce jobs that work in parallel to process the two data files separately. Once the first two jobs are completed, a third dependent MapReduce job is triggered. The main purpose of this job is to join the outputs of the first two jobs and emit a single data file. Subsequently, when the third job finishes, a fourth dependent job begins, which focuses on finding Pearson's Correlation Coefficients between the numerical variables. 

<a name="Project design">![Project design](../assets/Capture.PNG) </a>

For The full tutorial go to [Wiki page](https://github.com/Dima-Ramadan/Analysing-Wildfire-Data_Hadoop.wiki.git)

### Job 1 and Job 2: Multi-step MapReduce Jobs
The first two jobs are designed to process the Historical Weather and Historical Wildfire data files separately. Each job consists of multiple steps executed in a sequential manner. These steps involve filtering the data, extracting relevant variables, and performing calculations. The output of these jobs serves as input for the subsequent stages.

#### Historical Weather Processing - First Job
In the first job of processing the historical weather data, the focus is on the Temperature parameter. To achieve this, the parameter values are filtered to include only temperature. Additionally, the effect of temperature on wildfires is studied for each region individually, necessitating another filter based on the region. However, the parameter filter remains fixed as temperature in the mapper class, while the region filter is determined by the user input in args[5], representing one of the seven Australian regions in the data.

The first mapper in Job 1 includes the filtering stage and extracts the other variables of interest, namely the date and the maximum temperature. The mapper emits the region as a Text key and (date, max.temperature) as a Text value.

The output of the first mapper is then taken as input for the second mapper. It is important to note that this is a second mapper, not a reducer, which means the records in the file are read row by row, similar to a text file, with variables separated by tabs and commas. This mapper modifies the date by extracting the year and month, sets (date, location) as a Text key, and converts the maximum temperature to a DoubleWritable value. During the shuffle and sort phase, the temperatures (values) for each month in every year (keys) are grouped together and allocated to the same reducer. This arrangement facilitates the computation of the mean temperature for each year-month combination.

In each reducer, the input consists of a Text key representing a certain month in a specific year, and a DoubleWritable array containing all the recorded temperatures for that month. The reducer iterates through the array, sums all the values, and calculates the average by dividing the sum by the count of temperature records in that month (array size). Consequently, the average temperature for each month is obtained. The reducer emits the same input Text key (date[YYYY-mm], location) and a DoubleWritable value representing the mean maximum temperature.

The chaining of mappers and reducers within the first job is controlled by the driver class. Default settings for the mapper and reducer functions are overridden, and ChainMapper.addMapper() and ChainReducer.setReducer() methods are employed to determine the execution order, input, and output for each step in the job.

Please refer to the driver class for the first MapReduce job for more details on the settings and configuration.

For a more comprehensive understanding, please see the commented Java codes for the first multi-step job. The structure of inputs and outputs within the job is described in Table 3.