
# Welcome to Analysing Wildfire Data Using Chained Hadoop MapReduce Jobs Tutorial

The main aim of this project is to use Chained Hadoop MapReduce jobs to analyse historical weather and wildfire activities data in Australia. We explore the impact of temperature on the strength of wildfires and the extent of burnt areas. By leveraging the power of Hadoop MapReduce, we can efficiently process large-scale datasets and gain insights into this critical issue.

## Data and Research Question
Wildfires are uncontrollable fires that occur in green vegetation and wild areas, such as forests and farms. They have been affecting green areas worldwide for many years, causing significant harm to humans, trees, and animals. This project focuses on analysing historical weather and wildfire activities data collected in Australia between 2005 and 2021. 

### Dataset
The project utilises two datasets from the IBM wildfire data repository. [Predicting wildfires with weather forecast data url: [(https://developer.ibm.com/exchanges/data/all/spot-challenge-wildfires/)](https://developer.ibm.com/exchanges/data/all/spot-challenge-wildfires/) .]

**Historical Wildfires:** This dataset contains estimated measures for wildfire activities. The data was collected and processed by NASA's Earth Science Data and Information System (ESDIS) using satellite data. Each record represents a wildfire event, labelled by date and aggregated to a daily level. The dataset includes variables such as fire area and fire brightness.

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
 The design of the project consists of four chained MapReduce jobs as is shown in figure <a href="#Project design">Figure 1</a>. The first two jobs are `multi-step` MapReduce jobs that work in parallel to process the two data files separately. Once the first two jobs are completed, a third _dependent_ `MultiInputs` MapReduce job is triggered. The main purpose of this job is to join the outputs of the first two jobs and emit a single data file. When the third job finishes, a fourth _dependent_ job begins, which focuses on finding Pearson's Correlation Coefficients between the numerical variables. 

<img src="https://github.com/Dima-Ramadan/Analysing-Wildfire-Data_Hadoop/assets/69980464/b2fed95d-56d0-423b-9270-2b71cfbb6b23" width="800" height = 600>

## Full Project Design
In this project, we have implemented a series of four chained MapReduce jobs to analyse the historical weather and wildfire data. The execution order and dependencies of these jobs are controlled by `JobControl'.

Each individual `multi-step` job consists of multiple mappers and a reducer. The execution order of the mappers and reducer within a job follows the order specified in the code. The chaining of mappers and reducers is managed using `ChainMapper` and `ChainReducer`, ensuring that the data flows seamlessly through each step of the job.

To combine the data files, we utilise the `MultipleInputs` functionality, which allows us to pass multiple inputs to the MapReduce job. This enables us to merge the outputs of the previous jobs and process them together in subsequent steps.

### Job 1 and Job 2: Multi-step MapReduce Jobs
The first two jobs are designed to process the Historical Weather and Historical Wildfire data files separately. Each job consists of multiple steps executed in a sequential manner. These steps involve filtering the data, extracting relevant variables, and performing calculations. The output of these jobs serves as input for the subsequent stages.


#### Historical Weather Processing - First Job
In the first job of processing the historical weather data, the focus is on the Temperature parameter. To achieve this, the parameter values are filtered to include only temperature. Additionally, the effect of temperature on wildfires is studied for each region individually, necessitating another filter based on the region. The temperature filter will remains fixed in the mapper class, while the region filter is determined by the user input in args[5], representing one of the seven Australian regions in the data.

The first mapper in Job 1 (_WeatherLocationFilterMappaer.java_) includes the filtering stage and extracts the other variables of interest, namely the date and the maximum temperature _max()_. The mapper emits the _region_ as a _Text_ **key** and _(date, max.temperature_) as a _Text_ **value**.

The output of the first mapper is then taken as input for the second mapper (_WeatherDateMapper.java_). It is important to note that this is a second mapper, not a reducer, which means the records in the file are read row by row, similar to a text file, with variables separated by tabs and commas. This mapper modifies the date by extracting the year and month, and sets (_date, location_) as a _Text_ **key**, and converts the _max.temperature_ to a `DoubleWritable` **value**. During the shuffle and sort phase, the temperatures (**values**) for each month in every year (**keys**) are grouped together and allocated to the same reducer. This arrangement facilitates the computation of the mean temperature for each year-month combination.

The input for the reducer(_WeatherReducer.java_), the input consists of a _Text_ **key** representing a certain month in a specific year, and a `DoubleWritable` _array_ containing all the recorded temperatures for that month. The reducer iterates through the array, sums all the values, and calculates the average by dividing the sum by the count of temperature records in that month (array size). Consequently, the average temperature for each month is obtained. The reducer emits the same input _Text_ **key** (date[YYYY-mm], location) and a `DoubleWritable` **value** representing the mean maximum temperature.

The chaining of mappers and reducers within the first job is controlled by the **driver class** in (_driver.java_). Default settings for the mapper and reducer functions are overridden, and `ChainMapper.addMapper()` and `ChainReducer.setReducer()` methods are employed to determine the execution order, input, and output for each step in the job.


_For a more comprehensive understanding, please see the commented Java codes for the first multi-step job. The structure of inputs and outputs within the job is described in the table below._

| Stage| Input | Input Type | Output | Output Type |
| --- | --- | --- | --- | --- |
| Mapper1 <br /> Filters(region and Temp) | Data set and Row number | K: LongWritable <br /> V: Text | Region, (Date,MaxTemp) <br /> Eg: NSW, (2005-01-13, 5.03 ) | K: Text <br /> V: Text | 
| Mapper2 <br /> Reformat the date | Region, (Date,MaxTemp) <br /> Region,(YYYY-mm-dd, Temp)  | K: Text <br /> V:Text | (Date,Region),MaxTemp <br /> (YYYY-mm, \%S), 0.0 | K:Text <br /> V:DoubleWritable | 
| Reducer <br /> Finds the mean of MaxTemp for each year-month | (YYYY-mm,Region) and list of  MaxTemp values for each day of the month in Key | K: Text <br /> V: DoubleWritable | (YYYY-mm), mean(MaxTemp) for the values in the input list | K:Text <br /> V:DoubleWritable | 

#### Historical Wildfire Processing- Second Job
The second MapReduce job is dedicated to processing the Historical wildfire data. Our objective is to extract the Estimated fire area and Mean estimated fire brightness variables from the data file, along with the Date and Region information.

The processing steps for the HistoricalWildfire dataset are identical to those of the first job. However, in this case, we need to calculate the mean values for two variables instead of one: the fire area and fire brightness. Additionally, the region filtering in the first mapper will take the same region specified in the command line input, which corresponds to the same region used in the first MapReduce job (fifth argument). 

_The commented Java codes for the second multi-step job can be found in (HistoricalFiresMapper.java, HistoricalFiresDateMapper.java and HistoricalWildFiresReducer.java)_

To manage the chaining of mappers and reducer, we rely on the driver class, which controls the execution flow. This is similar to the approach discussed earlier. Detailed information regarding the inputs and outputs formats for each stage of this second multi-step MapReduce job can be found in the table below.

| Stage| Input | Input Type | Output | Output Type |
| --- | --- | --- | --- | --- |
| Mapper1 <br /> Filters the region | Data set and Row number | K: LongWritable <br /> V: Text | Region, (Date,FireArea,FireBrightness) <br /> Eg: NSW, ((01/13/2005, 5.03, 300.1) | K: Text <br /> V: Text | 
| Mapper2 <br /> Reformat the date | Region, (Date, Area, FireBrightness) <br /> Region,(mm-dd-YYYY, 0.0, 0.0)  | K: Text <br /> V:Text | (Date,Region),(Area, FireBrightness) <br /> [(YYYY-mm, \%S), (0.0, 0.0) | K:Text <br /> V: Text | 
| Reducer <br /> Finds the mean of FireArea and FireBrightness for each year-month | (YYYY-mm, Region) and list of  Text tuples (Area, Brightness) values for each day of the month in Key | K: Text <br /> V: Text | (YYYY-mm), mean(Area, Brightness) for the values in the input list | K:Text <br /> V: Text |

### Joining Data - Third Job

Once we have processed each data file individually, the next step is to combine them to examine the relationship between their variables. This is achieved through the third MapReduce job, referred to as the "**Joining**" job. In this job, the `MultipleInputs.addInputPath()` method in the driver class enables access to multiple inputs for the MapReduce job.

It is important to note that while the previous two jobs run concurrently (simultaneously), the **Joining** job operates in a sequential manner. This sequential execution is enforced by setting dependencies in the `JobControl` within the driver class, ensuring that the Joining job runs after job1 and job2 have completed.

The Joining job starts by running two mappers in parallel. The purpose of these mappers is to label the values from the outputs of the previous MapReduce jobs. The first mapper labels the values from the **"weather"** job output by adding "**T:**" at the beginning. On the other hand, the second mapper labels the values from the "**HistoricalFires**" job output by adding **"F:"** at the start of each value. This labelling process is crucial for ensuring that the variables are joined in the same order consistently. For example, (Temperature, Area, Fire Brightness) will always have the same order for each merged value.

It is worth noting that the input for each mapper is treated as a text file, read row by row, with the inputs separated by some character. In this case, the input is obtained from another MapReduce output, where the keys and values are separated by _tabs_. However, after splitting on the tab, we can handle the inputs as usual, with values separated by commas.

During the sorting and shuffling phase, the output values from each mapper are grouped based on the common key. For example: <br />
If mapper1 (_histo_Wildfire_join.java_) emits → [(2005-01, NSW), T:30.2] <br />
and mapper2 (_Join_weather_mappr.java_) emits → [(2005-01, NSW), F:8.5, 301.7] <br />
Then in sorting and shuffling it becomes → [(2005-01,NSW), {(T:30.2), (F:8.5, 301.7)}] <br />

The reducer waits for the results from the two mappers before commencing its functionality. The main task of the reducer is to iterate through the values for each key. If the value starts with "T:", the reducer places it on the left side of the values and if the value starts with "F:", it allocates it to the right. This approach ensures that the values for each variable always have the same index on the same line. Referring back to the previous example: <br /> 
the reducer (_JoiningReducer.java_) emits [(2005-01, NSW), (30.2, 8.5, 301.7)]. <br />
 Thus, the emitted value consistently follows the format (Temp, Area, Brightness), which is essential for consistency and further processing.

Throughout the entire process, the Region information is retained in the data to facilitate better referencing based on the user's choice. However, it could have been removed in the first job if desired. The following table represents the structure of inputs and outputs for the mappers and reducers in the third job. The output of this reducer serves as the initial output of interest for answering the research question. The output directory can be determined by the fourth argument entered during the execution.

| Stage| Input | Input Type | Output | Output Type |
| --- | --- | --- | --- | --- |
| Mapper1 <br /> Labels values with (T:) | Data file and Row number | K: LongWritable <br /> V: Text | [(Date,Region), T:AvgTemp] | K: Text <br /> V: Text | 
| Mapper2 <br /> Labels values with (F:) | Data file and Row number  | K: LongWritable <br /> V:Text | [(Date,Region), (F:AvgTemp, AvgBrightness]] | K:Text <br /> V: Text | 
| Reducer <br /> Joins the mappers output by common key | key is (date,region) and the values are list of Text tuples labelled by the data source ("F:area,brightness", "T:Temp") | K: Text <br /> V: Text | (Date,Region), (Temp,Area,Brightness) | K:Text <br /> V: Text |


### Pearson’s Correlation Coefficients - Fourth Job
The purpose of the fourth MapReduce job is to calculate the Pearson correlation coefficient, which measures the linear dependency between two features. The coefficient ranges from 1 to -1, indicating the strength and direction of the linear relationship. A coefficient closer to +1 signifies a strong positive linear relationship, while a coefficient closer to -1 indicates a strong negative linear relationship. A coefficient near 0 suggests no linear dependency between the variables.

The reason for performing this MapReduce job is to determine if the wildfire strength (fire brightness and fire area) is linearly dependent on the weather temperature. The Pearson correlation coefficient between two variables (x and y) can be calculated using the following equation:

$$r = \frac{\sum(x_i - \bar x )(y_i - \bar y )}{\sqrt{(\sum(x^2 - \bar x)^2 (\sum(y_i - \bar y)^2}}$$ 

where r is Pearson's correlation coefficient.

and the equation can be written as, <br />
 $$r = \frac{\sum xy - \frac{\sum x \sum y}{n}}{\sqrt{\sum(x^2 - \frac{(\sum x)^2}{n} (\sum(y^2 - \frac{(\sum y)^2}{n}}}$$

where, 
$$\bar x = \frac{\sum x}{n}$$
and
$$\bar y = \frac{\sum y}{n}$$

To calculate the correlation coefficient in hadoop mapreduce, the second equation is used. he approach involves breaking down the equation into smaller parts such as, $\sum xy$ ,  $\frac{(\sum x)^2 }{n}$, $\frac{\sum x \sum y}{n} $. After that, the results of all part are aggregated together like a puzzle. This process happens in the _reducer_. Since the correlation calculation only requires the numerical values from the previous job output, the date and location information is disregarded.

Based on the previous MapReduce job output, which consisted of (Temperature, Area, Fire Brightness), we aim to calculate three correlation coefficients:
The correlation coefficients we want to calculate are between: <br /> 
(Temperature and Area), (Temperature and Fire brightness) and  (Area and Fire Brightness). Now, if we expressed the coefficients that we need in terms of the values' _indices_ in each row that would be like: 

(Temperature,Area) $\rightarrow$ {(0,1)}. <br />
(Temperature,Fire Brightness) $\rightarrow$ {(0,2)} <br />
(Area,Fire Brightness) $\rightarrow ${(1,2)} <br />

where,

0: Temperature index in each row, <br />

1: Area index in each row, <br />

2: Fire Brightness index in each row <br />

Next, let's discuss the mapper's role in this process (_PearsoCorrMApper.java_). The primary task of the mapper is to read each line of data and return a key that contains the  indices for each pair of variables along with a value that had the real measurements at these indices. During the sorting and shuffling phase, all pairs with the same indices will be grouped together. Let's consider a simple example to illustrate this process:

Assume we have the following table: 


 row index | Temp | Area | Brightness 
 --- | --- | --- | --- 
1 | 30.2| 20.5| 150.8
2 | 25.1| 40 | 120
3 | 27 | 10 | 400

Then, the mapper's output for the first row will be: <br />
K: (0,1) $\rightarrow$ V: {(30.2, 20.5)} <br />
K: (0,2) $\rightarrow$ V: {(30.2, 150.8)}  <br />
K: (1, 2) $\rightarrow$ V: {(20.5, 150.8)} <br />

 And, the mapper output for the second row will be: <br />
K: (0,1) $\rightarrow$ V: {(25.1, 40)} <br />
K: (0,2) $\rightarrow$ V: {(25.1, 120)} <br />
K: (1, 2) $\rightarrow$ V: {(40, 120 )} <br />

and for the third row: <br />
K: (0,1) $\rightarrow$ V: {(27, 10)} <br />
K: (0,2) $\rightarrow$ V: {(27, 400)} <br />
K: (1, 2) $\rightarrow$ V: {(10, 400)} <br />

During the sorting and shuffling phase, pairs with the same indices will be grouped together, resulting in the following intermediate output: <br />
K: (0,1) $\rightarrow$ V: {\{(27, 10), (30.2, 20.5), (25.1, 40)\}} <br />
K: (0,2)  $\rightarrow$ V: {\{(30.2, 150.8),(25.1, 120),(27, 400)\}} <br />
K: (1,2)  $\rightarrow$ V: {\{(20.5, 150.8),(40, 120 ),(10, 400)\}} <br />

This grouping allows the reducer (_PearsonCorrReducer.java_) to process each group of values for the same pair of indices, enabling the calculation of correlation coefficients. The table below shows the structure of the inputs and outputs for the job.

| Stage| Input | Input Type | Output | Output Type |
| --- | --- | --- | --- | --- |
| Mapper1 <br /> index the the pairs for each correlation coefficient | Data file and Row number | K: LongWritable <br /> V: Text | the keys are the indices pairs for each two variables and the values are the measurements in those indices  | K: Text <br /> V: Text | 
| Reducer <br /> finds Pearson's corr coefficients (r) | [(index1,index2), (value1, value2)] <br />  K: (i,j) <br /> V: (x,y) | K: Text <br /> V: Text | The index as a key and the correlation between every two variables. | K:Text <br /> V: DoubleWritable |

### Driver Class
In the driver class, which is responsible for controlling the execution flow of the `MapReduce` jobs, the chaining of jobs and their execution are handled. This section focuses on the code snippets for chaining the jobs and running them.

Firstly, the driver class checks the number of arguments provided in the command prompt. In this project, it expects six arguments: the driver class itself (wildFire), the input path for the historical weather text file, the input path for the historical wildfires text file, the output directory for the _Joining_ job output, the output directory for the _correlation_ output, and the selected _region_ (case insensitive) in Australia (NSW, NT, QL, SA, TA, VI, or WA). The command prompt instructions are shown in the next figure.

<img src="https://github.com/Dima-Ramadan/Analysing-Wildfire-Data_Hadoop/assets/69980464/739a5460-5c03-42dc-a2f6-52a083e4ab6f" width="1000">

After that, the settings for each MapReduce job are declared as discussed in the earlier sections. Additionally, the settings for controlling the job chaining process are introduced. Each input for the MapReduce jobs is treated as a new text file, even if it is an output of a previous job. Therefore, all job inputs are of type `LongWritable`.

The dependencies between jobs are set using `ControlledJob()`. For example, job3 depends on job1 and job2, so it will not start until job1 and job2 finish their execution. The dependencies are passed as an ArrayList to the method, even if there is only one dependency. If there are no dependencies, the `ArrayList` is replaced with `null`. The chaining process itself is controlled by `JobControl`, where a `JobControl` instance is initialized for the chaining process. In this case, there is one process that controls all jobs, named _"wildFire MRJobs"_. All the `ControlledJobs` are added to the `JobControl`.

To run the chained jobs, `Thread()` is used. It starts the defined `JobContro`l and continuously checks if all the jobs have been executed. Once all the jobs have finished, the code exits. The code snippet bellow shows the libraries used in the driver class.

<img src="https://github.com/Dima-Ramadan/Analysing-Wildfire-Data_Hadoop/assets/69980464/c2b7f321-eaea-4bad-bbb5-df415cd4b75d" width="700">

 and the next code shows the Java code snippets for `JobControl()` and `Thread()` (for more detailed code you can refer to the code files). 

<img src="https://github.com/Dima-Ramadan/Analysing-Wildfire-Data_Hadoop/assets/69980464/1e6c8277-f7ea-42f9-aa00-aca17c762c09" width="700">

## Reflection:

In this tutorial, we have successfully implemented a series of four chained MapReduce jobs to analyse wildfire data and its relationship with weather conditions. By breaking down the problem into smaller tasks and chaining them together, we have achieved several advantages in terms of manageability and performance.

Dividing the problem into smaller sub-problems allowed us to focus on specific tasks in each job, making development and debugging easier. Moreover, by keeping the output of mappers in memory instead of storing it on disk, we reduced disk I/O operations, leading to improved efficiency.

However, it is essential to be mindful of memory usage, especially when working with large datasets. As the size of mapper outputs can become substantial, proper memory management becomes crucial to ensure smooth execution.

Looking ahead, for those interested in more advanced tasks, an exciting avenue to explore is utilising the entire wildfire dataset and modifying the code to analyse all available weather conditions. This expanded analysis would provide a more comprehensive understanding of the relationship between weather conditions and wildfires, offering valuable insights for further research.

