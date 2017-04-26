# Spark SQL & Data Frames

This notebook will introduce Spark capabilities to deal with data in a structured way. Basically, everything turns around the concept of Data Frame and using SQL language to query them. We will see how the data frame abstraction, very popular in other data analytics ecosystems (e.g. R and Python/Pandas), it is very powerful when performing exploratory data analysis. In fact, it is very easy to express data queries when used together with the SQL language. Moreover, Spark distributes this column-based data structure transparently, in order to make the querying process as efficient as possible.

## Getting the data and creating the RDD

```
%livy.pyspark

path = "/tmp/CarData.csv"
car_data = sc.textFile(path)  
```

## Inferring the schema

With a SQLContext, we are ready to create a DataFrame from our existing RDD. But first we need to tell Spark SQL the schema in our data.

Spark SQL can convert an RDD of Row objects to a DataFrame. Rows are constructed by passing a list of key/value pairs as kwargs to the Row class. The keys define the column names, and the types are inferred by looking at the first row. Therefore, it is important that there is no missing data in the first row of the RDD in order to properly infer the schema.

```
%livy.pyspark

car_data = car_data.map(lambda l: l.split(";"))
car_data = car_data.map(lambda p: Row(
    car_id=int(p[0]), 
    p_curr=float(p[1]),
    ratio_wp=float(p[2]),
    user=p[3],
    varnum1=float(p[4]),
    varnum2=float(p[5]),
    p_max=float(p[6]),
    car_name=p[7],
    car_categ=int(p[8])
    )
)


car_data = sqlContext.createDataFrame(car_data)

// We need to register DataFrame as table to apply SQL queries
car_data.registerTempTable("cars")

// We can easily have a look at our data frame schema using printSchema
car_data.printSchema()
```
```
> root
 |-- car_categ: long (nullable = true)
 |-- car_id: long (nullable = true)
 |-- car_name: string (nullable = true)
 |-- p_curr: double (nullable = true)
 |-- p_max: double (nullable = true)
 |-- ratio_wp: double (nullable = true)
 |-- user: string (nullable = true)
 |-- varnum1: double (nullable = true)
 |-- varnum2: double (nullable = true)
```

## Descriptive statistics

describe operation is use to calculate the summary statistics of numerical column(s) in DataFrame.

```
%livy

car_data.describe('p_curr','p_max','ratio_wp','varnum1','varnum2').show()
```

```
+-------+------------------+------------------+------------------+-----------------+------------------+
|summary|            p_curr|             p_max|          ratio_wp|          varnum1|           varnum2|
+-------+------------------+------------------+------------------+-----------------+------------------+
|  count|             10654|             10654|             10654|            10654|             10654|
|   mean|207.93610756523415|335.63737281771915| 3.975270176400312|31.98216632250798|52.362645015957135|
| stddev| 323.3657327611286| 433.9394062417213|2.3535841301674063|120.6788982033182|168.65045619770365|
|    min|              0.01|              26.0|           5.67E-4|             -4.0|              0.01|
|    max|            5400.0|            5400.0|           6.99999|           3140.0|            5000.0|
+-------+------------------+------------------+------------------+-----------------+------------------+
```

## SQL Queries : Create a list of users by car identity



```
%livy.pyspark

// Select user by car_id
user_car = sqlContext.sql("""
    SELECT car_id,user FROM cars GROUP BY car_id,user ORDER BY car_id,user 
""")

user_car.registerTempTable("user_car")

// Select list of users by car_id
users_car = sqlContext.sql("""
SELECT first(car_id) as car_id, collect_list(user) as users FROM user_car GROUP BY car_id ORDER BY car_id 
""")

// Print the list of users by car identity
users_car.show()

```

```
+----------+--------------------+
|    car_id|               users|
+----------+--------------------+
|1638843936|[carloss8055, doc...|
|1638844284|[dre_313@yahoo.co...|
|1638844464|[19750926o, adamm...|
|1638844729|[k.s.cohen@verizo...|
|1638893549|[chuik, eli.flint...|
|1638917885|[aegean-2001, cbe...|
|1639226378|[dedesz, djpjohn@...|
|1639253454|[cnmba@aol.com, s...|
|1639309309|[aclbjc, capitals...|
|1639323228|[hands157, helvet...|
|1639333116|[31strawberry, ae...|
|1639341131|[bdsr1, corradi19...|
|1639364679|[9lights, klove86...|
|1639425502|     [gisbert, nola]|
|1639453840|[amysuewarner@hot...|
|1639672910| [akapson, esmodeus]|
|1639826019|[amcz32, djpjohn@...|
|1639929579|[7794369, bceezar...|
|1639979107|[brotho, froiland...|
|1640179146|[bdsr1, coharley,...|
+----------+--------------------+
only showing top 20 rows
```

## Print the full list of users by car identity

```
%livy.pyspark

users_car.select('car_id','users').collect()
```

```
[Row(car_id=1638843936, users=[u'carloss8055', u'doc213', u'jdrinaz', u'kona-java', u'zmxu']),
 Row(car_id=1638844284, users=[u'dre_313@yahoo.com', u'njbirdmom']),
 Row(car_id=1638844464, users=[u'19750926o', u'adammurry', u'aprefer', u'coharley', u'ps138']),
 Row(car_id=1638844729, users=[u'k.s.cohen@verizon.net', u'sylvesterii']),
 Row(car_id=1638893549, users=[u'chuik', u'eli.flint@flightsafety.co', u'kiwisstuff', u'schadenfreud']),
 Row(car_id=1638917885, users=[u'aegean-2001', u'cberdouare', u'dgulkis@mcdata.com', u'dre_313@yahoo.com', u'jakised@aol.com', u'jemnich@yahoo.com', u'mapguy', u'nola', u'ps138', u'scottuysal77']),
 Row(car_id=1639226378, users=[u'dedesz', u'djpjohn@aol.com', u'fossil1973', u'lennonjasonmia@netzero.ne', u'lisalipman', u'm3zy6', u'ojjuice2@aol.com', u'sami-girl', u'sigsrus', u'sophiecorbett']),
 Row(car_id=1639253454, users=[u'cnmba@aol.com', u'seriwan']),
 Row(car_id=1639309309, users=[u'aclbjc', u'capitalsquare', u'didckdtn', u'ivgen', u'kimbo930', u'lafontant155', u'lass1004', u'northwestportlandtrader', u'samkap']),
 Row(car_id=1639323228, users=[u'hands157', u'helvet', u'tigerwhisper']),
 Row(car_id=1639333116, users=[u'31strawberry', u'aegean-2001', u'apfb@excite.com', u'bskttgrl', u'dave3024', u'dennisthemenace1', u'dre_313@yahoo.com', u'fortlaud.collection', u'lennonjasonmia@netzero.ne', u'littlekittygirl', u'mjopusone@aol.com', u'renob2', u'rikluttmer', u'rskala@easytel.net', u'whiteeagle@shadow.net']),
 Row(car_id=1639341131, users=[u'bdsr1', u'corradi19', u'grayfirm', u'hhn1998', u'jannypie1', u'jillam58', u'kdrew@prodigy.net', u'sbord', u'scandalmus@aol.com', u'spartan@mindspring.com', u'surfingbig_boy']),
 Row(car_id=1639364679, users=[u'9lights', u'klove86650@aol.com', u'lass1004']),
 Row(car_id=1639425502, users=[u'gisbert', u'nola']),
 Row(car_id=1639453840, users=[u'amysuewarner@hotmail.com', u'babaranda', u'bella@thegrid.net', u'bfalconb', u'kat2911', u'norcal_datsun', u'sbord', u'veuvenoire']),
 Row(car_id=1639672910, users=[u'akapson', u'esmodeus']),
 Row(car_id=1639826019, users=[u'amcz32', u'djpjohn@aol.com', u'gregperry', u'lennytartamella', u'talwang', u'traderpy', u'vickiejaykay', u'vkns']),
 Row(car_id=1639929579, users=[u'7794369', u'bceezar1@aol.com', u'buyall5', u'gntburke', u'gregperry', u'kjezell', u'mkb98', u'morerd', u'ngow34', u'valleart', u'vickiejaykay']),
 Row(car_id=1639979107, users=[u'brotho', u'froilanda', u'greenrobe', u'imurreson4living', u'inyerdrms', u'k.daruwala@btconnect.com', u'lacagnina']),
 Row(car_id=1640179146, users=[u'bdsr1', u'coharley', u'court_carreker', u'hartmuto', u'photosflasher', u'richardgz', u'rkq', u'robdennis@www.com', u'treasureprincess'])]
```

## UDF Function without SQL : Create a new column by applying a function 

You can define UDF as named functions and insert them into a chain of operators without using SQL. The contrived example below shows how we would define and use a UDF directly in the code.

```
%livy.pyspark

fsign = udf(lambda x: 0 if x<1 else 1, IntegerType())
new_car_data = car_data.withColumn('ratio_wp_categ',fsign(car_data['ratio_wp']))
new_car_data.show()
```

```
+---------+----------+--------+------+-----+--------+--------------+-------+-------+--------------+
|car_categ|    car_id|car_name|p_curr|p_max|ratio_wp|          user|varnum1|varnum2|ratio_wp_categ|
+---------+----------+--------+------+-----+--------+--------------+-------+-------+--------------+
|        3|8213034705|  Megane|  95.0|117.5|2.927373|      jake7870|    0.0|   95.0|             1|
|        3|8213034705|  Megane| 115.0|117.5|2.943484| davidbresler2|    1.0|   95.0|             1|
|        3|8213034705|  Megane| 100.0|117.5|2.951285|gladimacowgirl|   58.0|   95.0|             1|
|        3|8213034705|  Megane| 117.5|117.5|2.998947|       daysrus|   10.0|   95.0|             1|
|        3|8213060420|  Megane|   2.0|120.0|0.065266|    donnie4814|    5.0|    1.0|             0|
|        3|8213060420|  Megane| 15.25|120.0|0.123218|   myreeceyboy|   52.0|    1.0|             0|
|        3|8213060420|  Megane|   3.0|120.0|0.186539|  parakeet2004|    5.0|    1.0|             0|
|        3|8213060420|  Megane|  10.0|120.0| 0.18669|  parakeet2004|    5.0|    1.0|             0|
|        3|8213060420|  Megane| 24.99|120.0|0.187049|  parakeet2004|    5.0|    1.0|             0|
|        3|8213060420|  Megane|  20.0|120.0|0.249491| bluebubbles_1|   25.0|    1.0|             0|
|        3|8213060420|  Megane|  22.0|120.0| 0.24956| bluebubbles_1|   25.0|    1.0|             0|
|        3|8213060420|  Megane|  24.0|120.0|0.249653| bluebubbles_1|   25.0|    1.0|             0|
|        3|8213060420|  Megane|  26.0|120.0|0.249757| bluebubbles_1|   25.0|    1.0|             0|
|        3|8213060420|  Megane|  80.0|120.0| 0.59059|        sa4741|    3.0|    1.0|             0|
|        3|8213060420|  Megane|  75.0|120.0|0.657384|     jhnsn2273|   51.0|    1.0|             0|
|        3|8213060420|  Megane|  85.0|120.0|0.657917|     jhnsn2273|   51.0|    1.0|             0|
|        3|8213060420|  Megane|  83.0|120.0|0.816447|        sa4741|    3.0|    1.0|             0|
|        3|8213060420|  Megane| 100.0|120.0|1.005903|        sa4741|    3.0|    1.0|             1|
|        3|8213060420|  Megane| 100.0|120.0|1.012697|     jhnsn2273|   51.0|    1.0|             1|
|        3|8213060420|  Megane| 110.0|120.0|1.013056|     jhnsn2273|   51.0|    1.0|             1|
+---------+----------+--------+------+-----+--------+--------------+-------+-------+--------------+
only showing top 20 rows
```

