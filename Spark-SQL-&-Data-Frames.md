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
> root
 > |-- car_categ: long (nullable = true)
 > |-- car_id: long (nullable = true)
 > |-- car_name: string (nullable = true)
 > |-- p_curr: double (nullable = true)
 > |-- p_max: double (nullable = true)
 > |-- ratio_wp: double (nullable = true)
 > |-- user: string (nullable = true)
 > |-- varnum1: double (nullable = true)
 > |-- varnum2: double (nullable = true)

## Descriptive statistics

describe operation is use to calculate the summary statistics of numerical column(s) in DataFrame.

```
%livy

car_data.describe('p_curr','p_max','ratio_wp','varnum1','varnum2').show()
```
>
+-------+------------------+------------------+------------------+-----------------+------------------+
|summary|            p_curr|             p_max|          ratio_wp|          varnum1|           varnum2|
+-------+------------------+------------------+------------------+-----------------+------------------+
|  count|             10654|             10654|             10654|            10654|             10654|
|   mean|207.93610756523415|335.63737281771915| 3.975270176400312|31.98216632250798|52.362645015957135|
| stddev| 323.3657327611286| 433.9394062417213|2.3535841301674063|120.6788982033182|168.65045619770365|
|    min|              0.01|              26.0|           5.67E-4|             -4.0|              0.01|
|    max|            5400.0|            5400.0|           6.99999|           3140.0|            5000.0|
+-------+------------------+------------------+------------------+-----------------+------------------+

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
> +----------+--------------------+
|    car_id|               users|
+----------+--------------------+
|1638843936|[carloss8055, doc...|
|1638844284|[dre_313@yahoo.co...|
|1638844464|[19750926o, adamm...|
|1638844729|[k.s.cohen@verizo...|

