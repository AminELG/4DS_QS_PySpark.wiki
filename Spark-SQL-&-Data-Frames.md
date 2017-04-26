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
car_data.registerTempTable("cars")

# We can easily have a look at our data frame schema using printSchema
car_data.printSchema()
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

