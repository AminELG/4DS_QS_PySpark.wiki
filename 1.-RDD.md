### Created by @AminELG

In this notebook we will introduce two different ways of getting data into the basic Spark data structure, the Resilient Distributed Dataset or RDD. An RDD is a distributed collection of elements. All work in Spark is expressed as either creating new RDDs, transforming existing RDDs, or calling actions on RDDs to compute a result. Spark automatically distributes the data contained in RDDs across your cluster and parallelizes the operations you perform on them.

## Getting data and creating RDD

```
%livy.pyspark

path = "/tmp/Data.csv"
car_data = sc.textFile(path) 
```

## Count the number of lines

```
%livy.pyspark

car_data.count()
```

``` 
10654
```

## Print the few first lines

```
%livy.pyspark

car_data.take(5)
```
```
[u'8213034705;95;2.927373;jake7870;0;95;117.5;Megane;3', u'8213034705;115;2.943484;davidbresler2;1;95;117.5;Megane;3', u'8213034705;100;2.951285;gladimacowgirl;58;95;117.5;Megane;3', u'8213034705;117.5;2.998947;daysrus;10;95;117.5;Megane;3', u'8213060420;2;0.065266;donnie4814;5;1;120;Megane;3']
```

## Filter transformation

This transformation can be applied to RDDs in order to keep just elements that satisfy a certain condition. More concretely, a function is evaluated on every element in the original RDD. The new resulting RDD will contain just those elements that make the function return True. For example, imagine we want to count how many Megane cars we have in our dataset. We can filter our car_data RDD as follows.

```
%livy.pyspark

megane_car_data = car_data.filter(lambda x: 'Megane' in x)
megane_car_data.count()
```

```
2784
```

## Map transformation

By using the map transformation in Spark, we can apply a function to every element in our RDD. Python's lambdas are specially expressive for this particular.
In this case we want to read our data file as a CSV formatted one. We can do this by applying a lambda function to each element in the RDD as follows.

```
%livy.pyspark

csv_car_data = car_data.map(lambda x: x.split(";"))
```

## Collect action

So far we have used the actions count and take. Another basic action we need to learn is collect. Basically it will get all the elements in the RDD into memory for us to work with them. For this reason it has to be used with care, specially when working with large RDDs.
An example using our csv_car_data.

```
%livy.pyspark

csv_car_data.collect()

```

```
[[u'8213034705',
  u'95',
  u'2.927373',
  u'jake7870',
  u'0',
  u'95',
  u'117.5',
  u'Megane',
  u'3'],
 [u'8213034705',
  u'115',
  u'2.943484',
  u'davidbresler2',
  u'1',
  u'95',
  u'117.5',
  u'Megane',
  u'3'],
 [u'8213034705',
  u'100',
  u'2.951285',
  u'gladimacowgirl',
  u'58',
  u'95',
  u'117.5',
  u'Megane',
  u'3'],
 [u'8213034705',
  u'117.5',
  u'2.998947',
  u'daysrus',
  u'10',
  u'95',
  u'117.5',
  u'Megane',
  u'3'],
 [u'8213060420',
  u'2',
  u'0.065266',
  u'donnie4814',
  u'5',
  u'1',
  u'120',
  u'Megane',
  u'3'],
```

## Creating a pair RDD with key/value

We create key/value pair RDDs by applying a function using map to the original data. This function returns the corresponding pair for a given RDD element. We can proceed as follows.

```
%livy.pyspark

key_value_power = csv_car_data.map(lambda x: (x[0],float(x[6]))) 
power_by_key = key_value_power.reduceByKey(lambda x, y: x + y)
power_by_key.collect()
```

```
[(u'8215000309', 3825.0),
 (u'1645989170', 3080.0),
 (u'1641628327', 13263.460000000001),
 (u'8214435010', 4287.5),
 (u'3020454530', 4777.5),
 (u'8214864036', 2695.0),
 (u'3015467305', 6825.0),
 (u'3019119068', 1000.0),
 (u'3017457773', 3502.0),
 (u'8212969221', 931.0),
 (u'8212883411', 2115.0),
 (u'3019342231', 5408.790000000004),
 (u'8214330322', 4817.5),
 (u'3023754303', 485.0),
 (u'8213733010', 492.0),
 (u'3024121735', 240.0),
 (u'3022878518', 4417.5),
 (u'8212989463', 255.0),
 (u'3023962700', 5924.749999999996), ...
```

## Number of values by key

```
%livy.pyspark

key_value_power.countByKey()
```

```
defaultdict(<type 'int'>, {u'3024823511': 45, u'1642005995': 18, u'3014012355': 35, u'8213733010': 6, u'1642421109': 11, u'8213058220': 8, u'8214294890': 22, u'3020242442': 17, u'3025036419': 1, u'1641457876': 2, u'3018061782': 1, ...
```

## Average by key

The next step is to use combineByKey to compute the sum and count for each key in data. Admittedly, using three lambda-functions as arguments to combineByKey makes the code difficult to read. I will explain each lambda-function in the next section. The result, sumCount, is an RDD where its values are in the form of (label, (sum, count)).

To compute the average-by-key, I use the map method to divide the sum by the count for each key.

Finally, I use the collectAsMap method to return the average-by-key as a dictionary.

```
%livy.pyspark

sum_counts = key_value_power.combineByKey(
    (lambda value: (value,1)), 
    (lambda x, value: (x[0]+value,x[1]+1)),
    (lambda x, y: (x[0]+y[0],x[1]+y[1])) 
)

average_by_key = sum_counts.map(lambda (key, (value_sum, count)): (key, value_sum / count))

print("{0}".format(average_by_key.collectAsMap()))
```

```
{u'3024823511': 237.5, u'3016429446': 193.0, u'3014012355': 240.0, u'8213733010': 82.0, u'1642421109': 305.0, u'8213058220': 112.5, u'8214294890': 204.5, u'3020242442': 270.0, u'3025036419': 175.0, u'1641457876': 370.0, ...
```