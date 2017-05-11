### Created by @Amin El Gareh

In this notebook we will use Spark's machine learning library MLlib and Spark ML to build a Linear Regression for car price prediction. We will use the dataset : Analysis of Used Car Listings, posted to Leboncoin.com

## Dataset : Analysis of Used Car Listings

We will be using datasets from : https://www.data.gouv.fr/fr/datasets/analysis-of-used-car-listings-posted-to-leboncoin-com-2/

To explore the used car market in Montpellier, France, Leboncoin listings for used cars between April 7th and May 24th were programmatically "scraped". Data such as brand, model, price, and other features for each listing were analyzed. Of thirty-one brands, descriptive analysis was applied to listings that corresponded to the ten most common brands(n = 195 vehicles), of which the median price was 4 990 euros (US$ 5 563). French Renault, Peugeot, and Citroen constituted the most common brands, totaling 105 vehicles. But a Toyota (n = 9) still is not off the table! This analysis makes clear that more choices are to be had for drivers with a penchant for manual transmissions (n = 166) and diesel engines (n = 137). The price of any used vehicle depends on mileage and other factors, and future analysis should include a regression model to 1) infer significant determinants of price and 2) develop a predictive model of pricing. 

## Get .csv file & create a RDD

```
path = "/FileStore/tables/siqqkhnt1494488997430/leboncoin.csv"
car_data = sc.textFile(path) #create a RDD
header = car_data.first() #extract header
car_data = car_data.filter(lambda row:  row != header) #filter out header
csv_car_data = car_data.map(lambda row: row.split(",")) #split by ;
usecar_data=csv_car_data.filter(lambda row: row[2] != "unknown") #filter out unknown price
```

## Create a dataframe

```
from pyspark.sql import SQLContext 
from pyspark.sql import Row
sqlContext = SQLContext(sc)

usecar_data=usecar_data.map(lambda row: Row(
                                            count=int(row[0]),post_month=row[1],
                                            price_euro=int(row[2]),dist_km=int(row[3]),
                                            brand=row[4],transmission=row[5],post_time=row[6],
                                            year=int(row[7]),fuel=row[8],model=row[9],post_day=int(row[10])
                                           )
                              )

usecar_data = sqlContext.createDataFrame(usecar_data) #create dataframe
usecar_data.registerTempTable("usecar") #create table

usecar_data.printSchema() #print dataframe schema

""" Data Description 
x[0] := {Count, IntegerType}
x[1] := {Post Month, StringType}
x[2] := {Price Euro, IntegerType}
x[3] := {Dist km, IntegerType}
x[4] := {Brand, StringType}
x[5] := {Transmission, StringType}
x[6] := {Post Time, StringType}
x[7] := {Year, IntegerType}
x[8] := {Fuel, StringType}
x[9] := {Model, StringType}
x[10] := {Post Day, IntegerType}
"""
```

```
root
 |-- brand: string (nullable = true)
 |-- count: long (nullable = true)
 |-- dist_km: long (nullable = true)
 |-- fuel: string (nullable = true)
 |-- model: string (nullable = true)
 |-- post_day: long (nullable = true)
 |-- post_month: string (nullable = true)
 |-- post_time: string (nullable = true)
 |-- price_euro: long (nullable = true)
 |-- transmission: string (nullable = true)
 |-- year: long (nullable = true)
```

## 

```
usecar_data.show()
```

```
+-------+-----+-------+-------+--------+--------+----------+---------+----------+------------+----+
|  brand|count|dist_km|   fuel|   model|post_day|post_month|post_time|price_euro|transmission|year|
+-------+-----+-------+-------+--------+--------+----------+---------+----------+------------+----+
|Renault|    0|  76000| Diesel|    Clio|      24|       mai|    16:22|      6490|    Manuelle|2010|
|    Bmw|    1| 136000| Diesel| Serie 3|      24|       mai|    16:22|     13990| Automatique|2011|
|Renault|    2| 118000| Diesel|  Trafic|      24|       mai|    16:21|      6990|    Manuelle|2007|
|   Ford|    3| 166000| Diesel|   C-max|      24|       mai|    16:19|      5490|    Manuelle|2008|
|Renault|    4| 268659| Diesel|  Laguna|      24|       mai|    14:54|      1500|    Manuelle|2002|
|   Seat|    5| 106180| Diesel|   Ibiza|      24|       mai|    14:52|      6790|    Manuelle|2011|
|   Saab|    6| 175000| Diesel|     9-3|      24|       mai|    11:35|      2800| Automatique|2004|
|   Fiat|    7|  43000| Diesel|   Punto|      24|       mai|    10:43|      7250|    Manuelle|2013|
| Subaru|    8| 180000| Diesel|Forester|      24|       mai|    10:33|      8990|    Manuelle|2010|
|   Audi|    9| 122441| Diesel|      A4|      24|       mai|    10:33|     11990| Automatique|2007|
|Renault|   10| 230000| Diesel|  Espace|      24|       mai|    10:33|      2490|    Manuelle|2002|
|Peugeot|   11|  95000| Diesel|     207|      24|       mai|    10:33|      8490|    Manuelle|2008|
|Peugeot|   12| 210000| Diesel|     307|      24|       mai|    10:33|      2590|    Manuelle|2002|
| Nissan|   13| 110000| Diesel|    Note|      24|       mai|    10:33|      6990|    Manuelle|2011|
|Renault|   14| 120000| Diesel|    Clio|      24|       mai|    10:33|      4990|    Manuelle|2010|
|  Volvo|   15| 124000| Diesel| unknown|      24|       mai|    10:30|     11990|    Manuelle|2012|
|   Ford|   16| 141000|Essence|  Fiesta|      24|       mai|    10:30|      2490|    Manuelle|2004|
|Renault|   17| 152000|Essence|  Twingo|      24|       mai|    10:30|      1990|    Manuelle|2003|
|Renault|   18|  99999|Essence|  Megane|      24|       mai|    10:30|      3990|    Manuelle|2005|
|Renault|   19| 142000|Essence|  Megane|      24|       mai|    10:30|      3490|    Manuelle|2006|
+-------+-----+-------+-------+--------+--------+----------+---------+----------+------------+----+
only showing top 20 rows
```


## 

```
usecar_data.dtypes
```

```
[('brand', 'string'),
 ('count', 'bigint'),
 ('dist_km', 'bigint'),
 ('fuel', 'string'),
 ('model', 'string'),
 ('post_day', 'bigint'),
 ('post_month', 'string'),
 ('post_time', 'string'),
 ('price_euro', 'bigint'),
 ('transmission', 'string'),
 ('year', 'bigint')]
```

## 

```
usecar_data.head(5)
```

```
[Row(brand=u'Renault', count=0, dist_km=76000, fuel=u'Diesel', model=u'Clio', post_day=24, post_month=u'mai', post_time=u'16:22', price_euro=6490, transmission=u'Manuelle', year=2010),
 Row(brand=u'Bmw', count=1, dist_km=136000, fuel=u'Diesel', model=u'Serie 3', post_day=24, post_month=u'mai', post_time=u'16:22', price_euro=13990, transmission=u'Automatique', year=2011),
 Row(brand=u'Renault', count=2, dist_km=118000, fuel=u'Diesel', model=u'Trafic', post_day=24, post_month=u'mai', post_time=u'16:21', price_euro=6990, transmission=u'Manuelle', year=2007),
 Row(brand=u'Ford', count=3, dist_km=166000, fuel=u'Diesel', model=u'C-max', post_day=24, post_month=u'mai', post_time=u'16:19', price_euro=5490, transmission=u'Manuelle', year=2008),
 Row(brand=u'Renault', count=4, dist_km=268659, fuel=u'Diesel', model=u'Laguna', post_day=24, post_month=u'mai', post_time=u'14:54', price_euro=1500, transmission=u'Manuelle', year=2002)]
```

## Create columns by converting string to integer values

```
from pyspark.ml.feature import StringIndexer

def funStringIndexer(data,currcol,newcol):
  encoder = StringIndexer(inputCol=currcol, outputCol=newcol).fit(data)
  new_data = encoder.transform(data)
  return new_data
"""
funStringIndexer is a function that create a new column by converting string to integer values
*intput:
  - data
  - currcol = name of the current column with string values
  - newcol = name of the new column with numerical values
*output: data with a new column 
"""

usecar_data = funStringIndexer(usecar_data,'brand','brand_cat')
usecar_data = funStringIndexer(usecar_data,'fuel','fuel_cat')
usecar_data = funStringIndexer(usecar_data,'model','model_cat')
usecar_data = funStringIndexer(usecar_data,'transmission','transmission_cat')

usecar_data.show()
```

```
+-------+-----+-------+-------+--------+--------+----------+---------+----------+------------+----+---------+--------+---------+----------------+
|  brand|count|dist_km|   fuel|   model|post_day|post_month|post_time|price_euro|transmission|year|brand_cat|fuel_cat|model_cat|transmission_cat|
+-------+-----+-------+-------+--------+--------+----------+---------+----------+------------+----+---------+--------+---------+----------------+
|Renault|    0|  76000| Diesel|    Clio|      24|       mai|    16:22|      6490|    Manuelle|2010|      0.0|     0.0|      1.0|             0.0|
|    Bmw|    1| 136000| Diesel| Serie 3|      24|       mai|    16:22|     13990| Automatique|2011|      9.0|     0.0|     26.0|             1.0|
|Renault|    2| 118000| Diesel|  Trafic|      24|       mai|    16:21|      6990|    Manuelle|2007|      0.0|     0.0|     43.0|             0.0|
|   Ford|    3| 166000| Diesel|   C-max|      24|       mai|    16:19|      5490|    Manuelle|2008|      4.0|     0.0|     10.0|             0.0|
|Renault|    4| 268659| Diesel|  Laguna|      24|       mai|    14:54|      1500|    Manuelle|2002|      0.0|     0.0|     23.0|             0.0|
|   Seat|    5| 106180| Diesel|   Ibiza|      24|       mai|    14:52|      6790|    Manuelle|2011|     19.0|     0.0|     35.0|             0.0|
|   Saab|    6| 175000| Diesel|     9-3|      24|       mai|    11:35|      2800| Automatique|2004|     29.0|     0.0|     81.0|             1.0|
|   Fiat|    7|  43000| Diesel|   Punto|      24|       mai|    10:43|      7250|    Manuelle|2013|     10.0|     0.0|     17.0|             0.0|
| Subaru|    8| 180000| Diesel|Forester|      24|       mai|    10:33|      8990|    Manuelle|2010|     27.0|     0.0|     99.0|             0.0|
|   Audi|    9| 122441| Diesel|      A4|      24|       mai|    10:33|     11990| Automatique|2007|      5.0|     0.0|     20.0|             1.0|
|Renault|   10| 230000| Diesel|  Espace|      24|       mai|    10:33|      2490|    Manuelle|2002|      0.0|     0.0|     33.0|             0.0|
|Peugeot|   11|  95000| Diesel|     207|      24|       mai|    10:33|      8490|    Manuelle|2008|      1.0|     0.0|     16.0|             0.0|
|Peugeot|   12| 210000| Diesel|     307|      24|       mai|    10:33|      2590|    Manuelle|2002|      1.0|     0.0|     12.0|             0.0|
| Nissan|   13| 110000| Diesel|    Note|      24|       mai|    10:33|      6990|    Manuelle|2011|     11.0|     0.0|     58.0|             0.0|
|Renault|   14| 120000| Diesel|    Clio|      24|       mai|    10:33|      4990|    Manuelle|2010|      0.0|     0.0|      1.0|             0.0|
|  Volvo|   15| 124000| Diesel| unknown|      24|       mai|    10:30|     11990|    Manuelle|2012|     13.0|     0.0|      0.0|             0.0|
|   Ford|   16| 141000|Essence|  Fiesta|      24|       mai|    10:30|      2490|    Manuelle|2004|      4.0|     1.0|     13.0|             0.0|
|Renault|   17| 152000|Essence|  Twingo|      24|       mai|    10:30|      1990|    Manuelle|2003|      0.0|     1.0|     22.0|             0.0|
|Renault|   18|  99999|Essence|  Megane|      24|       mai|    10:30|      3990|    Manuelle|2005|      0.0|     1.0|      2.0|             0.0|
|Renault|   19| 142000|Essence|  Megane|      24|       mai|    10:30|      3490|    Manuelle|2006|      0.0|     1.0|      2.0|             0.0|
+-------+-----+-------+-------+--------+--------+----------+---------+----------+------------+----+---------+--------+---------+----------------+
only showing top 20 rows
```

## Correlations

```
import pandas as pd
from pyspark.mllib.stat import Statistics 

lusecar_data = cusecar_data.map(lambda row: np.array(row[0:6]))
correlation_matrix = Statistics.corr(lusecar_data, method="spearman")
col_names = ["price_euro","dist_km","year","brand_cat","fuel_cat","transmission_cat"]
corr_df = pd.DataFrame(correlation_matrix, index=col_names, columns=col_names)
corr_df
```

```
  price_euro   dist_km      year  brand_cat  fuel_cat  \
price_euro          1.000000 -0.559304  0.819823   0.301552 -0.366995   
dist_km            -0.559304  1.000000 -0.604961  -0.067941 -0.113529   
year                0.819823 -0.604961  1.000000   0.224763 -0.289404   
brand_cat           0.301552 -0.067941  0.224763   1.000000 -0.054477   
fuel_cat           -0.366995 -0.113529 -0.289404  -0.054477  1.000000   
transmission_cat    0.096762  0.069520  0.020905   0.471765 -0.092670   

                  transmission_cat  
price_euro                0.096762  
dist_km                   0.069520  
year                      0.020905  
brand_cat                 0.471765  
fuel_cat                 -0.092670  
transmission_cat          1.000000  
```

## Create RDD/dataframe for input models with MLlib/ML

```
from pyspark.mllib.regression import LabeledPoint
from pyspark.ml.linalg import Vectors
import numpy as np

usecar_rdd = usecar_data.rdd #convert dataframe to RDD
usecar_numrdd = usecar_rdd.map(lambda row: (row[8],row[2],row[10],row[11],row[12],row[13],row[14])) #select all numerical variables

## first way : create a RDD[Vector] for MLlib 
usecar_MLlibrdd = usecar_numrdd.map(lambda row: LabeledPoint(row[0],np.array(row[1:6]))) #create RDD[Vector] using LabeledPoint

## second way : create a dataframe for ML
usecar_MLrdd = usecar_numrdd.map(lambda row: (row[0],Vectors.dense(row[1:6]))) #create RDD[Vector] using Vectors
usecar_MLdata = usecar_MLrdd.toDF(["label", "features"])  #convert RDD[Vector] to dataframe 


print("For MLlib input : RDD = {0}\n\n For ML input : dataframe = {1}".format(usecar_MLlibrdd.take(5),usecar_MLdata.head(5)))
```

```
For MLlib input : RDD = [LabeledPoint(6490.0, [76000.0,2010.0,0.0,0.0,1.0]), LabeledPoint(13990.0, [136000.0,2011.0,9.0,0.0,26.0]), LabeledPoint(6990.0, [118000.0,2007.0,0.0,0.0,43.0]), LabeledPoint(5490.0, [166000.0,2008.0,4.0,0.0,10.0]), LabeledPoint(1500.0, [268659.0,2002.0,0.0,0.0,23.0])]

 For ML input : dataframe = [Row(label=6490, features=DenseVector([76000.0, 2010.0, 0.0, 0.0, 1.0])), Row(label=13990, features=DenseVector([136000.0, 2011.0, 9.0, 0.0, 26.0])), Row(label=6990, features=DenseVector([118000.0, 2007.0, 0.0, 0.0, 43.0])), Row(label=5490, features=DenseVector([166000.0, 2008.0, 4.0, 0.0, 10.0])), Row(label=1500, features=DenseVector([268659.0, 2002.0, 0.0, 0.0, 23.0]))]
```

## Linear Regression MLlib & ML

```
from pyspark.mllib.regression import LinearRegressionWithSGD
from pyspark.ml.regression import LinearRegression

##first way : MLlib - Linear Regression with Stochastic Gradient Descent (SGD)

#build the model
MLlibmodel = LinearRegressionWithSGD.train(usecar_MLlibrdd,iterations=10,step=0.06,intercept=True)
"""
*intput:
  - data
  - iterations = number of steps for the SGD
  - step = step in the SGD
  - intercept = True
*output: model with the weight and the intercept values
"""

#evaluate the model
MLlibpred = usecar_MLlibrdd.map(lambda p: (p.label, MLlibmodel.predict(p.features)))
RMSE = np.sqrt(
           MLlibpred \
          .map(lambda (v, p): (v - p)**2) \
          .reduce(lambda x, y: x + y) / MLlibpred.count() 
           )
    
print("For MLlib output :\n")
print(" - RMSE = {0}\n\n".format(RMSE))


########################################

##second way : ML - Linear Regression

lr = LinearRegression(maxIter=10, regParam=0.0, solver="normal")
MLmodel = lr.fit(usecar_MLdata)
# summarize the model over the training set and print out some metrics
trainingSummary = MLmodel.summary

# print the coefficients and intercept for linear regression
print("For ML ouput :\n")
print(" - RMSE = {0}\n".format(trainingSummary.rootMeanSquaredError))
print(" - r2 = {0}\n".format(trainingSummary.r2))
print(" - Coefficients = {0}, Intercept = {1}\n".format(MLmodel.coefficients,MLmodel.intercept))
print(" - numIterations = {0}\n".format(trainingSummary.totalIterations))
print(" - objectiveHistory = {0}\n".format(trainingSummary.objectiveHistory))
trainingSummary.residuals.show()
```

```
For MLlib output :

 - RMSE = 5.75165254233e+91


For ML ouput :

 - RMSE = 4490.25228144

 - r2 = 0.444901300414

 - Coefficients = [-0.0259521407238,484.098266911,26.9276602397,-1746.74929216,17.5218307387], Intercept = -960985.598574

 - numIterations = 1

 - objectiveHistory = [0.0]

+-------------------+
|          residuals|
+-------------------+
|-3607.0770520251244|
|  4285.558413868537|
|-1300.7092319183284|
| -1568.594970665872|
| -109.8577132774517|
| -4115.307501562289|
| -4005.874124951428|
| -5705.418390861014|
|  -852.240655614296|
| 4082.9080308283446|
|-298.35982890753075|
|-435.54496577137616|
| -376.3718581107678|
|   -4003.7511490701|
|-3965.1828601761954|
| 1837.8914165197639|
|-1586.8216211792314|
|-1367.2356419959106|
|-1334.5328308232129|
|-1228.6152351918863|
+-------------------+
only showing top 20 rows
```
