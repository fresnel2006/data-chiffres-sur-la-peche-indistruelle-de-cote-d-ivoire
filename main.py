from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, to_timestamp, when, lower, trim, split, try_to_timestamp
from pyspark.sql.types import IntegerType, DoubleType

spark=SparkSession.builder.appName("").getOrCreate()
ci=spark.read.csv("Chiffres sur la pêche industrielle.csv",header=True,inferSchema=False,sep=",",)

for i in ci.columns:
    ci=ci.withColumn(i,lower(trim(col(i))))
ci=ci.withColumn("ANNEE",col("ANNEE").cast(IntegerType()))
ci=ci.withColumn("VALEUR",col("VALEUR").cast(DoubleType()))

ci=ci.withColumn("STATUT",regexp_replace(col("STATUT"),"%","en pourcentage"))
ci=ci.withColumn("STATUT",regexp_replace(col("STATUT"),r"variat\.","variation"))
ci=ci.withColumn("STATUT",regexp_replace(col("STATUT"),r"val\.","de la valeur"))
ci=ci.withColumn("STATUT",regexp_replace(col("STATUT"),r"/"," par "))
ci=ci.withColumn("STATUT",regexp_replace(col("STATUT"),r" moy "," moyen "))
ci=ci.withColumn("STATUT",when(col("STATUT")=="prix moy",regexp_replace(col("STATUT"),r"moy","moyen")).otherwise(col("STATUT")))
ci=ci.withColumn("STATUT",regexp_replace(col("STATUT"),r"qté","de la quantité"))



ci=ci.withColumn("STATUT",regexp_replace(col("STATUT"),"\\s+"," "))

ci=ci.dropDuplicates()
ci.show(50,False)
