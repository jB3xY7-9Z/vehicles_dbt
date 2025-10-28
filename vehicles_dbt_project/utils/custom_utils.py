from pyspark.sql import DataFrame
from typing import List
from pyspark.sql.window import Window
from pyspark.sql.functions import *

class transformations:

    def dedup(self, df:DataFrame, dedup_cols:List, cdc:str):

        df = df.withColumn('dedupKey', concat(*dedup_cols))

        df = df.withColumn(
            'dedupCounts',
            row_number().over(
                Window.partitionBy('dedupKey')
            .orderBy(cdc)))
        
        df = df.filter(col('dedupColunts')==1)
        df = df.drop('dedupKey', 'dedupCounts')

        return df


