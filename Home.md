# Affiliation Parser

This page is for documentation. I will put examples to run the library here.

## Example

```
from affiliation_parser import parse_affil
parse_affil("Department of Health Science, Kochi Women's University, Kochi 780-8515, Japan. watanabe@cc.kochi-wu.ac.jp")
```

Output is as follows

```
{'full_text': "Department of Health Science, Kochi Women's University, Kochi , Japan. ",
 'department': 'Department of Health Science',
 'institution': "Kochi Women's University",
 'location': 'Kochi , Japan',
 'country': 'japan',
 'zipcode': '780-8515',
 'email': 'watanabe@cc.kochi-wu.ac.jp'}
```

## Example with PySpark

Here is an example to use `parse_affil` with PySpark

```python
from affiliation_parser import parse_affil
from pyspark.sql import types
df = sqlContext.read.parquet('medline_lastview.parquet')
df_affil = df[['pmid', 'affiliation']]
df_affil.registerTempTable('affiliation_table')

# define user defined function
sqlContext.udf.register("parse_affil", parse_affil, 
                        returnType=types.MapType(keyType=types.StringType(), valueType=types.StringType()))

parse_affil = sqlContext.sql("""
select *, parse_affil(affiliation) as affil
from affiliation_table
""")

parse_affil_select = parse_affil.select('pmid', 'affiliation',
                     parse_affil.affil.full_text.alias('full_text'),
                     parse_affil.affil.institution.alias('institution'),
                     parse_affil.affil.location.alias('location'),
                     parse_affil.affil.country.alias('country'))

parse_affil_select.saveAsParquetFile('medline_parsed_affiliation.parquet')
```