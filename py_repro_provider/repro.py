import datafusion as df
import py_repro_provider as prp

ctx = df.SessionContext()
provider = prp.ReproProvider('/home/jwimberley/df53_null_repro/repro_provider/dummy_dataset')
ctx.register_table('dummy_table', provider)
print("Successful query:")
df1 = ctx.sql("SELECT * FROM dummy_table LIMIT 1").to_pandas()
print(df1)
print("Also successful query:")
df1 = ctx.sql("SELECT * FROM dummy_table WHERE a < 5").to_pandas()
print(df1)
