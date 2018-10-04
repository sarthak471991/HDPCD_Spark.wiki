Cloudera CCA175 Certification Part 2:

== Q.1) sqoop import with only few columns 
		Sqoop import from account table only with selected columns.

sqoop import \
--connect jdbc:mysql://gateway/problem1 \
--username root \
--password root \
--table account \
--columns id,sensor_version,sensor_temperature \
--as-textfile \
--fields-terminated-by '\t' \
--target-dir /user/p1/solution \
--num-mappers 1

If they asked to filtered data with simple condition use where clause instead of query clause like below.
 --where "sensor_temperature > 35" or --where "status like 'COMPLETE' "

 
 
== Q.2) sqoop export with tab delimited data ..export to mysql provided table
		Sqoop export 25 million records. data was tab delimited in hdfs

sqoop export --connect jdbc:mysql://quickstart/retail_export \
--username root \
--password root \
--table for_export \
--export-dir user/root/for_export \
--input-fields-terminated-by "\t" \
-m 12

	
	
== Q.3) select data where charge > 10$. Save as parquet gzip format
		Hive metastore table is given. Problem3 is the database and billing is the table name. 
		Get the records from billing table where charges > 10. 
		billing table in hive metastore need to read and charge>10 and save output as parquet file gzip compression.

sqlContext.setConf("spark.sql.parquet.compression.codec","gzip")
sqlContext.getConf("spark.sql.parquet.compression.codec") //Verify compression
val result = sqlContext.sql("select * from problem3.billing where charge>10")       
result.write.parquet("filePath") 	



== Q.4) Customer data in tab format, 8 columns total. 
		get the first name, last name, state only. 
		Save it as parquet snappy format. 

sqlContext.setConf("spark.sql.parquet.compression.codec","snappy")
sqlContext.getConf("spark.sql.parquet.compression.codec") //Verify compression

val customers = sc.textFile("/user/root/Problem_4/EmployeeName.txt")
val customerDF = customers.map(x => x.split("\t")).map(x => (x(1),x(2),x(7))).toDF("fname","lname","state")

customerDF.registerTempTable("customers")
val customersRes = sqlContext.sql('select fname, lname, state from customers')
customersRes.write.parquet("filePath")

Note : check the compression type of output file using hadoop fs -ls filepath. If the compression is incorrect then open new terminal and execute the code again.




== Q.5) Provided almost similar data as previous.. except they change street column to address columns. 
		Select count of customers based on each city and state.. save as text tab delimiter. 

val emp = sc.textFile("/user/root/Problem_5/EmployeeName.txt")

val empDF = empNew.map(x => x.split("\t")).map(x => (x(1),x(2))).toDF("city","state")

empDF.registerTempTable("employees")

emloyeesByCityState = sqlContext.sql("select city, state, count(*) from employees group by city,state")

val res = emloyeesByCityState.rdd.map(x => x.mkString("\t"))

res.saveAsTextFile("/user/root/Problem_5/output")





== Q.6) String Manipulation, they provided many columns comma delimiter text format . 
		Just want output as fname, lname, column name as "alias " concatenation first character of fname and lname. 
		E.g. Meghal Gandhi MGandhi.
		Save as parquet gzip format.. 
Ans :

val customers = sc.textFile("file:///CTRLFW/RRP/payments/datasets/param5_gdf_exchangerate_lkp_test.csv")

val customerDF = customers.map(x => x.split(",")).map(x => (x(1),x(2))).toDF("fname","lname")

customerDF.registerTempTable("customers")

val res = sqlContext.sql("select fname, lname, concat(substring(fname,1,1), lname) as alias from customers")

sqlContext.setConf("spark.sql.parquet.compression.codec","gzip")

res.write.parquet("outputFilePath")




== Q.7) Famous billing customers question. 
		billing and customer in hdfs , both tab delimited, fins customer owed amount for single billing transaction. 
		save fname space lname tab amount in text format

Ans: 
Note: Changed the select fields only as per available data in vm . Logic is same. Do not get confused. 

val customers  = sc.textFile("/user/root/exam/question_7/customers")
val billing = sc.textFile("/user/root/exam/question_7/input")	

val billingDF = billings.map(x => x.split("\t")).map(x => ( x(2),x(3) )).toDF("customer_id","status")

val customerDF = customers.map(x => x.split("\t")).map(x => (x(0),x(1),x(2),x(8) )).toDF("customer_id","fname","lname","amount")

customerDF.registerTempTable("custTable")
billingDF.registerTempTable("billingTable")

val result  = sqlContext.sql("select concat(fname,' ',lname) as Full_Name, amount, status from custTable  inner join  billingTable on custTable.customer_id = billingTable.customer_id where amount is not null")

result.rdd.map(x => x.mkString("\t")).saveAsTextFile("/user/root/question_7/Output")





== Q.8) Parquet sensor data has given . 
		Find the avg temperature based on phone model. save as comma delim text format 


val sensorData = sqlContext.read.parquet("inputData")

sensorData.registerTempTable("sensorTable")

val res = sqlContext.sql("select phone_model, avg(temperature) from sensorTable group by phone_model")

res.rdd.map(x => x.mkString(",")).saveAsTextFile("/user/root/question_8/Output")




== Q.9) Employee birthday anniversary report. Provided data in text with tab delim. 
		Get the first name space last name, employee birthday Year/Month. 
		sort by employee birthday only. if two birthdays are same then no need to sort by name. 
		E.g. Meghal Gandhi     11/19


val customers  = sc.textFile("/user/root/exam/question_6/customers")

val customerDF = customers.map(x => x.split(",")).map(x => (x(1),x(2),x(7) )).toDF("fname","lname", "dob")

customerDF.registerTempTable('customers')

val res = sqlContext.sql("select concat(fname, ' ',lname) as FullName, substring(dob,1,5) as Birthdate from customers order by Birthdate")

res.rdd.map(x => x.mkString("\t")).saveAsTextFile("/user/root/question_9/Output")

Note : If they ask to sort by employee anniversary use hire date not dob.
