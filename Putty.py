# Databricks notebook source
rm /home/lh286890/.ssh/known_hosts
Open putty
Give lh286890
ssh 10.242.107.137      after emr logo
sudo -u lg581099sv -i
source /data-mdp/ingestion/onwatch/conf/onwatch.properties
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/ -- parquet/normal
cd /data-mdp/ingestion/onwatch/spark/workflow
hdfs dfs -cat s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/execution_status/CT_SWP/CT_SWP_spark_process.dat --old batch id update

aws s3 cp s3://odp-eu-prod-purpose/services/apps/mdp/onwatch/spark/jars/mdp-mr-udf.jar s3://odp-eu-prod-purpose/services/apps/mdp/onwatch/spark/jars/mdp-mr-udf.jar_bkp --profile hc-emr-s3-rewrite

------------------------------------prod tarfiles---------------------------------
aws s3 ls s3://odp-us-prod-raw/services/mdp/ingestion/archive/ct/
autosc_onwatch_20230130205
aws s3 cp s3://odp-us-prod-raw/services/mdp/ingestion/archive/ul/ s3://odp-us-prod-purpose/services/mdp/ingestion/testfiles_innovation/testdataUL/ --exclude "*" --include "autosc_onwatch_2023013008*.tar" --profile hc-emr-s3-rewrite --recursive
---------------config file--------------------------------------------------
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/spark/conf/MOD/   //tarfilecount
hdfs dfs -cat s3://odp-us-prod-purpose/services/apps/mdp/onwatch/spark/conf/MOD/
hadoop fs -cat s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/MR_SWP/MR_rds_pgload.md
[lg581099sv@ip-10-242-114-76 temp_priyanshi]$ vi MR_hiveload.md
[lg581099sv@ip-10-242-114-76 temp_priyanshi]$  aws s3 cp MR_hiveload.md  s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/MR/ --profile hc-emr-s3-rewrite
upload: ./MR_hiveload.md to s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/MR/MR_hiveload.md
[lg581099sv@ip-10-242-114-76 temp_priyanshi]$  hadoop fs -cat s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/MR/MR_hiveload.md

-----------------to create dir on aws----------------------
hdfs dfs -mkdir s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata/DCAR/20220714063752/dcar_process

-----------------extract tar file--------------------
 tar -xf autosc_onwatch_2021050708423_2.tar
 tar.gz --- tar -xvf
 
 du -sh *
 ls -ltrh - size of dir and files
 
-------------------copy tar file for spark processing on serverless path----------------
be on dir where tar files are there -- /mdp/ingestion/temp_karishma/EHL
aws s3 cp autosc_onwatch_202205011955_03.tar s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/CT_SWP/ --profile hc-emr-s3-rewrite
aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/CT_SWP/
 
------------------------------------------------------------------------------------------------------------------------------
to del dir: rm -r temp_compaction/
to copy dir to another dir:  cp -r  /data-mdp/ingestion/temp_compaction/2019-11-16 .
to copy one file to another dir: cp /data-mdp/ingestion/temp_compaction/mr_cim_clinicalcoilinfo_dtl_msg_date=2019-11-15.tar.gz .
to remove similar files at a time: rm *tar.gz*

-------------to check logs of aws from edge node---------------------------------------------------------------------------------------------
copy path from sf: aws s3 cp s3://odp-innovation-emr-cluster-s3logs/j-2R2GS1CE5B6BH/steps/s-11W7JSQLXE9HJ/stderr.gz .
it will download stderr file then-- vi stderr.gz
then--  yarn logs -applicationId  application_1676715081985_232950 | grep -i 'Exception'
yarn logs -applicationId application_1655992208666_0165 | grep -i 'Failed'
yarn logs -applicationId application_1655992208666_0165 | grep -i 'Error'
 zgrep -i url stderr.gz
yarn logs -applicationId application_1676715364556_7338>application_1676715364556_7338.log

-------batchdata, execution_status, batch_status---------
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/batch_status/CT_SWP/ --profile hc-emr-s3-rewrite
aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata/CT/20221101120020/
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/execution_status/CT_SWP/CT_SWP_spark_process.dat

aws s3 mv s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/execution_status/UL/UL_rdspg_batch_load_failed/20220922094343 s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/execution_status/UL/UL_batch_completed_rdspg/ --profile hc-emr-s3-rewrite

aws s3 rm  s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/batch_status/XR_DF/batch_dl_hive_connector_success_20220817084548.txt --profile hc-emr-s3-rewrite
aws s3 rm s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/batch_status/XR_DF/batch_dl_status_20220817084548.txt --profile hc-emr-s3-rewrite
aws s3 rm s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/execution_status/XR_DF/XR_DF_s3_batch_load_success/20220817084548 --profile hc-emr-s3-rewrite

to verify extract:
aws s3 cp s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata/CT_SWP/20220610105613/ct_swp_engineering_log_dtl/part-00094-8b8c63a0-e4d5-423c-96a5-9188773f6544.c000.txt.gz .  --profile hc-emr-s3-rewrite
vim parqetfile

--------to verify data in ct_swp---------------------------------------------------
 aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata/CT_SWP/20220609142052/ --profile hc-emr-s3-rewrite
 aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata/CT_SWP/20220609142052/ct_swp_process/ --profile hc-emr-s3-rewrite
 aws s3 cp s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata/CT_SWP/20220609142052/ct_swp_process/ . --profile hc-emr-s3-rewrite --recursive
 zgrep '333111TUV' part-000*

------- to check logs when doing spark processing through edge node------------------------------------------------
cd /data-mdp/ingestion/onwatch/spark/logs/EHL/
cd /data-mdp/ingestion/onwatch/spark/scripts/
check batch status edgenode -- cd /data-mdp/ingestion/onwatch/batch_status/CT_TLC/

------------to run spark process edgenode-------------
nohup ./dl_spark_process.sh CT_TLC &
to check: tail -f/vim/vi app_id.logs
tail -f data_spark_process_20220419085719.log

nohup ./scriptname.sh &   --- this will give one id in left side
kill -9 pid

--------- to connect rs and hive----
source /data-mdp/ingestion/onwatch/conf/onwatch.properties
hive : emr rebuild page url
rs: psql -h $rshost -U $rsusr -d $rsdb -p $rsport
rdspg: psql -h $rdspghost -U $rdspgusr -d $rdspgdb
	   psql -h ${rdsphipghost} -U ${rdspgusr} -d ${rdspgdb}
rdspg: dbeaver
hive:  beeline -u "jdbc:hive2://ip-10-242-114-85.ec2.internal:2181/default;serviceDiscoveryMode=zooKeeper;zooKeeperNamespace=hiveserver2"
set hive.msck.path.validation=ignore;
MSCK REPAIR TABLE onwatch.mr_coilid_log_dtl; --to update partition in hive
delete from onwatch.tablename;
pwd: Cr8@01502581099

---------------queries for rdspg,s3,rs---------------
 select count(*) from onwatch.dcar_event_log_dtl;
 select distinct dl_load_date from onwatch.ehl_ehl_platform_universe;
 gehc_data=> select * from onwatch.ct_xraygen_exposure_dtl order by dl_load_date desc limit 2;
 hive ddl check: show create table onwatch.mr_r1_gain_calibration_dtl;
 rs ddl check: /d onwatch.ct_tlc_scanwindowcheckresulttopic_dtl;
 0: jdbc:hive2://ip-10-242-114-86.ec2.internal> select distinct dl_load_date from onwatch.ct_swp_engineering_log_dtl;
 ALTER TABLE machine_ondemand_data.mr_hostsensor_dtl ADD COLUMN host_computer_sensors_info text NULL;
 ALTER TABLE onwatch.ul_vita_fpa_dtl DROP COLUMN txhealthyreference;
 select distinct(dl_load_date) from onwatch.ul_vita_fpa_dtl where msg_date='2022-11-30'
 select rxhealthyreference,txhealthyreference,txelementstatus,rxelementstatus from onwatch.ul_vita_fpa_dtl where msg_date > '2022-02-18' and rxelementstatus is not null order by dl_load_date limit 10;
 
--------------------beeline not connecting GSS error-------------------
kinit lg581099sv -k -t /home/lg581099sv/lg581099sv.keytab

----------------------------to delete n number of files on aws----------------------
aws s3 rm s3://odp-us-innovation-purpose/services/mdp/ingestion/onwatch.db/mr/mr_cim_clinicalcoilinfo_dtl/msg_date=2019-11-15/ --recursive --exclude "*"
--include "part-01681-6852d5dc-7dcc-4d00-99a4-d0d0d8552d98.c000.snappy.parquet"
--include "part-01739-6852d5dc-7dcc-4d00-99a4-d0d0d8552d98.c000.snappy.parquet"
--include "part-01740-6852d5dc-7dcc-4d00-99a4-d0d0d8552d98.c000.snappy.parquet"
--include "part-01741-6852d5dc-7dcc-4d00-99a4-d0d0d8552d98.c000.snappy.parquet" --profile hc-emr-s3-rewrite

-------------tar file loaction----------------------------------
s3://odp-us-innovation-purpose/services/mdp/ingestion/onwatch/tardir/ct_tlc/
aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/ --profile hc-emr-s3-rewrite
aws s3 cp autosc_onwatch_converted_2021111900011_1.tar s3://odp-us-innovation-purpose/services/mdp/ingestion/onwatch/tardir/ct_tlc/ --profile hc-emr-s3-rewrite
aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/onwatch/tardir/ct_tlc/ --profile hc-emr-s3-rewrite

----------------- after connector developement create config file and copy that file in serverless loaction tooo--------------------------
cd /data-mdp/ingestion/onwatch/spark/connectorproperties/UL/
vi mr_r1_gain_calibration_dtl_connector_extract.properties
{
"ConnectorName" : "mr_r1_gain_calibration_dtl",
"Filters" : {
"InputFileName": "%r1GainCal%.dat%"
},
"UdfClass" : "com.ge.hc.gs.udf.mr.MRR1GainCallibDetailUdf",
"Arguments" : "MsgString",
"BatchTableFlag" : "N",
"SourceTable" : "mr_swp_message_batch",
"IncludeMetadata" : "Y"
}
cat  mr_r1_gain_calibration_dtl_connector_extract.properties 
chmod 700
aws s3 cp ct_swp_engineering_log_dtl_connector_extract.properties  s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/spark/connectorproperties/ul/ --profile hc-emr-s3-rewrite
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/spark/connectorproperties/ul/ --profile hc-emr-s3-rewrite

-----change .md files for 3 databses-----
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/CT_SWP/
download in your locals:
aws s3 cp s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/CT_SWP/CT_SWP_hiveload.md /mdp/ingestion/temp_priyanshi/  --profile hc-emr-s3-rewrite
aws s3 cp s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/CT_SWP/CT_SWP_rds_pgload.md /mdp/ingestion/temp_priyanshi/  --profile hc-emr-s3-rewrite
aws s3 cp s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/CT_SWP/CT_SWP_rs_load.md /mdp/ingestion/temp_priyanshi/  --profile hc-emr-s3-rewrite
vi CT_SWP_hiveload.md
cat CT_SWP_hiveload.md
aws s3 cp CT_SWP_hiveload.md s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/CT_SWP/ --profile hc-emr-s3-rewrite
aws s3 cp CT_SWP_rds_pgload.md s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/CT_SWP/ --profile hc-emr-s3-rewrite
aws s3 cp CT_SWP_rs_load.md s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/CT_SWP/ --profile hc-emr-s3-rewrite
hdfs dfs -cat s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/conf/UL/UL_hiveload.md

ul_vita_fpa_dtl_staging~ul_vita_fpa_dtl~ul_vita_fpa_dtl_load~onwatch~2552536~ul_vita_fpa_dtl~ul  --UL_hiveload.md
ul_logiq_frontpanel_dtl_staging~ul_logiq_frontpanel_dtl~ul_logiq_frontpanel_dtl_load~onwatch~3970617~ul_logiq_frontpanel_dtl~ul

-------------load.hql on serverless path-----------------------
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/hiveload/CT_SWP/mr_r1_gain_calibration_load.hql
aws s3 cp ct_swp_engineering_log_dtl_load.hql s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/hiveload/CT_SWP/ --profile hc-emr-s3-rewrite

-----------------placing jar in s3 loaction----------------------------------
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/spark/jars/
s3.console.aws.amazon.com/s3/upload/odp-us-innovation-purpose?region=us-east-1&prefix=services/apps/mdp/onwatch/spark/jars/
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/spark/jars/
odd-
https://s3.console.aws.amazon.com/s3/upload/odp-us-innovation-purpose?region=us-east-1&prefix=services/apps/mdp/ingestion/automation/upload_stage/
s3://odp-us-innovation-purpose/services/apps/mdp/ingestion/automation/upload_stage/mdp-odd-load-controller-1.0.1.jar

------------change properties file tarfile count to 1---------------------------------------------
Fiest download file in local and then overwrite in serverless loaction
aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/spark/conf/CT_SWP/dl_spark_process_CT_SWP.properties
hadoop fs -cat s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/spark/conf/CT_SWP/dl_spark_process_CT_SWP.properties

----------------------to create tar file--------------------------------------------------
$ scp hhmct2_engineering.log7.1650304312061 lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890/
[lg581099sv@ip-10-242-114-76 temp_priyanshi]$ scp lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890/serviceProvider.log.0 .
go on temp_dir
create dir: mkdir poll_onwatch_MR_SWP
tar -czf EM0601.07.Jun.19.01.02.12.00.ctdesktop_logs.tar.gz ctdesktop.0.2.log
tar -czf 222111TUV.27.Jun.16.08.05.00.eventlog.tar.gz eventlog
cp EM0601.04.Nov.19.01.02.12._r1GainCal.MRx_041000.tar.gz poll_onwatch_MR_SWP/
tar -cf autosc_onwatch_20220517160000.tar poll_onwatch_MR_SWP/ (will get this in temp)

aws s3 cp autosc_onwatch_20220629164999.tar s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/CT/ --profile hc-emr-s3-rewrite

-----------------to copy n number of tarfiles-------------------------------
aws to aws
aws s3 cp s3://odp-us-innovation-purpose/services/mdp/ingestion/testfiles_innovation/testdataCT/ s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/CT/ --recursive --exclude "*" --include "autosc_onwatch_20220217*.tar" --profile hc-emr-s3-rewrite
temp dir to aws
aws s3 cp /mdp/ingestion/temp_karishma/XR_RADF/prodfiles/ s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/XR_RADF/  --recursive --exclude "*" --include "autosc_onwatch*.tar" --profile hc-emr-s3-rewrite
-------------------------------------to delete n number of files collectively on aws ------------------------------------
aws s3 rm s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/CT/ --recursive --exclude "*" --include "autosc_onwatch_202202*.tar" --profile hc-emr-s3-rewrite
---------------------------------------------integration testing----------------------------------------------------------------------
1. Take tarfile from: aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/testfiles_innovation/testdataCT/
2. Copy it to serverless location: s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/CT_SWP/ --profile hc-emr-s3-rewrite
3. Run mdp-odp-automation step function

run with 5 tarfiles if sucess then run with all tarfiles
check at both location:
aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata/CT/20220919074654/
aws s3 ls s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata_parquet/CT/20220725142857/

aws s3 ls s3://odp-us-innovation-purpose/services/apps/mdp/onwatch/execution_status/UL/ --recursive | grep 20230206044602

check result here: s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/result/

aws s3 cp s3://odp-us-innovation-purpose/services/mdp/ingestion/testfiles_innovation/testdataXR/ s3://odp-us-innovation-purpose/services/mdp/ingestion/automation/onwatch/tardir/XR/ --profile hc-emr-s3-rewrite --exclude "*" --include "autosc_onwatch_202303071*.tar" --recursive

aws s3 cp s3://odp-us-prod-raw/services/mdp/ingestion/archive/ul/ s3://odp-us-prod-purpose/services/mdp/ingestion/testfiles_innovation/testdataMR/ --exclude "*" --include "autosc_onwatch_2023013008*.tar" --profile hc-emr-s3-rewrite --recursive
-----------------------------------------------------innovation to locals----------------------------------------------------------------------
[lg581099sv@ip-10-242-114-213 temp_priyanshi]$ scp 20220613114805_result_MR_SWP.csv lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890/
$ scp lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890/20220613114805_result_MR_SWP.csv .

------------------------------------to create tarfile through file_metadata_dtl-------------------------------------------
first get tarfilename from ct_rdaconfig_dtl and get autoscfilename from ct_file_metadata_dtl using the tarfilename
dbeaver:
select * from onwatch.ct_file_metadata_dtl where tarfilename ='RU0063NM01CT.25.Jan.22.09.56.29._LS-ULT-LNX.iipHealthPage_020700.tar.gz' order by dl_load_date desc;
select * from onwatch.ct_file_metadata_dtl where tar_systemid ='850210648' and inputfilename like 'CurrSys%'order by dl_load_date desc;
select * from onwatch.ct_file_metadata_dtl where inputfilename like 'gesys_NMCT.log_28163504.xml%'order by dl_load_date desc;
prod to innovation:
copy tarfile from aws loc to temp_priyanshi
aws s3 cp  s3://odp-us-prod-raw/services/mdp/ingestion/archive/ct/autosc_onwatch_2022042808420_1.tar .  --profile hc-emr-s3-rewrite
take it to innovation
scp autosc_onwatch_2022052123170_1.tar  lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890
Copy it in temp_dir
scp lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890/autosc_onwatch_2022052123170_1.tar .
scp lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890/autosc_onwatch_2021* .
scp autosc_onwatch_20220810* lh286890@internal-odp-us-innovation-bastion-1390253958.us-east-1.elb.amazonaws.com:/home/lh286890
 
lh286890@internal-odp-eu-prod-bastion-1186215678.eu-west-1.elb.amazonaws.com:/home/lh286890/

--------------------to verify schema----------------
aws s3 ls s3://odp-us--purpose/services/mdp/ingestion/batchdata_parquet/UL/ --recursive --profile hc-emr-s3-rewrite | grep ul_vita_fpa_dtl
pyspark

df=spark.read.parquet('s3://odp-us-innovation-purpose/services/mdp/ingestion/batchdata_parquet/UL/2022110500282199/ul_vita_fpa_dtl/msg_date=2022-11-03/part-00000-ecc1fdea-5796-41d1-be45-b0b676bea57c.c000.snappy.parquet')

df.printSchema()
df.select('dl_load_date').show(truncate=False) --to check whether .parquet file is uploaded to hive or not
 df.show()  -- to check 1 record with col names
 >>> df.select('tarfilename').show(40,False)
 df.select('tarfilename','txhealthyreference','rxhealthyreference').show(40,False)
-----------------------------------------------Git commits----------------------------------------------------

odp-mdp-ingestion-config-library --> EU_PROD
odp-mdp-artifact-library-china --> China
odp-mdp-ingestion-config -->normal commit

-----------------odd-----------------
request id folder place tar.gz there - /mdp-asc/ondemand/parsed/XR/20001
place jar
send msg body from msg-queue aws console
nohup ./consumer_application.sh &
run consumer_application.sh - /data-mdp/ingestion/temp_karishma
							  /data-mdp/ingestion/onwatch/odd/scripts/
							  SELECT * FROM information_schema.tables WHERE table_schema = 'onwatch' 
tail -f nohup
pwd: Cr8@01502581099
CN:	 u3QW&GmD!pU$  
verify file name through odd metadata - select * from machine_ondemand_data.XR_odd_file_metadata_dtl order by dl_load_date desc limit 2;
										select * from machine_ondemand_data.xr_mamo_error_dtl order by dl_load_date desc limit 2;
										 SELECT table_name FROM information_schema.tables WHERE table_schema = 'machine_ondemand_data' and table_name like 'ct%';
 to check any script is running or not - ps -ef | grep consumer_application.sh
 to check path directly - cat consumer_app.properties | grep logdir
  ls -ltr| tail -10
  size in mb :  du -sh *
  
 ----------------config generato lambda-------------------
  create-config-file
 -------------- to check properties file--------------------
 source ./consumer_app.properties
  echo $lambda_function_name
--------------------git steps-----------------------------------
fork
git clone
git status
git add -A
git status
git commit -m ""
git push

 git status
 git remote -v
 git remote add maindev git@github.build.ge.com:dna-odp-machine-data/odp-mdp-ct-udf.git
 or
 git remote add maindev "git@github.build.ge.com:dna-odp-machine-data/odp-mdp-odd-framework.git"
 git remote add maindev "git@github.build.ge.com:dna-odp-machine-data/odp-mdp-mr-udf.git"
 git remote -v
 git pull maindev dev
 
 -------------------------deployment--------------------
 1. first raise pr from your fork to dev
 once merged
 https://github.build.ge.com/dna-odp-machine-data/odp-mdp-odd-framework/pull/93
 2. then raise pr from dev to release_US_innov (while raising pull requet: left mai -destination hoga[release_US_innov], right mai -source[dev])
 once merged (need to approve only - cicd will do merging)
 https://github.build.ge.com/dna-odp-machine-data/odp-mdp-odd-framework/pull/94
 3. raise pr from release_US_INNOV ---> master_US ...... get approval, no need to merge -destination hoga[master_US/master_EU], right mai -source[release_US_innov])
 once approved, merging will be done by cicd pipeline
 https://github.build.ge.com/dna-odp-machine-data/odp-mdp-odd-framework/pull/95