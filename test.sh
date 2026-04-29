gcloud dataproc clusters create test-dataproc-hive4 \
        --project binggang-lab \
        --region us-central1 \
        --zone us-central1-c \
        --subnet local-lab-us \
        --image projects/cloud-dataproc/global/images/dataproc-3-0-deb12-20250830-034623-rc01 \
        --master-machine-type c4-standard-4 \
        --master-boot-disk-size 200 \
        --num-workers 2 \
        --worker-machine-type c4-standard-4 \
        --worker-boot-disk-size 200 \
        --enable-component-gateway \
        --dataproc-metastore projects/binggang-lab/locations/us-central1/services/service-82d2

DROP TABLE default.test1;
CREATE EXTERNAL TABLE default.test1 (create_time timestamp) PARTITIONED BY (create_date String) STORED AS PARQUET LOCATION 'gs://bwo-lab/temp/test/' ;
MSCK REPAIR TABLE default.test1;
SELECT * FROM default.test1 LIMIT 10;