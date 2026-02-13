#!/bin/bash
#airflow connections add aws_credentials --conn-uri 'aws://AKIAQGDZXG75K6XLORW4:mpaaNQIIlrahl8pXuRyGaCYjjwsjX9hOsP5p7UD%2F@'

#airflow connections add redshift --conn-uri 'redshift://awsuser:R3dsh1ft@default-workgroup.013140178938.us-east-1.redshift-serverless.amazonaws.com:5439/dev'

airflow variables set s3_bucket casey-schrader
airflow variables set s3_prefix song-data