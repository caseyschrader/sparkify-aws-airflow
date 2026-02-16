from airflow.hooks.postgres_hook import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.hooks.base.aws import 
from airflow.hooks.base import BaseHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class StageToRedshiftOperator(BaseOperator):
    ui_color = '#358140'
    
    copy_sql = """
        COPY {}
        FROM '{}'
        ACCESS_KEY_ID '{}'
        SECRET_ACCESS_KEY '{}'
        FORMAT AS JSON '{}'
    """

    @apply_defaults
    def __init__(self,
                 redshift_conn_id='',
                 aws_credentials_id='',
                 table='',
                 s3_bucket='',
                 s3_key='',
                 json_path='auto',
                 *args, **kwargs):

        super(StageToRedshiftOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.aws_credentials_id = aws_credentials_id
        self.table = table
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.json_path = json_path

    def execute(self, context):

        # Start staging
        self.log.info(f"StageToRedshiftOperator - Starting execution for table: {self.table}")

        #Establish AWS connection
        self.log.info(f"Connecting to AWS using credentials: {self.aws_credentials_id}")
        aws_hook = BaseHook.get_connection(self.aws_credentials_id)

        #Establish Redshift connection
        self.log.info (f"Connection to Redshift using connection: {redshift_conn_id}")
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        # Clear any existing data from tables

        self.log.info(f"Clearing data from destination Redshift table: {self.table}")
        redshift.run(f"DELETE FROM {self.table}")

        # Create S3 path
        self.log.info(f"Creating S3 path. Bucket {self.s3_bucket}, Key:{self.s3_key}")
        s3_path = f"s3://{self.s3_bucket}/{self.s3_key}"
        self.log.info(f"S3 path created: {s3_path}")

        # Create COPY statement

        self.log.info(f"Creating COPY statement for JSON")
        formatted_sql = StageToRedshiftOperator.copy_sql.format(
            self.table,
            s3_path,
            aws_hook.login,
            aws_hook.password,
            self.json_path
        )

        # Execute COPY command
        self.log.info(f"Executing COPY command to load data into {self.table}")
        redshift.run(formatted_sql)

        self.log.info (f"StagetoRedshiftOperator sucessfully completed staging to {self.table}")



        

