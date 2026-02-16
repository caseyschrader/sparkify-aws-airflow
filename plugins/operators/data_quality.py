from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class DataQualityOperator(BaseOperator):

    ui_color = '#89DA59'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id='',
                 tables=None,
                 dq_checks=None,
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.tables = tables
        self.tables = tables or []
        self.dq_checks = dq_checks or []

    def execute(self, context):

        self.log.info("Starting data quality checks")
        
        # Establish redshift connection
        self.log.info(f"Connecting to Redshift using connection: {self.redshift_conn_id}")
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        
        # Track  test results
        failed_tests = []
        passed_tests = 0
        
        # Run table row count checks
        self.log.info(f"Running row count checks on {len(self.tables)} table(s)")
        
        for table in self.tables:
            self.log.info(f"Checking table: {table}")
            
            # Get record count
            records = redshift.get_records(f"SELECT COUNT(*) FROM {table}")
            
            if len(records) < 1 or len(records[0]) < 1:
                error_msg = f"Data quality check failed for {table}: No results returned"
                self.log.error(error_msg)
                failed_tests.append(error_msg)
                continue
            
            num_records = records[0][0]
            
            if num_records < 1:
                error_msg = f"Data quality check failed for {table}: 0 rows found"
                self.log.error(error_msg)
                failed_tests.append(error_msg)
            else:
                self.log.info(f"Data quality check passed for {table}: {num_records} rows found")
                passed_tests += 1
        
        # Summary and final status
        total_checks = passed_tests + len(failed_tests)
        self.log.info(f"Data Quality Check Summary: {passed_tests}/{total_checks} checks passed")
        
        if failed_tests:
            failure_message = f"Data quality checks failed:\n" + "\n".join(f"  - {err}" for err in failed_tests)
            self.log.error(failure_message)
            raise ValueError(failure_message)
        
        self.log.info("All data quality checks passed successfully")