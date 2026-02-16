from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class LoadFactOperator(BaseOperator):

    ui_color = '#F98866'

    insert_sql = '''
        INSERT INTO {}
        {}
    '''

    @apply_defaults
    def __init__(self,
                 redshift_conn_id='',
                 table='',
                 sql='',
                 *args, **kwargs):

        super(LoadFactOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql = sql

    def execute(self, context):
        # Establish redshift connection
        self.log.info(f'LoadFactOperator: Loading fact table {self.table}')
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        
        # Create INSERT query
        self.log.info(f'Inserting data into {self.table}')
        formatted_sql = LoadFactOperator.insert_sql.format(
            self.table,
            self.sql
        )

        # Run INSERT
        self.log.info(f"executing INSERT into {self.table}")
        redshift.run(formatted_sql)


        self.log.info(f'LoadFactOperator ran successfully for {self.table}')
        self.log.info(f"Fact table loading complete")