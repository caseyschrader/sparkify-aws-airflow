from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

class LoadDimensionOperator(BaseOperator):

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
                 truncate_table=True,
                 *args, **kwargs):

        super(LoadDimensionOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql = sql
        self.truncate_table = truncate_table

    def execute(self, context):
        # Establish redshift connection
        self.log.info(f'LoadDimensionOperator: Loading dimension table {self.table}')
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        
        # Create INSERT query
        self.log.info(f'Inserting data into {self.table}')
        formatted_sql = LoadDimensionOperator.insert_sql.format(
            self.table,
            self.sql
        )

        # Run INSERT
        mode = "truncate-insert" if self.truncate_table else "append"
        self.log.info(f"executing INSERT into {self.table} (mode = {mode})")
        redshift.run(formatted_sql)


        self.log.info(f'LoadDimensionOperator ran successfully for {self.table}')
        self.log.info(f"Dimension table loading complete")