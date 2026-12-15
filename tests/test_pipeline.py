import importlib.util
from pathlib import Path
import tempfile
import unittest

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

pipeline = load('pipeline', 'spark/analytics.py')
generator = load('generator', 'scripts/generate_sample_data.py')


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master('local[2]').appName('upi-tests').config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.spark.conf.set('spark.sql.session.timeZone', 'UTC')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def rows(self, records):
        return self.spark.createDataFrame(records, schema='transaction_id string, timestamp string, sender_id string, receiver_id string, amount string, transaction_type string, merchant_category string, device_type string, state string, is_fraud string')

    def record(self):
        return ['T1', '2026-01-01 12:00:00', 'S1', 'R1', '12.50', 'P2M', 'Food', 'Android', 'State', '1']

    def test_valid_schema_and_risk(self):
        other = self.record(); other[0] = 'T2'; other[9] = '0'
        result = pipeline.validate_and_transform(self.rows([self.record(), other]), 2)
        self.assertEqual(result.columns, pipeline.COLUMNS + ['risk_status'])
        self.assertEqual([result.schema[x].dataType.simpleString() for x in ('timestamp', 'amount', 'is_fraud', 'risk_status')], ['timestamp', 'decimal(12,2)', 'tinyint', 'string'])
        self.assertEqual({r.transaction_id: r.risk_status for r in result.collect()}, {'T1': 'fraud', 'T2': 'non_fraud'})

    def test_duplicate_ids(self):
        with self.assertRaises(ValueError): pipeline.validate_and_transform(self.rows([self.record(), self.record()]), 2)

    def test_missing_required(self):
        row = self.record(); row[2] = ' '
        with self.assertRaises(ValueError): pipeline.validate_and_transform(self.rows([row]), 1)

    def test_invalid_timestamp(self):
        row = self.record(); row[1] = '2026-02-30 12:00:00'
        with self.assertRaises(ValueError): pipeline.validate_and_transform(self.rows([row]), 1)

    def test_invalid_amounts(self):
        for value in ['-1.00', 'abc', '1.234', '10000000000.00']:
            row = self.record(); row[4] = value
            with self.subTest(value=value), self.assertRaises(ValueError): pipeline.validate_and_transform(self.rows([row]), 1)

    def test_invalid_fraud(self):
        row = self.record(); row[9] = '2'
        with self.assertRaises(ValueError): pipeline.validate_and_transform(self.rows([row]), 1)

    def test_sql_aggregations(self):
        other = self.record(); other[0] = 'T2'; other[4] = '7.50'; other[9] = '0'
        pipeline.validate_and_transform(self.rows([self.record(), other]), 2).createOrReplaceTempView('transactions')
        overall = self.spark.sql(pipeline.QUERIES['overall']).first()
        self.assertEqual((overall.transaction_count, str(overall.total_amount)), (2, '20.00'))
        for name in ('fraud', 'transaction_type', 'merchant_category', 'daily'):
            self.assertEqual(sum(r.transaction_count for r in self.spark.sql(pipeline.QUERIES[name]).collect()), 2)

    def test_generator_deterministic_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            first, second = Path(directory) / 'a.csv', Path(directory) / 'b.csv'
            generator.generate(first); generator.generate(second)
            self.assertEqual(first.read_bytes(), second.read_bytes())
            self.assertEqual(len(first.read_text().splitlines()), 101)
            with self.assertRaises(FileExistsError): generator.generate(first)


if __name__ == '__main__':
    unittest.main(verbosity=2)
