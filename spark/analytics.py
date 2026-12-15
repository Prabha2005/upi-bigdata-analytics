import argparse
from pyspark.sql import SparkSession, functions as F, types as T

COLUMNS = ['transaction_id', 'timestamp', 'sender_id', 'receiver_id', 'amount', 'transaction_type', 'merchant_category', 'device_type', 'state', 'is_fraud']
DEFAULT_INPUT = 'hdfs://namenode:9000/upi/raw/upi_transactions_sample.csv'
DEFAULT_OUTPUT = 'hdfs://namenode:9000/upi/processed/upi_transactions_parquet_v2'


def validate_and_transform(raw, expected_count):
    if raw.columns != COLUMNS:
        raise ValueError('Unexpected CSV header: ' + str(raw.columns))
    invalid = None
    for name in COLUMNS:
        condition = F.col(name).isNull() | (F.length(F.trim(F.col(name))) == 0)
        invalid = condition if invalid is None else invalid | condition
    invalid = invalid | ~F.col('timestamp').rlike(r'^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$') | F.to_timestamp('timestamp', 'yyyy-MM-dd HH:mm:ss').isNull()
    invalid = invalid | ~F.col('amount').rlike(r'^\d{1,10}(\.\d{1,2})?$') | F.col('amount').cast(T.DecimalType(12, 2)).isNull()
    invalid = invalid | ~F.col('is_fraud').isin('0', '1')
    count = raw.count()
    unique = raw.select('transaction_id').distinct().count()
    if count != expected_count or unique != count or raw.filter(invalid).limit(1).count():
        raise ValueError(f'Input validation failed: rows={count}, unique_ids={unique}, expected={expected_count}, or invalid fields')
    return (raw.withColumn('timestamp', F.to_timestamp('timestamp', 'yyyy-MM-dd HH:mm:ss'))
            .withColumn('amount', F.col('amount').cast(T.DecimalType(12, 2)))
            .withColumn('is_fraud', F.col('is_fraud').cast('tinyint'))
            .withColumn('risk_status', F.when(F.col('is_fraud') == 1, F.lit('fraud')).otherwise(F.lit('non_fraud'))))


QUERIES = {
    'overall': 'SELECT COUNT(*) transaction_count, COUNT(DISTINCT transaction_id) unique_ids, SUM(amount) total_amount, AVG(amount) average_amount, MIN(amount) minimum_amount, MAX(amount) maximum_amount FROM transactions',
    'fraud': 'SELECT risk_status, COUNT(*) transaction_count, SUM(amount) total_amount FROM transactions GROUP BY risk_status ORDER BY risk_status',
    'transaction_type': 'SELECT transaction_type, COUNT(*) transaction_count, SUM(amount) total_amount, AVG(amount) average_amount FROM transactions GROUP BY transaction_type ORDER BY transaction_type',
    'merchant_category': 'SELECT merchant_category, COUNT(*) transaction_count, SUM(CAST(is_fraud AS BIGINT)) fraud_count, AVG(CAST(is_fraud AS DOUBLE)) fraud_rate, SUM(amount) total_amount FROM transactions GROUP BY merchant_category ORDER BY merchant_category',
    'daily': 'SELECT CAST(timestamp AS DATE) transaction_date, COUNT(*) transaction_count, SUM(amount) total_amount, SUM(CAST(is_fraud AS BIGINT)) fraud_count FROM transactions GROUP BY CAST(timestamp AS DATE) ORDER BY transaction_date',
}


def main():
    parser = argparse.ArgumentParser(description='Validate UPI CSV and create a new Parquet dataset')
    parser.add_argument('--input', default=DEFAULT_INPUT)
    parser.add_argument('--output', default=DEFAULT_OUTPUT)
    parser.add_argument('--expected-count', type=int, default=100)
    args = parser.parse_args()
    if args.expected_count <= 0:
        parser.error('--expected-count must be positive')
    spark = SparkSession.builder.appName('UPI analytics').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        destination = spark._jvm.org.apache.hadoop.fs.Path(args.output)
        if destination.getFileSystem(spark._jsc.hadoopConfiguration()).exists(destination):
            raise RuntimeError('Destination already exists: ' + args.output)
        raw = spark.read.option('header', 'true').option('enforceSchema', 'false').option('mode', 'FAILFAST').csv(args.input)
        data = validate_and_transform(raw, args.expected_count)
        data.write.mode('errorifexists').parquet(args.output)
        result = spark.read.parquet(args.output)
        if ([(f.name, f.dataType) for f in result.schema] != [(f.name, f.dataType) for f in data.schema]
                or result.count() != args.expected_count):
            raise RuntimeError('Parquet read-back schema or row count differs')
        print(f'VALIDATION_PASSED rows={args.expected_count} schema=verified', flush=True)
        result.printSchema()
        result.createOrReplaceTempView('transactions')
        for name, query in QUERIES.items():
            print('\nSUMMARY ' + name, flush=True)
            spark.sql(query).show(100, truncate=False)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
