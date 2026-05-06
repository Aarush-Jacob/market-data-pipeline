import boto3
import sys
sys.path.insert(0, '..')
from config import AWS_ACCESS_KEY, AWS_SECRET_KEY, AWS_BUCKET_NAME, AWS_REGION

def get_metrics():
    s3 = boto3.client(
        's3',
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
        region_name=AWS_REGION
    )

    layers = ['raw/', 'cleaned/', 'aggregated/']
    total_size_bytes = 0
    total_objects = 0
    layer_stats = {}

    for layer in layers:
        response = s3.list_objects_v2(
            Bucket=AWS_BUCKET_NAME,
            Prefix=layer
        )
        objects = response.get('Contents', [])
        layer_size = sum(obj['Size'] for obj in objects)
        layer_count = len(objects)
        total_size_bytes += layer_size
        total_objects += layer_count
        layer_stats[layer] = {
            'files': layer_count,
            'size_mb': round(layer_size / (1024 * 1024), 2)
        }

    total_size_gb = round(total_size_bytes / (1024 ** 3), 3)
    total_size_mb = round(total_size_bytes / (1024 * 1024), 2)

    # Read producer log for event count
    event_count = 0
    anomaly_count = 0
    try:
        with open('producer.log', 'r') as f:
            for line in f:
                if 'Total events:' in line:
                    event_count = int(line.strip().split('Total events:')[-1].strip())
    except FileNotFoundError:
        pass

    try:
        with open('consumer.log', 'r') as f:
            for line in f:
                if 'anomalies flagged' in line:
                    val = int(line.strip().split('anomalies flagged')[0].strip().split()[-1])
                    anomaly_count += val
    except FileNotFoundError:
        pass

    print("=" * 50)
    print("MARKET PIPELINE METRICS")
    print("=" * 50)
    print(f"Total events processed:   {event_count:,}")
    print(f"Total S3 storage:         {total_size_mb} MB ({total_size_gb} GB)")
    print(f"Total files in S3:        {total_objects}")
    print(f"Total anomalies flagged:  {anomaly_count:,}")
    print()
    print("Per layer breakdown:")
    for layer, stats in layer_stats.items():
        print(f"  {layer:<15} {stats['files']} files | {stats['size_mb']} MB")
    print("=" * 50)

if __name__ == "__main__":
    get_metrics()