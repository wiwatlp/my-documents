# 🚀 Google Data Platform
## Kafka → Apache Iceberg → BigQuery ด้วย Google Dataflow

---

## 📋 Agenda

1. Overview & Architecture
2. Apache Kafka (Data Source)
3. Google Dataflow (Processing Layer)
4. Apache Iceberg (Storage Layer)
5. BigQuery (Serving Layer)
6. Implementation
7. Best Practices
8. Summary

---

## 1️⃣ Architecture Overview

```
┌─────────────┐    ┌──────────────┐    ┌─────────────────┐    ┌─────────────┐
│   Kafka     │───▶│  Dataflow    │───▶│ Apache Iceberg  │───▶│  BigQuery   │
│  (Source)   │    │  (Pipeline)  │    │  (GCS Storage)  │    │  (Serving)  │
└─────────────┘    └──────────────┘    └─────────────────┘    └─────────────┘
```

### Google Services ที่ใช้
| Service | บทบาท |
|---------|-------|
| **Apache Kafka** | Real-time event streaming source |
| **Google Dataflow** | Managed Apache Beam pipeline |
| **Google Cloud Storage** | Iceberg warehouse storage |
| **Apache Iceberg** | Open table format (Lakehouse layer) |
| **BigQuery** | Analytics & BI serving layer |
| **BigLake** | Unified access สำหรับ Iceberg |

---

## 2️⃣ Apache Kafka (Data Source)

### หน้าที่
- รับข้อมูล **real-time events** เช่น logs, transactions, clickstream
- ทำหน้าที่เป็น **message queue** ที่รองรับ high-throughput
- รองรับ **multiple consumers** อ่านข้อมูลพร้อมกัน

### ข้อดี
- ✅ High throughput & low latency
- ✅ Fault tolerant & durable
- ✅ Scalable horizontally
- ✅ Replay messages ได้

### ตัวอย่าง Topic
```
kafka-topic: user-events
  ├── user_id: "U001"
  ├── event_type: "purchase"
  ├── event_value: 1500.00
  └── event_timestamp: "2026-04-09T10:00:00Z"
```

---

## 3️⃣ Google Dataflow (Processing Layer)

### หน้าที่
- **Managed service** สำหรับรัน Apache Beam pipelines
- รองรับทั้ง **Streaming** และ **Batch** processing
- **Auto-scaling** และ Serverless

### Pipeline Steps
```
Kafka Messages
    │
    ▼
Parse & Deserialize (JSON/Avro)
    │
    ▼
Validate & Filter
    │
    ▼
Transform & Enrich
    │
    ▼
Windowing (Tumbling 5 นาที)
    │
    ▼
Write to Iceberg (GCS)
```

### Code ตัวอย่าง
```python
import apache_beam as beam
from apache_beam.io.kafka import ReadFromKafka

class ParseKafkaMessage(beam.DoFn):
    def process(self, element):
        key, value = element
        record = json.loads(value.decode('utf-8'))
        record['ingestion_timestamp'] = str(beam.utils.timestamp.Timestamp.now())
        yield record

with beam.Pipeline(options=options) as pipeline:
    messages = (
        pipeline
        | 'ReadFromKafka' >> ReadFromKafka(
            consumer_config={
                'bootstrap.servers': 'kafka-broker:9092',
                'group.id': 'dataflow-consumer-group',
            },
            topics=['user-events']
        )
        | 'ParseMessages' >> beam.ParDo(ParseKafkaMessage())
        | 'WriteToIceberg' >> WriteToIceberg(
            table='your_catalog.your_db.events',
            catalog_properties={
                'warehouse': 'gs://your-bucket/iceberg-warehouse'
            }
        )
    )
```

---

## 4️⃣ Apache Iceberg (Storage Layer)

### หน้าที่
- **Open table format** บน Google Cloud Storage (GCS)
- เป็น **Lakehouse layer** ระหว่าง Dataflow และ BigQuery

### ข้อดี
| Feature | รายละเอียด |
|---------|-----------|
| **ACID Transactions** | ป้องกันข้อมูลเสียหาย |
| **Schema Evolution** | เพิ่ม/แก้ไข columns ได้ |
| **Time Travel** | ย้อนดูข้อมูลในอดีตได้ |
| **Partition Pruning** | Query เร็วขึ้น ลด cost |
| **Hidden Partitioning** | จัดการ partition อัตโนมัติ |

### Table Schema ตัวอย่าง
```python
schema = Schema(
    NestedField(1, "user_id",            StringType(),    required=True),
    NestedField(2, "event_type",         StringType()),
    NestedField(3, "event_value",        DoubleType()),
    NestedField(4, "event_timestamp",    TimestampType()),
    NestedField(5, "ingestion_timestamp",TimestampType()),
    NestedField(6, "pipeline_version",   StringType()),
)

# Partition by วันที่
partition_spec = PartitionSpec(
    PartitionField(source_id=4, transform=DayTransform(), name="event_day")
)
```

### โครงสร้างบน GCS
```
gs://your-bucket/iceberg-warehouse/
  └── your_database/
      └── events/
          ├── metadata/
          │   ├── v1.metadata.json
          │   └── snap-xxx.avro
          └── data/
              ├── event_day=2026-04-09/
              │   └── *.parquet
              └── event_day=2026-04-08/
                  └── *.parquet
```

---

## 5️⃣ BigQuery (Serving Layer)

### 2 วิธีในการใช้ BigQuery กับ Iceberg

#### วิธีที่ 1: BigLake External Table (Real-time Query)
```sql
-- สร้าง External Table ชี้ไปยัง Iceberg บน GCS
CREATE EXTERNAL TABLE `your_project.dataset.events`
OPTIONS (
  format = 'ICEBERG',
  uris = ['gs://your-bucket/iceberg-warehouse/your_db/events']
);

-- Query ได้เลย real-time
SELECT event_type, SUM(event_value) as total
FROM `your_project.dataset.events`
WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY event_type;
```

#### วิธีที่ 2: Native BigQuery Table (Batch Load)
```python
job_config = bigquery.LoadJobConfig(
    source_format=bigquery.SourceFormat.PARQUET,
    write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
)
load_job = client.load_table_from_uri(
    "gs://your-bucket/iceberg-warehouse/your_db/events/data/*.parquet",
    "your-project.dataset.events",
    job_config=job_config
)
load_job.result()
```

### เมื่อไหรใช้แบบไหน?
| วิธี | เหมาะกับ | ข้อดี |
|-----|---------|-------|
| **BigLake** | Ad-hoc query, Real-time | ไม่ต้อง copy data |
| **Native Load** | Regular reporting, BI tools | Query เร็วกว่า |

---

## 6️⃣ Infrastructure as Code (Terraform)

```hcl
# GCS Bucket สำหรับ Iceberg Warehouse
resource "google_storage_bucket" "iceberg_warehouse" {
  name     = "your-iceberg-warehouse"
  location = "ASIA-SOUTHEAST1"
}

# BigQuery Dataset
resource "google_bigquery_dataset" "data_platform" {
  dataset_id = "data_platform"
  location   = "ASIA-SOUTHEAST1"
}

# Dataflow Streaming Job
resource "google_dataflow_flex_template_job" "kafka_to_iceberg" {
  name                    = "kafka-to-iceberg-streaming"
  container_spec_gcs_path = "gs://your-bucket/templates/kafka-to-iceberg.json"
  region                  = "asia-southeast1"

  parameters = {
    kafka_bootstrap_servers = "kafka-broker:9092"
    kafka_topic             = "user-events"
    iceberg_warehouse       = "gs://your-iceberg-warehouse"
  }
}
```

---

## 7️⃣ Best Practices

| หัวข้อ | คำแนะนำ |
|--------|---------|
| 🗂️ **Partitioning** | Partition by `event_date` เพื่อลด scan cost |
| ⏱️ **Windowing** | ใช้ Tumbling Window 5-10 นาที |
| 📐 **Schema** | ใช้ Iceberg Schema Evolution แทนการ recreate table |
| 📊 **Monitoring** | ใช้ Cloud Monitoring + Dataflow metrics dashboard |
| 💰 **Cost** | ใช้ BigLake สำหรับ ad-hoc แทน full load |
| 🔁 **Dead Letter** | เก็บ failed messages ใน GCS เพื่อ reprocess |
| 🔐 **Security** | ใช้ Secret Manager เก็บ Kafka credentials |
| 📦 **Compression** | ใช้ Snappy compression สำหรับ Parquet files |

---

## 8️⃣ Summary

```
✅ Kafka        → Real-time event source, high-throughput
✅ Dataflow     → Managed streaming pipeline, auto-scaling
✅ Iceberg      → Lakehouse layer, ACID + Time Travel + Schema Evolution
✅ BigQuery     → Analytics serving layer, SQL interface for BI
```

### ประโยชน์ที่ได้รับ
- 🚀 **Real-time ingestion** จาก Kafka ด้วย Dataflow
- 🏛️ **Lakehouse architecture** ด้วย Iceberg บน GCS
- 📈 **Scalable analytics** ด้วย BigQuery
- 💡 **Open standard** ไม่ vendor lock-in ด้วย Apache Iceberg
- 💰 **Cost-effective** ด้วย BigLake external tables

---

## 📚 References

- [Google Dataflow Documentation](https://cloud.google.com/dataflow/docs)
- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
- [BigQuery Iceberg Tables](https://cloud.google.com/bigquery/docs/iceberg-tables)
- [Apache Beam Python SDK](https://beam.apache.org/documentation/sdks/python/)
- [PyIceberg Documentation](https://py.iceberg.apache.org/)

---

*Presented by: wiwatlp | Date: 2026-04-09*